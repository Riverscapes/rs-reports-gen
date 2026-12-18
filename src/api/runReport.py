"""Generic Fargate entry point for every rs-reports-gen report.

Cybercastor runs ``scripts/automation/fargate-report.sh``, and that script calls
``python -m api.runReport``. The ``REPORT_TYPE`` environment variable selects
which report runs.

Where to change things
----------------------
* Add a report, or repoint one at a different module
  -> ``_reports()`` just below, under "Report definitions".
* Change the arguments a report is called with
  -> the ``*_args`` builders under "Report definitions".
* Point the runner at a different container layout
  -> the constants under "Configuration".
* Change what a run does, start to finish
  -> ``run_report`` and ``main`` under "Running".

The thirteen ``scripts/automation/fargate-rpt-*.sh`` scripts that this module
replaces are the specification for their argv, including the reports whose
arguments are irregular. They stay in the repository until this runner has run in
staging. ``tests/test_run_report_args.py`` reads them and proves the argv built
here still matches.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
import zipfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from rsxml.util import safe_makedirs

from api.downloadInputs import download_inputs
from api.lib.RSReportsAPI import resolve_stage
from api.uploadOutputs import upload_outputs

# =============================================================================
#  Configuration
#
#  Values that describe the container and the contract with the shell wrapper.
#  None of these normally change per report.
# =============================================================================

# Exit codes. The shell wrapper only tests for zero / non-zero; the distinct code
# for a bad REPORT_TYPE keeps the failure obvious in the container log.
EXIT_OK = 0
EXIT_REPORT_FAILED = 1
EXIT_BAD_REPORT_TYPE = 2

# The container layout. ``fargate-report.sh`` sets WORK_ROOT but does not export
# it, so the same default is repeated here and each directory can be overridden
# on its own for local runs.
DEFAULT_WORK_ROOT = "/usr/local/data"

# The Spatialite extension the IGO project report loads. The old script hard-coded
# this path rather than reading SPATIALITE_PATH, which is a local-development
# variable.
SPATIALITE_PATH = "/usr/local/lib/mod_spatialite.so"


# =============================================================================
#  Report definitions
#
#  Everything below this banner describes the reports themselves. This is the part
#  of the file most changes touch; the machinery that runs a report is at the
#  bottom of the file.
# =============================================================================


class ReportInputError(RuntimeError):
    """A required value is missing from ``index.json`` or ``input.geojson``."""


class ReportRunError(RuntimeError):
    """The report module ran and exited non-zero."""


@dataclass(frozen=True)
class FargateReport:
    """One row of the report table: a report type, and how the container runs it.

    ``build_args`` returns the report module's argv *without* the module itself;
    ``build_argv`` adds the module prefix later.

    ``make_zip`` is ``None`` for the usual case, which zips the whole output
    directory into ``report.zip``. Give it a function for a report that stages its
    own bundle. ``post_run`` runs after zipping, and before upload.
    """

    report_type: str
    module: str
    build_args: Callable[[RunContext], list[str]]
    make_zip: Callable[[RunContext], None] | None = None
    post_run: Callable[[RunContext], None] | None = None


def _reports() -> dict[str, FargateReport]:
    """The report table, keyed by ``REPORT_TYPE``. **Add a report here.**

    The builders named below are defined further down the file. They are looked
    up when this function runs, not when it is written, which is why the table can
    sit above them.

    Irregular rows, and why they are irregular:

    * ``rpt-watershed`` is run for a HUC id, not a geojson path.
    * ``rpt-downstream-geomorphic-styles`` takes a level path, and no PDF.
    * ``rpt-stream-names`` is named from the AOI label and passes a guessed name.
    * ``rpt-data-mart`` reads two optional flags from the environment.
    * ``rpt-debug-failure`` fails on purpose; it takes the failure to simulate as a
      parameter and exists so the failure handling itself can be tested.
    * ``custom-rs-metrics`` runs the IGO project builder: it zips a staged project
      folder and then promotes a few files out of that bundle.

    The eight rows that use ``standard_args`` are first, so the exceptions stand
    out below them.
    """
    return {
        spec.report_type: spec
        for spec in (
            # --- The standard shape: OUT GEOJSON NAME --include_pdf ---------
            FargateReport("rivers-need-space", "reports.rpt_rivers_need_space.main", standard_args),
            FargateReport("riverscapes-inventory", "reports.rpt_riverscapes_inventory.main", standard_args),
            FargateReport("rpt-beaver-restoration-potential", "reports.rpt_beaver_restoration_potential.main", standard_args),
            FargateReport("rpt-pbr-explorer", "reports.rpt_pbr_explorer.main", standard_args),
            FargateReport("q-project-context", "reports.rpt_project_context.main", standard_args),
            FargateReport("q-watershed-context", "reports.rpt_watershed_context.main", standard_args),
            FargateReport("inventory-of-resources", "reports.rpt_inventory_of_resources.main", standard_args),
            FargateReport("rpt-riverscapes-dynamics", "reports.rpt_riverscapes_dynamics.main", standard_args),
            # --- The exceptions ---------------------------------------------
            FargateReport("rpt-watershed", "reports.rpt_watershed_summary.main", watershed_args),
            FargateReport("rpt-stream-names", "reports.rpt_stream_names.main", stream_names_args),
            FargateReport("rpt-downstream-geomorphic-styles", "reports.rpt_downstream_geomorphic.main", downstream_geomorphic_args),
            FargateReport("rpt-data-mart", "reports.rpt_data_mart.main", data_mart_args),
            FargateReport("rpt-debug-failure", "reports.rpt_debug_failure.main", debug_failure_args),
            FargateReport(
                "custom-rs-metrics",
                "reports.rpt_igo_project.main",
                igo_project_args,
                # Not the default zip_outputs. This report stages a project bundle in
                # OUTPUTS/project, and the old script zipped that folder's contents at
                # the root of report.zip (see fargate-rpt-igo-scraper.sh). The default
                # would zip OUTPUTS instead, nesting every entry under a "project/"
                # prefix. promote_igo_artifacts then deletes the folder, so the zip has
                # to capture it first.
                make_zip=zip_project,
                post_run=promote_igo_artifacts,
            ),
        )
    }


@dataclass(frozen=True)
class RunContext:
    """Everything a report's argument builder reads.

    The runner builds one of these per run and passes it to whichever ``*_args``
    builder the selected report uses. Add a field here when a builder needs
    something new from the container.
    """

    outputs_dir: Path
    inputs_dir: Path
    unit_system: str
    env: Mapping[str, str]
    index: Mapping[str, Any]
    geojson: Mapping[str, Any]

    @property
    def input_geojson(self) -> Path:
        """The AOI every report is given."""
        return self.inputs_dir / "input.geojson"

    @property
    def project_dir(self) -> Path:
        """Staging folder for the IGO project bundle."""
        return self.outputs_dir / "project"

    @property
    def report_zip(self) -> Path:
        """The zip the API stores as the canonical deliverable."""
        return self.outputs_dir / "report.zip"


# -----------------------------------------------------------------------------
#  Name resolution
#
#  Most reports are named by index.json. rpt-watershed is run for a HUC id,
#  rpt-downstream-geomorphic for a level path, and rpt-stream-names for the
#  geojson's own label. Each resolver fails with the same message the shell script
#  printed rather than passing "None" to the report.
# -----------------------------------------------------------------------------


def index_name(ctx: RunContext) -> str:
    """The ``name`` value in ``index.json``. Eight reports use this."""
    name = ctx.index.get("name")
    if not name:
        raise ReportInputError(f"Error: Report name not found in {ctx.inputs_dir / 'index.json'}")
    return str(name)


def geojson_label_name(ctx: RunContext) -> str:
    """The ``properties.label`` of the AOI, or ``Custom Area``. For rpt-stream-names."""
    props = ctx.geojson.get("properties") or {}
    return str(props.get("label") or "Custom Area")


def hucid(ctx: RunContext) -> str:
    """The HUC id in ``properties.id``. For rpt-watershed."""
    props = ctx.geojson.get("properties") or {}
    value = props.get("id")
    if not value:
        raise ReportInputError(f"Error: HUC id not found in properties of {ctx.input_geojson}")
    return str(value)


def level_path(ctx: RunContext) -> str:
    """The ``level_path`` of the first feature. For rpt-downstream-geomorphic."""
    features = ctx.geojson.get("features") or []
    props = (features[0].get("properties") if features else None) or {}
    value = props.get("level_path")
    if not value:
        raise ReportInputError(f"Error: level_path not found in first feature properties of {ctx.input_geojson}")
    return str(value)


def guessed_name(ctx: RunContext) -> str:
    """``parameters.guessedName`` from ``index.json``, or an empty string."""
    return str((ctx.index.get("parameters") or {}).get("guessedName") or "")


def _is_true(value: str | None) -> bool:
    """Compare the way the old scripts did.

    The reports front-end sends lower-case ``"true"`` / ``"false"`` (see
    ``docs/wiring-up-from-cybercastor.md``), so an exact comparison is correct
    and anything else, including an empty value, means off.
    """
    return value == "true"


# -----------------------------------------------------------------------------
#  Argument builders
#
#  Each returns the argv of one report module, without the module itself. The
#  report table above names one of these per report.
# -----------------------------------------------------------------------------


def standard_args(ctx: RunContext) -> list[str]:
    """``OUT INPUT_GEOJSON NAME --include_pdf --unit_system U`` — eight reports."""
    return [
        str(ctx.outputs_dir),
        str(ctx.input_geojson),
        index_name(ctx),
        "--include_pdf",
        "--unit_system",
        ctx.unit_system,
    ]


def watershed_args(ctx: RunContext) -> list[str]:
    """``OUT HUCID NAME --include_pdf --unit_system U`` — a HUC id, not a geojson path."""
    return [
        str(ctx.outputs_dir),
        hucid(ctx),
        index_name(ctx),
        "--include_pdf",
        "--unit_system",
        ctx.unit_system,
    ]


def stream_names_args(ctx: RunContext) -> list[str]:
    """The standard args, named from the AOI label, plus ``--guessed_name``."""
    return [
        str(ctx.outputs_dir),
        str(ctx.input_geojson),
        geojson_label_name(ctx),
        "--include_pdf",
        "--unit_system",
        ctx.unit_system,
        "--guessed_name",
        guessed_name(ctx),
    ]


def downstream_geomorphic_args(ctx: RunContext) -> list[str]:
    """``OUT LEVEL_PATH NAME --unit_system U`` — no PDF, and a level path."""
    return [
        str(ctx.outputs_dir),
        level_path(ctx),
        index_name(ctx),
        "--unit_system",
        ctx.unit_system,
    ]


def data_mart_args(ctx: RunContext) -> list[str]:
    """The standard shape, but with no PDF and two optional flags.

    ``GENERATE_PBI`` and ``INCLUDE_GEOMETRY`` are read from the environment; the
    old script appended the matching flag only when the value was ``true``.
    """
    args = [
        str(ctx.outputs_dir),
        str(ctx.input_geojson),
        index_name(ctx),
        "--unit_system",
        ctx.unit_system,
    ]
    if _is_true(ctx.env.get("GENERATE_PBI")):
        args.append("--generate-pbi")
    if _is_true(ctx.env.get("INCLUDE_GEOMETRY")):
        args.append("--include-geometry")
    return args


def igo_project_args(ctx: RunContext) -> list[str]:
    """The Spatialite loader, then the project folder, the AOI and the name."""
    return [
        SPATIALITE_PATH,
        str(ctx.project_dir),
        str(ctx.input_geojson),
        index_name(ctx),
        "--unit_system",
        ctx.unit_system,
    ]


def debug_failure_args(ctx: RunContext) -> list[str]:
    """The debug report, with the failure to simulate passed as ``--failure``.

    The mode comes from ``DEBUG_FAILURE_MODE`` first, then ``parameters.failureMode``
    in ``index.json``, then the report's own default. The name is read leniently:
    the debug report exists to fail on demand, so a missing ``name`` must not stop
    it before it can simulate the failure it was asked for.
    """
    mode = ctx.env.get("DEBUG_FAILURE_MODE") or str((ctx.index.get("parameters") or {}).get("failureMode") or "")
    name = str(ctx.index.get("name") or "Debug Failure Report")
    args = [
        str(ctx.outputs_dir),
        str(ctx.input_geojson),
        name,
        "--unit_system",
        ctx.unit_system,
    ]
    if mode:
        args += ["--failure", mode]
    return args


# -----------------------------------------------------------------------------
#  Per-report post-processing
#
#  Runs after the report exits, and before the upload. Most reports need none of
#  this; the default is ``zip_outputs``.
# -----------------------------------------------------------------------------


def zip_outputs(ctx: RunContext) -> None:
    """Zip every file in ``outputs_dir`` into ``report.zip``. The default."""
    _zip_dir(ctx.outputs_dir, ctx.report_zip)


def zip_project(ctx: RunContext) -> None:
    """Zip the staged IGO project bundle into ``outputs_dir/report.zip``."""
    _zip_dir(ctx.project_dir, ctx.report_zip)


def promote_igo_artifacts(ctx: RunContext) -> None:
    """Copy the user-facing IGO artifacts next to the zip, then drop the bundle.

    See ``docs/automation-output-artifacts.md``: the project bundle holds a large
    GeoPackage, so it stays inside ``report.zip`` and only the artifacts the
    front-end links to are uploaded standalone.
    """
    print("======================  Promoting standalone artifacts =======================")
    shutil.copy2(ctx.project_dir / "report.html", ctx.outputs_dir / "report.html")
    for name in ("report.pdf", "report.log"):
        source = ctx.project_dir / name
        if source.is_file():
            shutil.copy2(source, ctx.outputs_dir / name)
    shutil.rmtree(ctx.project_dir, ignore_errors=True)


# The table is built here, once every builder above has been defined. Look at
# ``_reports`` at the top of the file to see or change the contents.
REPORTS: dict[str, FargateReport] = _reports()


def report_types() -> list[str]:
    """Every valid ``REPORT_TYPE``, sorted."""
    return sorted(REPORTS)


def unknown_report_type_message(report_type: str) -> str:
    """The message printed when ``REPORT_TYPE`` is not in the registry."""
    listed = "\n".join(f"  - {name}" for name in report_types())
    return f"Unknown REPORT_TYPE {report_type!r}.\nValid report types are:\n{listed}"


def build_argv(spec: FargateReport, ctx: RunContext) -> list[str]:
    """The full argv of the report module, module first."""
    return [spec.module, *spec.build_args(ctx)]


# =============================================================================
#  Running
#
#  The generic flow, shared by every report. This rarely changes; a report that
#  needs different behaviour should lean on ``make_zip`` / ``post_run`` above
#  before it changes anything here.
# =============================================================================


def _load_json(path: Path) -> Any:
    """Read one of the container's JSON inputs."""
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def _zip_dir(source: Path, destination: Path) -> None:
    """Zip the contents of ``source`` into the single file ``destination``."""
    safe_makedirs(str(destination.parent))
    with zipfile.ZipFile(destination, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(source.rglob("*")):
            if not path.is_file() or path == destination:
                continue
            archive.write(path, path.relative_to(source).as_posix())


def run_report(spec: FargateReport, ctx: RunContext, *, api_key: str, user_id: str, report_id: str, stage: str) -> None:
    """Run one report end to end: run, zip, promote, upload.

    The inputs are already downloaded by the time this is called (see ``main``).

    Raises:
        Exception: whatever the report, the zip or the API raises. The caller
            turns that into the log-only upload and a non-zero exit code.
    """
    argv = build_argv(spec, ctx)
    print(f"======================  Running {spec.report_type} =======================")
    print(f"python {' '.join(shlex.quote(part) for part in argv)}")

    # A subprocess, not a call, so a report that crashes, exits or kills its
    # interpreter cannot take the runner down with it. That is what the old
    # scripts got for free by running `python -m` as a child of bash.
    completed = subprocess.run([sys.executable, "-m", *argv], check=False)
    if completed.returncode != 0:
        raise ReportRunError(f"Report {spec.report_type} exited with code {completed.returncode}")

    print("======================  Zipping up =======================")
    (spec.make_zip or zip_outputs)(ctx)

    if spec.post_run is not None:
        spec.post_run(ctx)

    print("======================  Uploading outputs =======================")
    upload_outputs(str(ctx.outputs_dir), api_key=api_key, user_id=user_id, report_id=report_id, stage=stage)


def _upload_logs_only(outputs_dir: Path, *, api_key: str, user_id: str, report_id: str, stage: str) -> None:
    """Upload the logs of a failed run, and never raise."""
    try:
        print("======================  Uploading logs only =======================")
        upload_outputs(str(outputs_dir), api_key=api_key, user_id=user_id, report_id=report_id, stage=stage, log_only=True)
    except Exception as exc:  # pragma: no cover - the shell wrapper retries this
        print(f"Could not upload logs: {exc}", file=sys.stderr)


def main() -> None:
    """Entry point: read ``REPORT_TYPE`` and run that report."""
    report_type = os.getenv("REPORT_TYPE", "").strip()
    if report_type not in REPORTS:
        print(unknown_report_type_message(report_type), file=sys.stderr)
        sys.exit(EXIT_BAD_REPORT_TYPE)

    env = os.environ
    api_key = env.get("API_TOKEN", "")
    user_id = env.get("USER_ID", "")
    report_id = env.get("REPORT_ID", "")
    stage = resolve_stage() or "STAGING"
    for name, value in (("API_TOKEN", api_key), ("USER_ID", user_id), ("REPORT_ID", report_id)):
        if not value:
            print(f"No {name} supplied or found in environment as {name}", file=sys.stderr)
            sys.exit(EXIT_REPORT_FAILED)

    work_root = env.get("WORK_ROOT", DEFAULT_WORK_ROOT)
    inputs_dir = Path(env.get("INPUTS_DIR", str(Path(work_root) / "inputs")))
    outputs_dir = Path(env.get("OUTPUTS_DIR", str(Path(work_root) / "output")))
    safe_makedirs(str(inputs_dir))
    safe_makedirs(str(outputs_dir))

    try:
        print("======================  Downloading inputs =======================")
        download_inputs(str(inputs_dir), api_key=api_key, user_id=user_id, report_id=report_id, stage=stage)

        ctx = RunContext(
            outputs_dir=outputs_dir,
            inputs_dir=inputs_dir,
            unit_system=env.get("UNIT_SYSTEM") or "SI",
            env=env,
            index=_load_json(inputs_dir / "index.json"),
            geojson=_load_json(inputs_dir / "input.geojson"),
        )
        run_report(REPORTS[report_type], ctx, api_key=api_key, user_id=user_id, report_id=report_id, stage=stage)
    except Exception as exc:
        print(f"Report {report_type} failed: {exc}", file=sys.stderr)
        _upload_logs_only(outputs_dir, api_key=api_key, user_id=user_id, report_id=report_id, stage=stage)
        sys.exit(EXIT_REPORT_FAILED)

    sys.exit(EXIT_OK)


if __name__ == "__main__":
    main()
