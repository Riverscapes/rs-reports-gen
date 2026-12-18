"""Prove the generic runner builds the argv the old ``fargate-rpt-*.sh`` scripts built.

Those thirteen shell scripts are the specification for this migration, so this
test reads them instead of repeating their contents. For each script it extracts
the ``python -m reports.<pkg>.main`` invocation, expands the shell's variables to
the fixture values below, and compares that with what ``api.runReport`` builds
from the same fixture.

The two sides are joined on the report module, so there is no second, hand-written
copy of the report-type mapping to drift out of step. This is the net that makes it
safe to delete the scripts in a follow-up change.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from api import runReport
from api.runReport import REPORTS, RunContext, report_types, unknown_report_type_message

REPO_ROOT = Path(__file__).resolve().parents[1]
AUTOMATION_DIR = REPO_ROOT / "scripts" / "automation"
GENERIC_SCRIPT = AUTOMATION_DIR / "fargate-report.sh"

MODULE_PATTERN = re.compile(r"python\s+-m\s+(reports\.[\w.]+)")
VARIABLE_PATTERN = re.compile(r"\$\{?([A-Za-z_][A-Za-z0-9_]*)\}?")
ARRAY_PATTERN = r"CMD=\(\s*{invocation}(.*?)\n\s*\)"
APPEND_PATTERN = r'if \[\[ "\$(\w+)" == "true" \]\]; then\s*CMD\+=\((.*?)\)'

OUTPUTS_DIR = Path("/usr/local/data/output")
INPUTS_DIR = Path("/usr/local/data/inputs")

# The debug report is a test tool with no legacy fargate-rpt-*.sh script. It is a
# valid report type, but it is not one of the thirteen the migration pinned.
DEBUG_MODULE = "reports.rpt_debug_failure.main"

INDEX_JSON: dict[str, Any] = {
    "name": "Fixture Report",
    "parameters": {"guessedName": "Guessed Name", "unitSystem": "imperial"},
}
GEOJSON: dict[str, Any] = {
    "type": "FeatureCollection",
    "properties": {"id": "1702001510", "label": "Fixture Report"},
    "features": [{"type": "Feature", "properties": {"level_path": "55000500001172"}}],
}

# The values the shell expands. The report name is the same string in both places
# it can come from (index.json and the AOI label) so one entry serves every script.
SCRIPT_VARIABLES = {
    "REPORT_NAME": INDEX_JSON["name"],
    "HUCID": GEOJSON["properties"]["id"],
    "LEVEL_PATH": GEOJSON["features"][0]["properties"]["level_path"],
    "GUESSED_NAME": INDEX_JSON["parameters"]["guessedName"],
    "UNIT_SYSTEM": "imperial",
    "INPUTS_DIR": str(INPUTS_DIR),
    "OUTPUTS_DIR": str(OUTPUTS_DIR),
    "PROJECT_DIR": str(OUTPUTS_DIR / "project"),
    "GENERATE_PBI": "true",
    "INCLUDE_GEOMETRY": "true",
}


def _context() -> RunContext:
    """The runner's view of the container, built from the fixture above."""
    return RunContext(
        outputs_dir=OUTPUTS_DIR,
        inputs_dir=INPUTS_DIR,
        unit_system="imperial",
        env=SCRIPT_VARIABLES,
        index=INDEX_JSON,
        geojson=GEOJSON,
    )


def _expand(token: str) -> str:
    """Replace ``$NAME`` / ``${NAME}`` with the fixture value."""

    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        assert name in SCRIPT_VARIABLES, f"unhandled shell variable ${name}; add it to SCRIPT_VARIABLES"
        return SCRIPT_VARIABLES[name]

    return VARIABLE_PATTERN.sub(replace, token)


def _script_argv(path: Path) -> tuple[str, list[str]]:
    """Return ``(module, argv)`` for one fargate script, with variables expanded."""
    text = re.sub(r"\\\n\s*", " ", path.read_text())  # join the line continuations
    invocation = MODULE_PATTERN.search(text)
    assert invocation, f"{path.name}: no `python -m reports.<pkg>.main` invocation"

    # rpt-data-mart keeps its argv in a bash array so it can append optional flags.
    # Every other script passes its arguments inline.
    array = re.search(ARRAY_PATTERN.format(invocation=re.escape(invocation.group(0))), text, re.DOTALL)
    if array:
        tokens = shlex.split(array.group(1))
        for append in re.finditer(APPEND_PATTERN, text, re.DOTALL):
            if SCRIPT_VARIABLES.get(append.group(1)) == "true":
                tokens.extend(shlex.split(append.group(2)))
    else:
        tokens = shlex.split(text[invocation.end() :].split("\n", 1)[0])

    return invocation.group(1), [_expand(token) for token in tokens]


@pytest.fixture(scope="module")
def script_argv() -> dict[str, tuple[str, list[str]]]:
    """Every old script, keyed by the report module it runs."""
    parsed: dict[str, tuple[str, list[str]]] = {}
    for path in sorted(AUTOMATION_DIR.glob("fargate-rpt-*.sh")):
        module, argv = _script_argv(path)
        parsed[module] = (path.name, argv)
    return parsed


def test_the_old_scripts_are_the_specification() -> None:
    """Thirteen scripts, and a registry entry for each of their report modules."""
    scripts = sorted(path.name for path in AUTOMATION_DIR.glob("fargate-rpt-*.sh"))
    assert len(scripts) == 13, scripts
    script_modules = {_script_argv(path)[0] for path in sorted(AUTOMATION_DIR.glob("fargate-rpt-*.sh"))}
    registry_modules = {spec.module for spec in REPORTS.values()}
    # A report type may be added without a legacy script (rpt-debug-failure is one),
    # but every legacy script must still be matched by a registry entry.
    assert script_modules <= registry_modules, sorted(script_modules - registry_modules)


@pytest.mark.parametrize("report_type", [name for name in report_types() if REPORTS[name].module != DEBUG_MODULE])
def test_argv_matches_the_old_script(report_type: str, script_argv: dict[str, tuple[str, list[str]]]) -> None:
    """The registry builds exactly the argv its script built, for all 13 legacy types."""
    spec = REPORTS[report_type]
    script_name, expected = script_argv[spec.module]
    assert spec.build_args(_context()) == expected, f"{report_type} no longer matches {script_name}"


def test_report_types_are_unique_modules() -> None:
    """No two report types may share a module, or the join above would hide one."""
    modules = [spec.module for spec in REPORTS.values()]
    assert len(modules) == len(set(modules)) == 14


def test_unknown_report_type_exits_non_zero_and_lists_the_valid_values() -> None:
    """Acceptance: a bad REPORT_TYPE stops before any download and names the options."""
    completed = subprocess.run(
        [sys.executable, "-m", "api.runReport"],
        cwd=REPO_ROOT,
        env={**os.environ, "REPORT_TYPE": "not-a-report"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode != 0
    output = completed.stdout + completed.stderr
    assert "not-a-report" in output
    for name in report_types():
        assert name in output

    # And the message itself lists them, in a stable order.
    assert unknown_report_type_message("nope").count("- ") == 14


def test_generic_script_calls_the_runner_and_keeps_the_container_contract() -> None:
    """The wrapper keeps the guards, the markers and the fallback its siblings had."""
    text = GENERIC_SCRIPT.read_text()
    assert "python -m api.runReport" in text
    assert '(: "${REPORT_TYPE?}")' in text
    assert '(: "${REPORT_ID?}")' in text
    assert "<<PROCESS COMPLETE>>" in text
    assert "<<REPORT PROCESS ENDED WITH AN ERROR>>" in text
    assert "--log-only" in text
    assert "df -h" in text
    assert os.access(GENERIC_SCRIPT, os.X_OK)


# ---------------------------------------------------------------------------
# End-to-end: a fake container, with the API and the report process replaced.
# ---------------------------------------------------------------------------


class _Completed:
    """Stand-in for ``subprocess.CompletedProcess``."""

    def __init__(self, returncode: int) -> None:
        self.returncode = returncode


class _FakeSubprocess:
    """Record each report run instead of starting a process."""

    def __init__(self, outputs_dir: Path, returncode: int = 0) -> None:
        self.outputs_dir = outputs_dir
        self.returncode = returncode
        self.invocations: list[list[str]] = []

    def run(self, argv: list[str], check: bool = False) -> _Completed:
        """Write a report artifact, as a real report would."""
        del check
        self.invocations.append(list(argv))
        self.outputs_dir.mkdir(parents=True, exist_ok=True)
        (self.outputs_dir / "report.html").write_text("<html/>", encoding="utf-8")
        return _Completed(self.returncode)


def _fake_api(monkeypatch: pytest.MonkeyPatch, uploads: list[dict[str, Any]]) -> None:
    """Replace the two API calls with ones that touch the local filesystem only."""

    def fake_download(inputs_dir: str, *, api_key: str, user_id: str, report_id: str, stage: str) -> None:
        del api_key, user_id, report_id, stage
        inputs = Path(inputs_dir)
        inputs.mkdir(parents=True, exist_ok=True)
        (inputs / "index.json").write_text(json.dumps(INDEX_JSON), encoding="utf-8")
        (inputs / "input.geojson").write_text(json.dumps(GEOJSON), encoding="utf-8")

    def fake_upload(outputs_dir: str, *, api_key: str, user_id: str, report_id: str, stage: str, log_only: bool = False) -> None:
        del api_key, user_id, report_id, stage
        uploads.append({"outputs_dir": outputs_dir, "log_only": log_only})

    monkeypatch.setattr(runReport, "download_inputs", fake_download)
    monkeypatch.setattr(runReport, "upload_outputs", fake_upload)


def _set_container_env(monkeypatch: pytest.MonkeyPatch, work_root: Path, report_type: str) -> None:
    """The environment the front-end and cybercastor provide."""
    for name, value in (
        ("REPORT_TYPE", report_type),
        ("REPORT_ID", "report-id"),
        ("USER_ID", "user-id"),
        ("API_TOKEN", "api-token"),
        ("STAGE", "STAGING"),
        ("UNIT_SYSTEM", "imperial"),
        ("WORK_ROOT", str(work_root)),
    ):
        monkeypatch.setenv(name, value)


def test_main_runs_the_selected_report_end_to_end(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Acceptance 1: REPORT_TYPE selects the report, and the shared flow runs."""
    uploads: list[dict[str, Any]] = []
    fake_process = _FakeSubprocess(tmp_path / "output")
    _fake_api(monkeypatch, uploads)
    monkeypatch.setattr(runReport, "subprocess", fake_process)
    _set_container_env(monkeypatch, tmp_path, "rivers-need-space")

    with pytest.raises(SystemExit) as exit_info:
        runReport.main()

    assert exit_info.value.code == runReport.EXIT_OK
    assert fake_process.invocations == [
        [
            sys.executable,
            "-m",
            "reports.rpt_rivers_need_space.main",
            str(tmp_path / "output"),
            str(tmp_path / "inputs" / "input.geojson"),
            "Fixture Report",
            "--include_pdf",
            "--unit_system",
            "imperial",
        ]
    ]
    # The outputs are zipped, and only the outputs -- never the logs-only path.
    assert (tmp_path / "output" / "report.zip").is_file()
    assert [upload["log_only"] for upload in uploads] == [False]


def test_main_uploads_logs_only_when_the_report_fails(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Acceptance 3: a failing report uploads logs only and exits non-zero."""
    uploads: list[dict[str, Any]] = []
    _fake_api(monkeypatch, uploads)
    monkeypatch.setattr(runReport, "subprocess", _FakeSubprocess(tmp_path / "output", returncode=3))
    _set_container_env(monkeypatch, tmp_path, "rivers-need-space")

    with pytest.raises(SystemExit) as exit_info:
        runReport.main()

    assert exit_info.value.code == runReport.EXIT_REPORT_FAILED
    assert [upload["log_only"] for upload in uploads] == [True]
    assert not (tmp_path / "output" / "report.zip").exists()


def test_main_rejects_an_unknown_report_type_before_downloading(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Acceptance 2, in process: no download, no upload, exit non-zero."""
    uploads: list[dict[str, Any]] = []
    _fake_api(monkeypatch, uploads)
    monkeypatch.setattr(runReport, "subprocess", _FakeSubprocess(tmp_path / "output"))
    _set_container_env(monkeypatch, tmp_path, "not-a-report")

    with pytest.raises(SystemExit) as exit_info:
        runReport.main()

    assert exit_info.value.code == runReport.EXIT_BAD_REPORT_TYPE
    assert uploads == []
    assert not (tmp_path / "inputs").exists()
