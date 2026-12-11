"""Interactive launcher for Riverscapes reports.

This script scans the local ``reports`` package for report modules
with a ``main.py`` entry point and lets the user choose which one to run. It
then executes the selected report module as if it were launched with
``python -m``. Any command-line arguments provided to this launcher are passed
through to the underlying report. If no arguments are provided, the launcher
will prompt for them interactively.
"""

from __future__ import annotations

import logging
import os
import shlex
import subprocess
import sys
import traceback
from collections.abc import Iterable
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path

import questionary
from termcolor import colored

from spatialite_bootstrap import prime_windows_spatialite

BASE_PACKAGE = "reports"
SRC_ROOT = Path(__file__).resolve().parents[1] / "src"
REPORTS_DIR = SRC_ROOT / "reports"


@dataclass
class ReportEntry:
    """Container describing a launchable report module."""

    name: str
    module_path: str
    display_name: str
    launch_path: str


def iter_reports(directory: Path) -> Iterable[ReportEntry]:
    """Yield all report packages that provide a ``main.py`` entry point AND a launch.py."""

    if not directory.exists():
        raise RuntimeError(f"Reports directory not found: {directory}")

    for child in sorted(directory.iterdir()):
        if not child.is_dir():
            continue
        if not (child / "__init__.py").exists():
            continue
        if not (child / "main.py").exists():
            continue
        if not (child / "launch.py").exists():
            continue

        module_path = f"{BASE_PACKAGE}.{child.name}.main"
        launch_path = f"{BASE_PACKAGE}.{child.name}.launch"
        base_name = child.name
        if base_name.startswith("rpt_"):
            base_name = base_name[4:]
        display = base_name.replace("_", " ").title()
        yield ReportEntry(name=child.name, module_path=module_path, display_name=display, launch_path=launch_path)


def choose_report() -> ReportEntry | None:
    """Prompt the user to pick a report, falling back to manual input."""
    reports = list(iter_reports(REPORTS_DIR))

    if not reports:
        print("No launchable reports were found.")
        return None

    question_choices_q = [questionary.Choice(title="📋 " + entry.display_name, value=entry) for entry in reports]
    report = questionary.select(
        "Select a report to launch",
        choices=question_choices_q,
    ).ask()

    return report


def gather_arguments(entry: ReportEntry) -> list[str]:
    """Collect arguments to forward to the selected report."""

    if len(sys.argv) > 1:
        return sys.argv[1:]

    defaults: list[str] = []
    try:
        module = import_module(entry.launch_path)
        env_defaults = getattr(module, "main", None)
        if callable(env_defaults):
            result = env_defaults()
            if result is None:
                print(colored("Report setup was cancelled by user. Exiting.", "yellow"))
                sys.exit(0)
            defaults = [str(arg) for arg in result]
    except Exception as exc:  # pragma: no cover - defensive safety net
        print(colored(exc, "red"))
        sys.exit(1)

    return defaults


def launch_report(entry: ReportEntry, extra_args: list[str]) -> int:
    """Execute the report module within this process and return its exit code."""

    module_path = entry.module_path
    src_path = str(SRC_ROOT)
    prime_session = None

    if entry.name == "rpt_igo_project":
        if not extra_args:
            raise ValueError("Missing required spatialite_path argument for rpt_igo_project")
        try:
            prime_session = prime_windows_spatialite(extra_args[0], strict=True)
        except Exception as exc:
            print(colored(f"Spatialite in-process preflight failed: {exc}", "yellow"))
            print(colored("Falling back to isolated IGO runner for local compatibility.", "yellow"))
            return _launch_igo_project_isolated(entry, extra_args)

    # Now run the main() function of the selected report module.
    sys.argv = [module_path] + extra_args
    sys.path.insert(0, src_path)

    module = import_module(entry.module_path)

    print(f"Launching report: {entry.display_name}")
    print(f"Module path: {entry.module_path}")
    print(f"Arguments: {' '.join(shlex.quote(arg) for arg in sys.argv)}")

    # Run the main() function from the imported module
    logging.getLogger("LOGGER").propagate = False

    if hasattr(module, "main") and callable(module.main):
        try:
            rerun = True
            while rerun:
                result = module.main()
                # Now add a questionary input Y/n to decide if we want to rerun with the same parameters
                rerun = questionary.confirm("Do you want to rerun the report with the same parameters?", default=False).ask()
            return 0
        except SystemExit as exc:
            # Handle sys.exit() calls in the report
            return exc.code if isinstance(exc.code, int) else 1
        except Exception as exc:
            print(colored(f"Error running report: {exc}", "red"))
            traceback.print_exc()
            return 1
        finally:
            if prime_session is not None:
                prime_session.close()
    else:
        print(colored(f"Module {entry.module_path} does not have a callable main() function.", "red"))
        if prime_session is not None:
            prime_session.close()
        return 1


def _launch_igo_project_isolated(entry: ReportEntry, extra_args: list[str]) -> int:
    """Run IGO in an isolated child process for environments where debug state interferes."""
    wrapper_path = Path(__file__).resolve().parent / "run_igo_with_preload.py"
    if not wrapper_path.exists():
        raise FileNotFoundError(f"Missing local IGO wrapper script: {wrapper_path}")

    child_env = dict(os.environ)
    for key in list(child_env):
        key_upper = key.upper()
        if key_upper.startswith("PYDEVD_") or key_upper.startswith("DEBUGPY_"):
            child_env.pop(key, None)
        elif "PYDEVD" in key_upper or "DEBUGPY" in key_upper:
            child_env.pop(key, None)
    child_env.pop("PYTHONPATH", None)
    child_env["PYTHONNOUSERSITE"] = "1"
    cmd = [sys.executable, "-I", str(wrapper_path), *extra_args]

    print(f"Launching report: {entry.display_name}")
    print(f"Module path: {entry.module_path}")
    print(f"Arguments: {' '.join(shlex.quote(arg) for arg in cmd)}")
    completed = subprocess.run(cmd, env=child_env, check=False)
    return completed.returncode


def main() -> int:
    """Main entry point for the report launcher.

    Returns:
        int: Exit code from the launched report, or 0 if no report was run.
    """

    selection = choose_report()
    if selection is None:
        print("No report selected. Exiting.")
        return 0

    extra_args = gather_arguments(selection)
    return launch_report(selection, extra_args)


if __name__ == "__main__":
    sys.exit(main())
