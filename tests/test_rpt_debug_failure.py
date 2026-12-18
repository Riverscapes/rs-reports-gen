"""Tests for the debug report: the failure catalogue, and that each mode fails as asked.

The report's whole job is to die in a specific way, so most of these tests are
subprocess tests: they check the real exit status and the artifacts left behind.
The signal tests are POSIX-only; a negative return code is how POSIX reports a
process killed by a signal.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from api.runReport import REPORTS, RunContext, debug_failure_args
from reports.rpt_debug_failure.main import ALIASES, FAILURES, catalogue, parse_failure, resolve_mode

REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE = "reports.rpt_debug_failure.main"
POSIX_ONLY = pytest.mark.skipif(sys.platform == "win32", reason="signal exit codes are POSIX-only")


def _run(tmp_path: Path, failure: str, *extra: str) -> subprocess.CompletedProcess[str]:
    """Run one failure mode in a throwaway output folder, and return the result."""
    return subprocess.run(
        [sys.executable, "-m", MODULE, str(tmp_path), "/tmp/does-not-matter.geojson", "Debug Report", "--failure", failure, *extra],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


# ---------------------------------------------------------------------------
# The catalogue itself
# ---------------------------------------------------------------------------


def test_catalogue_names_every_mode_and_describes_it() -> None:
    """--list-failures must name each mode, so it is discoverable without the source."""
    text = catalogue()
    for failure in FAILURES.values():
        assert failure.describe, failure.name
        assert failure.name in text
        assert failure.describe in text


def test_aliases_point_at_real_modes() -> None:
    """Every alias resolves to a canonical mode that exists."""
    assert ALIASES
    for alias, canonical in ALIASES.items():
        assert canonical in FAILURES, alias
        assert resolve_mode(alias) == canonical


def test_resolve_mode_is_lenient_about_case_and_space() -> None:
    assert resolve_mode("  SIGSEGV ") == "segfault"
    assert resolve_mode("Killed") == "kill"


def test_colon_suffix_sets_the_matching_option() -> None:
    """exit:3, oom:512, storm:100 and disk-full:64 carry a number."""
    import argparse

    args = argparse.Namespace(error_code=1, oom_mb=0, storm_lines=0, disk_mb=0)
    assert parse_failure("exit:3", args) == "exit"
    assert args.error_code == 3

    assert parse_failure("oom:512", args) == "oom"
    assert args.oom_mb == 512

    assert parse_failure("storm:100", args) == "stderr-storm"
    assert args.storm_lines == 100

    assert parse_failure("disk-full:64", args) == "disk-full"
    assert args.disk_mb == 64


# ---------------------------------------------------------------------------
# The runner's argument builder
# ---------------------------------------------------------------------------


def _context(env: dict[str, str] | None = None, index: dict | None = None) -> RunContext:
    return RunContext(
        outputs_dir=Path("/usr/local/data/output"),
        inputs_dir=Path("/usr/local/data/inputs"),
        unit_system="imperial",
        env=env or {},
        index=index or {},
        geojson={},
    )


def test_debug_failure_args_takes_the_mode_from_the_environment() -> None:
    """DEBUG_FAILURE_MODE wins, and the name may be missing without stopping the run."""
    args = debug_failure_args(_context(env={"DEBUG_FAILURE_MODE": "segfault"}))
    assert args == [
        "/usr/local/data/output",
        "/usr/local/data/inputs/input.geojson",
        "Debug Failure Report",
        "--unit_system",
        "imperial",
        "--failure",
        "segfault",
    ]


def test_debug_failure_args_falls_back_to_index_json() -> None:
    """Without the env var, parameters.failureMode in index.json is used."""
    args = debug_failure_args(_context(index={"name": "Debug Failure Report", "parameters": {"failureMode": "oom:256"}}))
    assert args[-2:] == ["--failure", "oom:256"]


def test_the_debug_report_is_registered() -> None:
    """The report type exists, and points at the debug module."""
    assert REPORTS["rpt-debug-failure"].module == MODULE


# ---------------------------------------------------------------------------
# Each class of failure, in a real subprocess
# ---------------------------------------------------------------------------


def test_list_failures_needs_no_positional_arguments(tmp_path: Path) -> None:
    """--list-failures works on its own, before the report args are parsed."""
    completed = subprocess.run(
        [sys.executable, "-m", MODULE, "--list-failures"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert completed.returncode == 0
    assert "segfault" in completed.stdout


def test_success_writes_a_report_and_exits_zero(tmp_path: Path) -> None:
    completed = _run(tmp_path, "success")
    assert completed.returncode == 0
    assert (tmp_path / "report.html").is_file()
    assert (tmp_path / "report.log").is_file()


def test_generic_logs_a_traceback_and_exits_one(tmp_path: Path) -> None:
    completed = _run(tmp_path, "generic")
    assert completed.returncode == 1
    assert "Traceback" in completed.stdout
    assert (tmp_path / "report.log").is_file()


def test_an_arbitrary_exit_code_is_honoured(tmp_path: Path) -> None:
    completed = _run(tmp_path, "exit:7")
    assert completed.returncode == 7


def test_an_unknown_failure_exits_two_and_names_the_options(tmp_path: Path) -> None:
    completed = _run(tmp_path, "not-a-failure")
    assert completed.returncode == 2
    assert "not-a-failure" in completed.stderr
    assert "segfault" in completed.stderr


def test_no_output_leaves_nothing_behind(tmp_path: Path) -> None:
    """Exit 0 with an empty output folder: succeeded, but produced nothing."""
    completed = _run(tmp_path, "no-output")
    assert completed.returncode == 0
    assert list(tmp_path.iterdir()) == []


def test_bad_output_exits_zero_with_an_unusable_report(tmp_path: Path) -> None:
    completed = _run(tmp_path, "bad-output")
    assert completed.returncode == 0
    assert (tmp_path / "report.html").read_text(encoding="utf-8").startswith("<html><body>not a report")


@POSIX_ONLY
def test_segfault_dies_by_sigsegv(tmp_path: Path) -> None:
    completed = _run(tmp_path, "segfault")
    assert completed.returncode == -11


@POSIX_ONLY
def test_native_segfault_dies_by_sigsegv(tmp_path: Path) -> None:
    """A real NULL dereference in native code, not a raised signal."""
    completed = _run(tmp_path, "native-segfault")
    assert completed.returncode == -11


@POSIX_ONLY
def test_abort_dies_by_sigabrt(tmp_path: Path) -> None:
    completed = _run(tmp_path, "abort")
    assert completed.returncode == -6


@POSIX_ONLY
def test_kill_dies_by_sigkill(tmp_path: Path) -> None:
    completed = _run(tmp_path, "kill")
    assert completed.returncode == -9


@POSIX_ONLY
def test_term_dies_by_sigterm(tmp_path: Path) -> None:
    completed = _run(tmp_path, "term")
    assert completed.returncode == -15


def test_uncaught_prints_a_traceback_and_exits_one(tmp_path: Path) -> None:
    completed = _run(tmp_path, "uncaught")
    assert completed.returncode == 1
    assert "Traceback" in completed.stderr
