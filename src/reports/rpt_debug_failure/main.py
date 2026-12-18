"""A report that fails on purpose, in every way a real report can fail.

Why this exists
---------------
Our failure handling is only as good as the failures we test it with. The runner's
logs-only upload, the shell wrapper's fallback, the CloudWatch log capture and the
bug database all depend on how a container dies. A real report is a poor test
subject: it needs data, it takes minutes, and it fails in one place, one way.

This report fails on demand, at a chosen point, in a chosen way. Use it to prove
that a dead container still delivers its logs, that an exit code is read back
correctly, and that a signal-killed process is reported as a signal and not as a
plain non-zero exit.

Choosing the failure
--------------------
The failure is a parameter, in this order of precedence:

1. ``--failure MODE`` on the command line.
2. The ``DEBUG_FAILURE_MODE`` environment variable.
3. ``parameters.failureMode`` in ``index.json``.
4. ``generic``.

Run ``--list-failures`` for the catalogue, or read it below.

The catalogue
-------------
Clean paths (the report does not fail, so the runner does not fail):

``success``
    Write a small ``report.html`` and exit 0.
``no-output``
    Exit 0 without leaving a single artifact. Tests "succeeded but produced
    nothing".
``bad-output``
    Write garbage into ``report.html`` and exit 0. Tests a consumer that chokes
    on a successful run.

Python-level failures (the report exits with a code, logs stay on stdout):

``generic``
    Log the error and a traceback, then exit 1. The standard report failure,
    exactly what ``report_main_wrapper`` does. Aliases: ``error``,
    ``exception``, ``standard``.
``uncaught``
    Raise an exception that nothing catches. Python prints the traceback on
    stderr and exits 1. Alias: ``raise``.
``debug-raise``
    The same, framed as a report run with ``--debug``.
``exit``
    Exit with ``--error-code`` (default 1). ``--failure exit:N`` sets it to N.
    Alias: ``code``.
``os-exit``
    ``os._exit(N)``: leave without flushing or running cleanup. Tests a process
    that dies and loses its buffered log. Alias: ``hard-exit``.
``import-error``
    Import a module that does not exist. Alias: ``bad-import``.
``permission``
    Raise ``PermissionError``. Alias: ``eacces``.
``decode-error``
    Read binary data as UTF-8 and raise ``UnicodeDecodeError``. Alias:
    ``unicode``.
``interrupt``
    Raise ``KeyboardInterrupt``, as a SIGINT would. Aliases: ``sigint``,
    ``keyboard-interrupt``.

Signals (the process is killed, so the runner reports a negative exit code):

``segfault``
    Send SIGSEGV to self. Alias: ``sigsegv``.
``native-segfault``
    Dereference a NULL pointer in native code: a real hardware fault, not a
    raised signal. Alias: ``hard-segfault``.
``abort``
    Send SIGABRT, as a failing C assertion does. Aliases: ``sigabrt``,
    ``fatal``.
``bus``
    Send SIGBUS. Alias: ``sigbus``.
``fpe``
    Send SIGFPE. Alias: ``sigfpe``.
``kill``
    Send SIGKILL. This is what the kernel does to an OOM-killed container.
    Aliases: ``sigkill``, ``oom-kill``, ``killed``.
``term``
    Send SIGTERM, as a platform timeout does. Alias: ``sigterm``.

Resource failures:

``oom``
    Allocate memory until Python raises ``MemoryError`` or the container's OOM
    killer fires. ``--failure oom:MB`` allocates MB at a time (default 256).
    Alias: ``out-of-memory``.
``stack-overflow``
    Recurse with the limit raised until the stack guard stops us: a
    ``RecursionError``, or a segfault where Python's own guard is not enough.
    Alias: ``recursion``.
``disk-full``
    Write to the output folder until the disk is full. Stops at ``--disk-mb``
    (default 2048) and raises a simulated ``ENOSPC`` so a test never really
    fills the container. Aliases: ``enospc``, ``no-space``.

Stalls (the report never returns; the platform must kill it):

``hang``
    Sleep forever. Aliases: ``timeout``, ``sleep``.
``cpu-spin``
    Loop forever, burning CPU. Aliases: ``spin``, ``infinite-loop``, ``busy``.

Noise:

``stderr-storm``
    Print ``--storm-lines`` lines (default 5000) on stdout and stderr, then
    fail with ``generic``. Tests log volume and truncation. Aliases:
    ``log-storm``, ``storm``.

Usage::

    python -m reports.rpt_debug_failure.main OUT GEOJSON NAME --failure segfault
    DEBUG_FAILURE_MODE=oom:512 python -m api.runReport
"""

from __future__ import annotations

import argparse
import ctypes
import errno
import importlib
import logging
import os
import signal
import sys
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from rsxml import Logger

from reports.rpt_debug_failure import __version__ as report_version
from util.report_entrypoint import build_report_parser, parse_report_args

DEFAULT_FAILURE = "generic"
DEFAULT_OOM_MB = 256
DEFAULT_STORM_LINES = 5000
DEFAULT_DISK_MB = 2048


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _flush() -> None:
    """Push buffered stdout and stderr out before we die or signal ourselves."""
    sys.stdout.flush()
    sys.stderr.flush()


def _write(path: Path, text: str) -> None:
    """Write a small text artifact, creating its folder if needed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _libc() -> ctypes.CDLL:
    """The C library, for the modes that fault in native code."""
    return ctypes.CDLL(None)


def _kill_self(name: str) -> None:
    """Send ourselves signal *name*, then fail loudly if it did not terminate us."""
    sig = getattr(signal, name, None)
    if sig is None:
        raise RuntimeError(f"{name} does not exist on this platform")
    _flush()
    os.kill(os.getpid(), sig)
    # A signal we installed a handler for, or one the OS ignored, lands here.
    raise RuntimeError(f"{name} did not terminate the process")


# ---------------------------------------------------------------------------
# The failure modes
#
# Each takes (args, output_path, code, log) and ends the process. None of them
# returns, except a mode that is supposed to exit cleanly.
# ---------------------------------------------------------------------------


def fail_success(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Write a small report and exit 0. The control."""
    _write(output_path / "report.html", "<html><body><h1>Debug report: success</h1></body></html>")
    log.info("Wrote report.html and will exit 0")
    _flush()
    sys.exit(0)


def fail_no_output(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Exit 0 without leaving an artifact. Succeeded, but produced nothing."""
    log.info("Exiting 0 and removing every artifact")
    logging.shutdown()  # closes and flushes the log file so it can be removed
    for path in sorted(output_path.rglob("*")):
        if path.is_file():
            path.unlink()
    os._exit(0)


def fail_bad_output(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Write garbage into report.html and exit 0. A consumer must reject it."""
    _write(output_path / "report.html", "<html><body>not a report: \x00\x01\x02 truncated")
    log.info("Wrote a deliberately unusable report.html and will exit 0")
    _flush()
    sys.exit(0)


def fail_generic(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """The standard report failure: log the error and a traceback, then exit 1."""
    try:
        raise RuntimeError("rpt-debug-failure: simulated report error")
    except Exception as exc:  # noqa: BLE001 - we are the failure
        log.error(exc)
        traceback.print_exc(file=sys.stdout)
        _flush()
        sys.exit(code or 1)


def fail_uncaught(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Raise and let Python report it. Nothing catches this."""
    _flush()
    raise RuntimeError("rpt-debug-failure: simulated uncaught exception")


def fail_debug_raise(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """The same uncaught failure, as a report run with ``--debug`` would raise it."""
    _flush()
    raise RuntimeError("rpt-debug-failure: simulated uncaught exception (debug mode)")


def fail_exit(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Exit with an arbitrary code."""
    log.info(f"Exiting with code {code}")
    _flush()
    sys.exit(code)


def fail_os_exit(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Leave the process with os._exit, skipping flush and cleanup."""
    print("rpt-debug-failure: calling os._exit; buffered output after this point is lost", flush=True)
    log.info("Calling os._exit")
    os._exit(code)


def fail_import_error(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Import what does not exist."""
    _flush()
    importlib.import_module("rs_reports_gen_this_module_does_not_exist")
    raise RuntimeError("the import unexpectedly succeeded")


def fail_permission(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Raise the error a locked file gives."""
    _flush()
    raise PermissionError(errno.EACCES, "rpt-debug-failure: simulated permission denied", str(output_path))


def fail_decode_error(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Read binary data as UTF-8, which cannot succeed."""
    target = output_path / "binary.bin"
    target.write_bytes(b"\xff\xfe\x00\x00 not utf-8")
    _flush()
    with target.open(encoding="utf-8") as handle:
        handle.read()
    raise RuntimeError("the decode unexpectedly succeeded")


def fail_interrupt(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Raise KeyboardInterrupt, the way a SIGINT arrives."""
    _flush()
    raise KeyboardInterrupt("rpt-debug-failure: simulated interrupt")


def fail_segfault(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Signal ourselves with SIGSEGV."""
    log.info("Sending SIGSEGV to self")
    _kill_self("SIGSEGV")


def fail_native_segfault(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Fault in native code by dereferencing a NULL pointer."""
    log.info("Dereferencing a NULL pointer in native code")
    _flush()
    ctypes.string_at(0)
    raise RuntimeError("the native fault did not terminate the process")


def fail_abort(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Abort the process through libc, as a failed C assertion does."""
    log.info("Calling libc abort()")
    _flush()
    _libc().abort()
    raise RuntimeError("abort() did not terminate the process")


def fail_bus(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Signal ourselves with SIGBUS."""
    log.info("Sending SIGBUS to self")
    _kill_self("SIGBUS")


def fail_fpe(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Signal ourselves with SIGFPE."""
    log.info("Sending SIGFPE to self")
    _kill_self("SIGFPE")


def fail_kill(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Signal ourselves with SIGKILL, which nothing can catch."""
    log.info("Sending SIGKILL to self (nothing can catch this)")
    _kill_self("SIGKILL")


def fail_term(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Signal ourselves with SIGTERM, as a platform timeout does."""
    log.info("Sending SIGTERM to self")
    _kill_self("SIGTERM")


def fail_oom(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Allocate memory until Python or the container's OOM killer stops us."""
    step_mb = args.oom_mb or DEFAULT_OOM_MB
    log.info(f"Allocating {step_mb} MB at a time until something stops us")
    print(f"rpt-debug-failure: allocating {step_mb} MB chunks", flush=True)
    held: list[bytearray] = []
    while True:
        # bytearray zero-fills, so every page is touched and really committed.
        held.append(bytearray(step_mb * 1024 * 1024))
        if len(held) % 4 == 0:
            print(f"rpt-debug-failure: holding {len(held) * step_mb} MB", flush=True)
    raise RuntimeError("the allocation unexpectedly stopped")


def fail_stack_overflow(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Recurse with the limit raised, until Python's recursion guard stops us."""
    log.info("Recursing with the recursion limit raised out of the way")
    sys.setrecursionlimit(10**7)
    _flush()

    def recurse(_depth: int) -> None:
        recurse(_depth + 1)

    recurse(0)
    raise RuntimeError("the recursion unexpectedly stopped")


def fail_hang(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Sleep forever. The platform's timeout has to end this."""
    log.info("Sleeping forever")
    print("rpt-debug-failure: sleeping until the platform kills this task", flush=True)
    _flush()
    while True:
        if hasattr(signal, "pause"):
            signal.pause()
        else:  # pragma: no cover - Windows only
            time.sleep(3600)


def fail_cpu_spin(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Loop forever, burning CPU."""
    log.info("Spinning forever")
    print("rpt-debug-failure: spinning until the platform kills this task", flush=True)
    _flush()
    while True:
        pass


def fail_stderr_storm(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Flood stdout and stderr, then fail with the standard failure."""
    lines = args.storm_lines or DEFAULT_STORM_LINES
    log.info(f"Printing {lines} lines on stdout and stderr, then failing")
    for index in range(lines):
        print(f"rpt-debug-failure: storm line {index} on stdout", flush=True)
        if index % 2:
            print(f"rpt-debug-failure: storm line {index} on stderr", file=sys.stderr, flush=True)
    fail_generic(args, output_path, code, log)


def fail_disk_full(args: argparse.Namespace, output_path: Path, code: int, log: Logger) -> None:
    """Write until the disk is full, stopping at a cap so a test cannot fill it."""
    limit_mb = args.disk_mb or DEFAULT_DISK_MB
    target = output_path / "disk_filler.bin"
    chunk = b"\0" * (1024 * 1024)
    written = 0
    log.info(f"Writing up to {limit_mb} MB to provoke ENOSPC")
    _flush()
    with target.open("wb") as handle:
        while written < limit_mb:
            handle.write(chunk)
            written += 1
            if written % 256 == 0:
                print(f"rpt-debug-failure: wrote {written} MB", flush=True)
        handle.flush()
        os.fsync(handle.fileno())  # a real full disk surfaces here
    target.unlink()  # leave the container as we found it
    raise OSError(errno.ENOSPC, "rpt-debug-failure: simulated no space left on device (cap reached)")


# ---------------------------------------------------------------------------
# The registry
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Failure:
    """One way to fail: its canonical name, what it does, and the function that does it."""

    name: str
    describe: str
    run: Callable[[argparse.Namespace, Path, int, Logger], None]
    aliases: tuple[str, ...] = ()


FAILURES: dict[str, Failure] = {
    failure.name: failure
    for failure in (
        Failure("success", "Write a small report.html and exit 0.", fail_success),
        Failure("no-output", "Exit 0 and leave no artifact at all.", fail_no_output, ("empty", "silent")),
        Failure("bad-output", "Exit 0 with an unusable report.html.", fail_bad_output, ("corrupt-output",)),
        Failure("generic", "Log the error and a traceback, then exit 1.", fail_generic, ("error", "exception", "standard")),
        Failure("uncaught", "Raise an exception that nothing catches.", fail_uncaught, ("raise",)),
        Failure("debug-raise", "Raise as a report run with --debug would.", fail_debug_raise),
        Failure("exit", "Exit with --error-code (default 1).", fail_exit, ("code",)),
        Failure("os-exit", "os._exit: leave without flushing or cleanup.", fail_os_exit, ("hard-exit",)),
        Failure("import-error", "Import a module that does not exist.", fail_import_error, ("bad-import",)),
        Failure("permission", "Raise PermissionError.", fail_permission, ("eacces",)),
        Failure("decode-error", "Raise UnicodeDecodeError.", fail_decode_error, ("unicode",)),
        Failure("interrupt", "Raise KeyboardInterrupt, as a SIGINT does.", fail_interrupt, ("sigint", "keyboard-interrupt")),
        Failure("segfault", "Send SIGSEGV to self.", fail_segfault, ("sigsegv",)),
        Failure("native-segfault", "Dereference a NULL pointer in native code.", fail_native_segfault, ("hard-segfault",)),
        Failure("abort", "Send SIGABRT, as a failed C assertion does.", fail_abort, ("sigabrt", "fatal")),
        Failure("bus", "Send SIGBUS.", fail_bus, ("sigbus",)),
        Failure("fpe", "Send SIGFPE.", fail_fpe, ("sigfpe",)),
        Failure("kill", "Send SIGKILL, as an OOM kill does.", fail_kill, ("sigkill", "oom-kill", "killed")),
        Failure("term", "Send SIGTERM, as a platform timeout does.", fail_term, ("sigterm",)),
        Failure("oom", "Allocate memory until Python or the OOM killer stops us.", fail_oom, ("out-of-memory",)),
        Failure("stack-overflow", "Recurse until the stack guard stops us.", fail_stack_overflow, ("recursion",)),
        Failure("hang", "Sleep forever until the platform kills the task.", fail_hang, ("timeout", "sleep")),
        Failure("cpu-spin", "Loop forever, burning CPU.", fail_cpu_spin, ("spin", "infinite-loop", "busy")),
        Failure("stderr-storm", "Flood stdout and stderr, then fail.", fail_stderr_storm, ("log-storm", "storm")),
        Failure("disk-full", "Write until ENOSPC, capped at --disk-mb.", fail_disk_full, ("enospc", "no-space")),
    )
}

ALIASES: dict[str, str] = {alias: failure.name for failure in FAILURES.values() for alias in failure.aliases}

# Modes whose ":N" suffix sets a numeric option instead of an exit code.
_MODE_OPTIONS: dict[str, str] = {
    "exit": "error_code",
    "code": "error_code",
    "os-exit": "error_code",
    "hard-exit": "error_code",
    "oom": "oom_mb",
    "out-of-memory": "oom_mb",
    "storm": "storm_lines",
    "log-storm": "storm_lines",
    "stderr-storm": "storm_lines",
    "disk-full": "disk_mb",
    "enospc": "disk_mb",
    "no-space": "disk_mb",
}


def resolve_mode(raw: str) -> str:
    """Canonical name for *raw*, an alias or a name, lower-cased."""
    name = (raw or "").strip().lower()
    return ALIASES.get(name, name)


def parse_failure(raw: str, args: argparse.Namespace) -> str:
    """Resolve ``--failure``, applying a ``:N`` suffix to the matching option.

    ``exit:3`` sets ``args.error_code`` to 3; ``oom:512`` sets ``args.oom_mb``;
    ``storm:100`` sets ``args.storm_lines``; ``disk-full:64`` sets
    ``args.disk_mb``. Returns the canonical mode name.
    """
    text = (raw or "").strip().lower()
    if ":" in text:
        head, _, tail = text.partition(":")
        if tail.isdigit():
            option = _MODE_OPTIONS.get(head)
            if option is not None:
                setattr(args, option, int(tail))
            text = head
    return resolve_mode(text)


def catalogue() -> str:
    """The human-readable list of failure modes, for ``--list-failures`` and errors."""
    lines = ["Available failures (--failure MODE, or DEBUG_FAILURE_MODE):", ""]
    for failure in FAILURES.values():
        aliases = f"  (aliases: {', '.join(failure.aliases)})" if failure.aliases else ""
        lines.append(f"  {failure.name:<16} {failure.describe}{aliases}")
    lines += [
        "",
        "A mode may take a number after a colon:",
        "  exit:N        exit with code N (also --error-code N)",
        "  oom:MB        allocate MB at a time (also --oom-mb MB)",
        "  storm:LINES   print LINES lines (also --storm-lines LINES)",
        "  disk-full:MB  write at most MB (also --disk-mb MB)",
    ]
    return "\n".join(lines)


def unknown_failure_message(raw: str) -> str:
    """The message printed when a failure mode is not in the registry."""
    return f"Unknown failure {raw!r}. Run --list-failures to see the options."


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def _build_parser() -> argparse.ArgumentParser:
    """The report's CLI: the common report shape plus the failure parameters."""
    parser = build_report_parser("Debug report: fail on demand, any way a report can")
    parser.add_argument(
        "--failure",
        default=os.environ.get("DEBUG_FAILURE_MODE", DEFAULT_FAILURE),
        help=f"Failure to simulate (default {DEFAULT_FAILURE}). See --list-failures.",
    )
    parser.add_argument("--error-code", type=int, default=1, help="Exit code for the exit and os-exit modes.")
    parser.add_argument("--oom-mb", type=int, default=0, help=f"Allocation step in MB for the oom mode (default {DEFAULT_OOM_MB}).")
    parser.add_argument("--storm-lines", type=int, default=0, help=f"Lines for stderr-storm (default {DEFAULT_STORM_LINES}).")
    parser.add_argument("--disk-mb", type=int, default=0, help=f"Upper bound in MB for disk-full (default {DEFAULT_DISK_MB}).")
    parser.add_argument("--list-failures", action="store_true", help="Print the failure catalogue and exit.")
    return parser


def main() -> None:
    """Run the requested failure."""
    # --list-failures must work on its own, before the positional report args are required.
    if "--list-failures" in sys.argv[1:]:
        print(catalogue())
        sys.exit(0)

    parser = _build_parser()
    args, output_path = parse_report_args(parser)

    mode = parse_failure(args.failure, args)
    if mode not in FAILURES:
        print(unknown_failure_message(args.failure), file=sys.stderr)
        print(catalogue(), file=sys.stderr)
        sys.exit(2)

    log = Logger("Setup")
    log.setup(log_path=output_path / "report.log", log_level=logging.DEBUG)
    log.title("rs-rpt-debug-failure")
    log.info(f"Report Version: {report_version}")
    log.info(f"Output path: {output_path}")
    log.info(f"Failure requested: {mode}")
    print(f"rpt-debug-failure: simulating failure {mode!r} in {output_path}", flush=True)

    FAILURES[mode].run(args, output_path, args.error_code, log)

    # No mode reaches here: every one of them ends the process. Reaching here is a bug.
    print(f"rpt-debug-failure: failure {mode!r} returned without failing", file=sys.stderr, flush=True)
    sys.exit(3)


if __name__ == "__main__":
    main()
