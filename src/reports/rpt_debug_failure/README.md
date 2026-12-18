# Debug Failure Report

A report that fails on purpose, in every way a real report can fail. It exists so
the failure handling around a report can be tested without waiting for a real
report to break in the right place: the runner's logs-only upload, the shell
wrapper's fallback, the CloudWatch log capture and the bug database.

## Choosing a failure

The failure is a parameter, in this order of precedence:

1. `--failure MODE` on the command line.
2. `DEBUG_FAILURE_MODE` in the environment.
3. `parameters.failureMode` in `index.json`.
4. `generic`.

The container takes the first two. Cybercastor sends `REPORT_TYPE` and unit system;
set `DEBUG_FAILURE_MODE` on the task to pick the failure, or run the module directly.

```bash
# Direct, on a developer machine
PYTHONPATH=src python -m reports.rpt_debug_failure.main OUT GEOJSON NAME --failure segfault

# Through the runner, the way the container does it
DEBUG_FAILURE_MODE=oom:512 REPORT_TYPE=rpt-debug-failure python -m api.runReport
```

`--list-failures` prints the catalogue and exits 0.

## Failure modes

| Mode | What it does | Exit |
|---|---|---|
| `success` | Writes `report.html` and exits. | 0 |
| `no-output` | Exits without leaving any artifact. | 0 |
| `bad-output` | Writes an unusable `report.html`. | 0 |
| `generic` | Logs the error and a traceback. The standard report failure. | 1 |
| `uncaught` | Raises an exception that nothing catches. | 1 |
| `debug-raise` | As `uncaught`, but framed as a `--debug` run. | 1 |
| `exit` | Exits with `--error-code`, or `exit:N`. | N |
| `os-exit` | `os._exit(N)`: no flush, no cleanup. | N |
| `import-error` | Imports a module that does not exist. | 1 |
| `permission` | Raises `PermissionError`. | 1 |
| `decode-error` | Raises `UnicodeDecodeError`. | 1 |
| `interrupt` | Raises `KeyboardInterrupt`, as a SIGINT does. | 130 |
| `segfault` | Sends SIGSEGV. | 139 |
| `native-segfault` | Dereferences a NULL pointer in native code. | 139 |
| `abort` | Sends SIGABRT, as a failed C assertion does. | 134 |
| `bus` | Sends SIGBUS. | 138 |
| `fpe` | Sends SIGFPE. | 136 |
| `kill` | Sends SIGKILL, as an OOM kill does. | 137 |
| `term` | Sends SIGTERM, as a platform timeout does. | 143 |
| `oom` | Allocates until `MemoryError` or the OOM killer fires. `oom:MB`. | varies |
| `stack-overflow` | Recurses until the stack guard stops it. | 1 |
| `hang` | Sleeps forever; the platform timeout must kill it. | killed |
| `cpu-spin` | Loops forever, burning CPU. | killed |
| `stderr-storm` | Floods stdout and stderr, then fails. `storm:LINES`. | 1 |
| `disk-full` | Writes until `ENOSPC`, capped at `--disk-mb`. | 1 |

Aliases exist for the common alternative names (`sigsegv`, `sigkill`, `timeout`,
`out-of-memory`, `enospc`, …). `--list-failures` shows them next to each mode.

## Notes

- `oom` and `disk-full` are bounded so a test cannot take down the machine: `oom`
  allocates in `MB` chunks and `disk-full` stops at `--disk-mb` (default 2048).
- `stack-overflow` raises `RecursionError` on CPython builds with the interpreter's
  own stack guard. It is still a failure, just not always a segfault.
- The runner reports a signal-killed process as a negative exit code (`-11` for
  SIGSEGV), so a log reader sees the signal, not just "non-zero".
