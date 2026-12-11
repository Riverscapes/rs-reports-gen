"""Verify local Spatialite environment for IGO development.

Created: 2026-12-10
Created by copilot.
"""

from __future__ import annotations

import argparse
import os

from spatialite_bootstrap import verify_spatialite_env


def main() -> int:
    """Run a local preflight check for SPATIALITE_PATH and extension loading."""
    parser = argparse.ArgumentParser(description="Verify local Spatialite setup for IGO report development")
    parser.add_argument(
        "--spatialite-path",
        default=os.environ.get("SPATIALITE_PATH"),
        help="Path to mod_spatialite DLL/SO; defaults to SPATIALITE_PATH environment variable",
    )
    args = parser.parse_args()

    if not args.spatialite_path:
        print("ERROR: Missing --spatialite-path and SPATIALITE_PATH environment variable is not set.")
        return 2

    try:
        version = verify_spatialite_env(args.spatialite_path)
    except Exception as exc:
        print(f"ERROR: Spatialite verification failed: {exc}")
        return 1

    print(f"OK: Spatialite environment verified ({version}).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
