"""Isolated IGO runner with Spatialite priming for local development.

Created: 2026-12-10
Created by copilot.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from spatialite_bootstrap import prime_windows_spatialite


def main() -> int:
    """Run IGO report main in an isolated process after Spatialite priming."""
    if len(sys.argv) < 2:
        raise ValueError("Expected spatialite_path as first argument")

    prime_session = prime_windows_spatialite(sys.argv[1], strict=True)

    src_root = Path(__file__).resolve().parents[1] / "src"
    if str(src_root) not in sys.path:
        sys.path.insert(0, str(src_root))

    from reports.rpt_igo_project import main as igo_main

    sys.argv = ["reports.rpt_igo_project.main", *sys.argv[1:]]
    try:
        logging.getLogger("LOGGER").propagate = False
        igo_main.main()
        return 0
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else 1
    finally:
        prime_session.close()


if __name__ == "__main__":
    raise SystemExit(main())
