"""Windows Spatialite bootstrap helpers for local development scripts.

Created: 2026-12-10
Created by copilot.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import apsw


@dataclass
class SpatialitePrimeSession:
    """Holds process-lifetime resources needed for Spatialite DLL resolution."""

    dll_dir_handle: object | None = None
    prime_conn: apsw.Connection | None = None
    warnings: list[str] = field(default_factory=list)

    def close(self) -> None:
        """Release open resources associated with this priming session."""
        if self.prime_conn is not None:
            self.prime_conn.close()
            self.prime_conn = None
        if self.dll_dir_handle is not None:
            self.dll_dir_handle.close()
            self.dll_dir_handle = None


def prime_windows_spatialite(spatialite_path: str, *, strict: bool) -> SpatialitePrimeSession:
    """Prime mod_spatialite load with APSW before importing report modules."""
    session = SpatialitePrimeSession()
    if os.name != "nt":
        return session

    spatialite_dll = Path(spatialite_path.strip('"').strip("'").strip())
    if not spatialite_dll.exists():
        raise FileNotFoundError(f"SPATIALITE_PATH does not exist: {spatialite_dll}")

    osgeo_bin = spatialite_dll.parent
    os.environ["PATH"] = str(osgeo_bin) + os.pathsep + os.environ.get("PATH", "")
    if hasattr(os, "add_dll_directory"):
        session.dll_dir_handle = os.add_dll_directory(str(osgeo_bin))

    try:
        session.prime_conn = apsw.Connection(":memory:")
        session.prime_conn.enable_load_extension(True)
        session.prime_conn.load_extension(str(spatialite_dll))
    except apsw.ExtensionLoadingError as exc:
        message = f"Spatialite priming failed: {exc}"
        if strict:
            session.close()
            raise RuntimeError(message) from exc
        session.warnings.append(message)

    return session


def verify_spatialite_env(spatialite_path: str) -> str:
    """Verify that Spatialite can be loaded and queried in this process."""
    session = prime_windows_spatialite(spatialite_path, strict=True)
    try:
        if session.prime_conn is None:
            return "non-windows (priming not required)"
        row = next(session.prime_conn.cursor().execute("SELECT spatialite_version()"))
        version = str(row[0])
        return version
    finally:
        session.close()
