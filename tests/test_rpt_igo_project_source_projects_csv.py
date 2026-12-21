"""Tests for IGO source_projects.csv contribution metrics.

Created 2026-12-21.
Created by copilot.
"""

from reports.rpt_igo_project.rawrme_to_igos_project import _build_source_project_rows


def test_build_source_project_rows_adds_dgo_count_and_percent() -> None:
    """Rows include per-project DGO count and percentage of total AOI DGOs."""
    lookup = {
        "proj-a": {"project_name": "A", "created_on": "2026-01-01", "dgo_count": 8},
        "proj-b": {"project_name": "B", "created_on": "2026-01-02", "dgo_count": 2},
    }

    rows = _build_source_project_rows(lookup)

    assert len(rows) == 2
    a = next(row for row in rows if row["project_id"] == "proj-a")
    b = next(row for row in rows if row["project_id"] == "proj-b")
    assert a["dgo_count"] == 8
    assert b["dgo_count"] == 2
    assert a["dgo_percent"] == 80.0
    assert b["dgo_percent"] == 20.0
