"""Tests for IGO project metadata table definition helpers.

Created 2026-12-09. Created by copilot.
"""

import apsw
import pandas as pd

from reports.rpt_igo_project.main import get_huc10_table_defs
from reports.rpt_igo_project.rawrme_to_igos_project import _filter_metadata_to_existing_columns


def test_get_huc10_table_defs_adds_derived_overlap_fields() -> None:
    """Adds overlap-derived fields to huc10 metadata definitions."""
    layerdefs = pd.DataFrame(
        [
            {
                "name": "huc10",
                "dtype": "STRING",
                "friendly_name": "HUC10",
                "data_unit": None,
                "description": "HUC10 code",
            },
            {
                "name": "source_rme_project_count",
                "dtype": "INTEGER",
                "friendly_name": "Source project count",
                "data_unit": None,
                "description": "Count of source projects",
            },
        ]
    )

    result = get_huc10_table_defs(layerdefs)
    derived_fields = {"aoi_overlap_area_m2", "pct_huc10_covered_by_aoi", "pct_aoi_covered_by_huc10"}

    assert set(result["table_name"]) == {"huc10"}
    assert set(result["layer_id"]) == {"huc10"}
    assert derived_fields.issubset(set(result["name"]))


def test_filter_metadata_to_existing_columns_filters_nonexistent_columns() -> None:
    """Drops metadata rows when the output layer does not contain the column."""
    conn = apsw.Connection(":memory:")
    conn.cursor().execute("CREATE TABLE huc10 (huc10 TEXT, source_rme_project_count INTEGER, aoi_overlap_area_m2 REAL)")
    table_defs = pd.DataFrame(
        [
            {"table_name": "huc10", "name": "huc10"},
            {"table_name": "huc10", "name": "source_rme_project_count"},
            {"table_name": "huc10", "name": "does_not_exist"},
        ]
    )

    filtered = _filter_metadata_to_existing_columns(conn, "huc10", table_defs)

    assert set(filtered["name"]) == {"huc10", "source_rme_project_count"}
