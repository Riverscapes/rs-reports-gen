"""Tests for IGO source-project contribution metrics in the source projects table.

Created 2026-12-21.
Created by copilot.
"""

import pandas as pd

from reports.rpt_igo_project.dataprep import IGOReportArtifacts, build_source_project_table
from util.figures import MetricBundle


def _empty_summary() -> IGOReportArtifacts:
    return IGOReportArtifacts(flow_summary={}, card_metrics=MetricBundle({}, layer_id="raw_rme"), source_rows_df=pd.DataFrame())


def test_build_source_project_table_includes_dgo_count_and_percent() -> None:
    """Source-project table includes count and percentage contribution columns."""
    summary = _empty_summary()
    summary.source_rows_df = pd.DataFrame(
        [
            {
                "source_rme_project": "proj-a",
                "huc10_codes": ["1234567890"],
                "project_version": "1.0",
                "project_date": "2026-01-01",
                "dgo_count": 8,
            },
            {
                "source_rme_project": "proj-b",
                "huc10_codes": ["1234567891"],
                "project_version": "",
                "project_date": "2026-01-02",
                "dgo_count": 2,
            },
        ]
    )
    source_project_list_df = pd.DataFrame(
        [
            {"project_id": "proj-a", "project_name": "Project A", "created_on": "2026-01-01", "project_url": "https://data.riverscapes.net/rv/proj-a"},
            {"project_id": "proj-b", "project_name": "Project B", "created_on": "2026-01-02", "project_url": "https://data.riverscapes.net/rv/proj-b"},
        ]
    )

    out_df = build_source_project_table(summary, source_project_list_df)

    assert "dgo_count" in out_df.columns
    assert "dgo_percent" in out_df.columns
    a_row = out_df[out_df["source_rme_project"] == "proj-a"].iloc[0]
    b_row = out_df[out_df["source_rme_project"] == "proj-b"].iloc[0]
    assert int(a_row["dgo_count"]) == 8
    assert int(b_row["dgo_count"]) == 2
    assert float(a_row["dgo_percent"]) == 80.0
    assert float(b_row["dgo_percent"]) == 20.0
