"""Tests for IGO project dataprep summary card payloads.

Created 2026-12-21.
Created by copilot.
"""

import geopandas as gpd
import pandas as pd
import pint
import pytest

from reports.rpt_igo_project import dataprep
from reports.rpt_igo_project.dataprep import IGOReportArtifacts, build_summary_metric_cards, compute_summary_statistics
from util.figures import MetricBundle

ureg = pint.get_application_registry()


def test_build_summary_metric_cards_returns_text_first_metric_cards() -> None:
    """Build summary cards without icon/label duplication payload fields.

    Created 2026-12-21.
    Created by copilot.
    """
    card_summary = {
        "aoi_area": pint.Quantity(345.6, "kilometer ** 2"),
        "riverscape_area": pint.Quantity(123.4, "kilometer ** 2"),
        "area_ratio_pct": pint.Quantity(35.706, "percent"),
        "riverscape_length": pint.Quantity(999.123, "kilometer"),
        "avg_area_per_length": pint.Quantity(123.0, "hectare / kilometer"),
        "avg_integrated_width": pint.Quantity(47.89, "meter"),
        "segments_count": 4567,
        "source_project_count": 89,
        "perennial_count": 3210,
        "non_perennial_count": 1357,
    }

    cards = build_summary_metric_cards(card_summary)

    assert list(cards.keys()) == [
        "aoi_area",
        "riverscape_area",
        "area_ratio_pct",
        "riverscape_length",
        "avg_area_per_length",
        "avg_integrated_width",
        "segments_count",
        "source_project_count",
    ]
    assert cards["area_ratio_pct"]["value"].endswith("%")
    assert cards["avg_area_per_length"]["value"] == "123.00 ha/km"
    assert cards["segments_count"]["details"] == "Perennial: 3,210; Non-perennial: 1,357"
    assert cards["source_project_count"]["details"] == "Distinct RME project records"
    assert all("summary metric" not in str(item) for card in cards.values() for item in card.values())


def test_compute_summary_statistics_forces_non_reduced_area_per_length_units_si(monkeypatch) -> None:
    """Keep SI avg area/length as ha/km (not reduced length units).

    Created 2026-12-21.
    Created by copilot.
    """
    monkeypatch.setattr(dataprep, "_get_aoi_area_for_display", lambda _aoi, _unit_system: 10 * ureg("kilometer ** 2"))
    summary = IGOReportArtifacts(
        flow_summary={},
        card_metrics=MetricBundle(
            {
                "riverscape_area": 2 * ureg("kilometer ** 2"),
                "riverscape_length": 4 * ureg("kilometer"),
                "avg_integrated_width": 8 * ureg("meter"),
                "segments_count": 1,
                "source_project_count": 1,
                "perennial_count": 1,
                "non_perennial_count": 0,
            }
        ),
        source_rows_df=pd.DataFrame(),
    )

    stats = compute_summary_statistics(summary, aoi_gdf=gpd.GeoDataFrame(), unit_system="SI")
    avg_area_per_length = stats["avg_area_per_length"]
    assert f"{avg_area_per_length.units}" == "hectare / kilometer"
    assert float(avg_area_per_length.magnitude) == 50.0


def test_compute_summary_statistics_forces_non_reduced_area_per_length_units_imperial(monkeypatch) -> None:
    """Keep imperial avg area/length as ac/mi-compatible quantity units.

    Created 2026-12-21.
    Created by copilot.
    """
    monkeypatch.setattr(dataprep, "_get_aoi_area_for_display", lambda _aoi, _unit_system: 10 * ureg("mile ** 2"))
    summary = IGOReportArtifacts(
        flow_summary={},
        card_metrics=MetricBundle(
            {
                "riverscape_area": 2 * ureg("mile ** 2"),
                "riverscape_length": 4 * ureg("mile"),
                "avg_integrated_width": 8 * ureg("foot"),
                "segments_count": 1,
                "source_project_count": 1,
                "perennial_count": 1,
                "non_perennial_count": 0,
            }
        ),
        source_rows_df=pd.DataFrame(),
    )

    stats = compute_summary_statistics(summary, aoi_gdf=gpd.GeoDataFrame(), unit_system="imperial")
    avg_area_per_length = stats["avg_area_per_length"]
    assert f"{avg_area_per_length.units}" == "acre / mile"
    assert float(avg_area_per_length.magnitude) == pytest.approx(320.0, rel=1e-5)

    cards = build_summary_metric_cards(stats)
    assert cards["avg_area_per_length"]["value"] == "320.00 ac/mi"
