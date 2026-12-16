"""Tests for IGO project figure builders.

Created 2026-12-16.
Created by copilot.
"""

import geopandas as gpd
from shapely.geometry import Polygon

from reports.rpt_igo_project.figures import huc10_coverage_map


def _sample_aoi() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        {"geometry": [Polygon([(-111.0, 40.0), (-110.6, 40.0), (-110.6, 40.4), (-111.0, 40.4), (-111.0, 40.0)])]},
        crs="EPSG:4326",
    )


def test_huc10_coverage_map_builds_choropleth_with_aoi_overlay() -> None:
    """Create choropleth map with hatch overlay and AOI outline."""
    huc10_gdf = gpd.GeoDataFrame(
        {
            "huc10": ["1111111111", "2222222222"],
            "pct_huc10_covered_by_aoi": [120.0, -5.0],
            "source_rme_project_count": [0, 3],
        },
        geometry=[
            Polygon([(-110.98, 40.02), (-110.82, 40.02), (-110.82, 40.18), (-110.98, 40.18), (-110.98, 40.02)]),
            Polygon([(-110.78, 40.22), (-110.64, 40.22), (-110.64, 40.36), (-110.78, 40.36), (-110.78, 40.22)]),
        ],
        crs="EPSG:4326",
    )

    fig = huc10_coverage_map(_sample_aoi(), huc10_gdf)
    trace_types = [trace.type for trace in fig.data]

    assert "choroplethmap" in trace_types
    assert "scattermap" in trace_types
    scattermap_count = sum(1 for trace in fig.data if trace.type == "scattermap")
    assert scattermap_count == 2
    assert fig.layout.coloraxis.cmin == 0
    assert fig.layout.coloraxis.cmax == 100

    choropleth_trace = next(trace for trace in fig.data if trace.type == "choroplethmap")
    assert min(choropleth_trace.z) == 0
    assert max(choropleth_trace.z) == 100
    assert "id=" not in choropleth_trace.hovertemplate


def test_huc10_coverage_map_falls_back_to_outline_without_coverage_column() -> None:
    """Fallback to AOI-only outline map when required HUC10 metric is absent."""
    huc10_gdf = gpd.GeoDataFrame(
        {"huc10": ["1111111111"]},
        geometry=[Polygon([(-110.98, 40.02), (-110.82, 40.02), (-110.82, 40.18), (-110.98, 40.18), (-110.98, 40.02)])],
        crs="EPSG:4326",
    )

    fig = huc10_coverage_map(_sample_aoi(), huc10_gdf)
    trace_types = [trace.type for trace in fig.data]
    assert trace_types == ["scattermap"]
