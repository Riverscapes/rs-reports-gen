"""Tests for IGO project figure builders.

Created 2026-12-16.
Created by copilot.
"""

import geopandas as gpd
import plotly.graph_objects as go
import pytest
from shapely.geometry import Polygon

from reports.rpt_igo_project.figures import flow_breakdown_chart, huc10_coverage_map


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


def test_flow_breakdown_chart_keeps_edge_labels_inside_axis() -> None:
    """Anchor an edge label to its boundary so it cannot be clipped by the plot.

    Regression for GH issue #205: a zero-length slice (no perennial reach) left a
    centred label at x=0, so half the box fell outside the plot and was cut off.
    """
    cases = [
        # (metric_data, expected (x, xanchor) for perennial then non-perennial)
        ({"perennial": 0.0, "non_perennial": 12.5, "total": 12.5, "unit": "km"}, [(0.0, "left"), (50.0, "center")]),
        ({"perennial": 12.5, "non_perennial": 0.0, "total": 12.5, "unit": "km"}, [(50.0, "center"), (100.0, "right")]),
        ({"perennial": 0.0, "non_perennial": 0.0, "total": 0.0, "unit": "km"}, [(0.0, "left"), (100.0, "right")]),
        # 1% perennial: a fix keyed only on == 0 would still clip the box.
        ({"perennial": 0.125, "non_perennial": 12.375, "total": 12.5, "unit": "km"}, [(0.0, "left"), (50.5, "center")]),
    ]

    for metric_data, expected in cases:
        fig = flow_breakdown_chart("Riverscape Length", metric_data)
        x_low, x_high = fig.layout.xaxis.range
        assert (x_low, x_high) == (0, 100)

        annotations = fig.layout.annotations
        assert len(annotations) == 2
        for annotation, (expected_x, expected_xanchor) in zip(annotations, expected, strict=True):
            assert annotation.xref == "x"
            assert annotation.xanchor == expected_xanchor
            assert annotation.x == pytest.approx(expected_x)
            assert x_low <= annotation.x <= x_high


def test_flow_breakdown_chart_centers_labels_on_mixed_slices() -> None:
    """Keep both labels centred on their slice when each slice is wide enough."""
    fig = flow_breakdown_chart("Riverscape Length", {"perennial": 6.25, "non_perennial": 6.25, "total": 12.5, "unit": "km"})

    annotations = fig.layout.annotations
    assert (annotations[0].x, annotations[0].xanchor) == (25.0, "center")
    assert (annotations[1].x, annotations[1].xanchor) == (75.0, "center")


# Half-width of a bottom axis label, in percent of the 0-100 axis. The fix reserves
# this much room at each edge (the widest label, "Non-perennial", spans about 10
# percent of the report's column). A label box of this width must fit inside [0, 100]
# or the plotly SVG viewport clips it, which is the defect in GH issue #205.
_LABEL_HALF_WIDTH_PCT = 6.0


def _label_box_bounds(annotation: go.layout.Annotation) -> tuple[float, float]:
    """Return the (low, high) x-extent of an annotation's text box, in axis units."""
    half = _LABEL_HALF_WIDTH_PCT
    if annotation.xanchor == "left":
        return annotation.x, annotation.x + 2 * half
    if annotation.xanchor == "right":
        return annotation.x - 2 * half, annotation.x
    return annotation.x - half, annotation.x + half


def _assert_labels_fit_declared_axis_range(fig: go.Figure, expected: list[tuple[float, str]]) -> None:
    """Assert both labels land on the expected x/anchor and stay inside [0, 100]."""
    x_low, x_high = fig.layout.xaxis.range
    assert (x_low, x_high) == (0, 100)
    annotations = fig.layout.annotations
    assert len(annotations) == 2
    for annotation, (expected_x, expected_xanchor) in zip(annotations, expected, strict=True):
        assert annotation.xref == "x"
        assert annotation.xanchor == expected_xanchor
        assert annotation.x == pytest.approx(expected_x)
        box_low, box_high = _label_box_bounds(annotation)
        assert box_low >= x_low
        assert box_high <= x_high


def test_flow_breakdown_chart_perennial_zero_keeps_label_inside_axis() -> None:
    """Reported case: no perennial, so the first label anchors to the x=0 boundary."""
    fig = flow_breakdown_chart("Riverscape Length", {"perennial": 0.0, "non_perennial": 12.5, "total": 12.5, "unit": "km"})
    _assert_labels_fit_declared_axis_range(fig, [(0.0, "left"), (50.0, "center")])


def test_flow_breakdown_chart_non_perennial_zero_keeps_label_inside_axis() -> None:
    """Mirror case: no non-perennial, so the second label anchors to x=100."""
    fig = flow_breakdown_chart("Riverscape Length", {"perennial": 12.5, "non_perennial": 0.0, "total": 12.5, "unit": "km"})
    _assert_labels_fit_declared_axis_range(fig, [(50.0, "center"), (100.0, "right")])


def test_flow_breakdown_chart_all_zero_metric_data_keeps_labels_inside_axis() -> None:
    """All-zero input: total == 0, so both labels anchor to opposite boundaries."""
    fig = flow_breakdown_chart("Riverscape Length", {"perennial": 0.0, "non_perennial": 0.0, "total": 0.0, "unit": "km"})
    _assert_labels_fit_declared_axis_range(fig, [(0.0, "left"), (100.0, "right")])


def test_flow_breakdown_chart_empty_and_missing_metric_data_keeps_labels_inside_axis() -> None:
    """Null-and-empty metric_data: an empty dict or one with no metric keys."""
    for metric_data in ({}, {"unit": "km"}, {"perennial": 0, "non_perennial": 0}):
        fig = flow_breakdown_chart("Riverscape Length", metric_data)
        _assert_labels_fit_declared_axis_range(fig, [(0.0, "left"), (100.0, "right")])


def test_flow_breakdown_chart_none_metric_data_does_not_raise() -> None:
    """A None metric_data is null input and must still yield a usable figure."""
    fig = flow_breakdown_chart("Riverscape Length", None)
    _assert_labels_fit_declared_axis_range(fig, [(0.0, "left"), (100.0, "right")])


def test_flow_breakdown_chart_unit_suffix_follows_count_and_real_units() -> None:
    """`count` renders as a bare number; a real unit is appended to the value label."""
    count_fig = flow_breakdown_chart("Riverscape Segments", {"perennial": 0, "non_perennial": 12, "total": 12, "unit": "count"})
    _assert_labels_fit_declared_axis_range(count_fig, [(0.0, "left"), (50.0, "center")])
    assert [annotation.text for annotation in count_fig.layout.annotations] == ["Perennial<br>0<br>0%", "Non-perennial<br>12<br>100%"]

    unit_fig = flow_breakdown_chart("Riverscape Length", {"perennial": 0.0, "non_perennial": 12.5, "total": 12.5, "unit": "km"})
    _assert_labels_fit_declared_axis_range(unit_fig, [(0.0, "left"), (50.0, "center")])
    assert [annotation.text for annotation in unit_fig.layout.annotations] == ["Perennial<br>0.00 km<br>0%", "Non-perennial<br>12.50 km<br>100%"]


def test_flow_breakdown_chart_coerces_string_metric_values() -> None:
    """String metric values are coerced to floats before the geometry is computed."""
    fig = flow_breakdown_chart("Riverscape Area", {"perennial": "0", "non_perennial": "12.5", "total": "12.5", "unit": "km^2"})
    _assert_labels_fit_declared_axis_range(fig, [(0.0, "left"), (50.0, "center")])
    assert [annotation.text for annotation in fig.layout.annotations] == ["Perennial<br>0.00 km^2<br>0%", "Non-perennial<br>12.50 km^2<br>100%"]


def test_flow_breakdown_chart_percentage_fallback_keeps_labels_inside_axis() -> None:
    """total == 0 with explicit percentages: the fallback branch normalises to 100."""
    metric_data = {"perennial": 0, "non_perennial": 0, "total": 0, "perennial_pct": 1.0, "non_perennial_pct": 49.0, "unit": "km"}
    fig = flow_breakdown_chart("Riverscape Length", metric_data)
    _assert_labels_fit_declared_axis_range(fig, [(0.0, "left"), (51.0, "center")])
