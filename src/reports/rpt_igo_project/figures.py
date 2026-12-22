"""Figure builders for the IGO project summary report.

Created 2026-08-18.
Created by copilot.
"""

from __future__ import annotations

import geopandas as gpd
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from shapely.geometry import GeometryCollection, LineString, MultiLineString, MultiPolygon, Polygon

from util.basemaps import DEFAULT_BASEMAP
from util.figures import get_aoi_outline_trace, get_zoom_and_center, make_aoi_outline_map

PERENNIAL_COLOR = "#0d5ea8"
NON_PERENNIAL_COLOR = "#62a83d"
HUC10_COVERAGE_COLORSCALE = [
    [0.0, "#f7fbff"],
    [0.5, "#6baed6"],
    [1.0, "#08306b"],
]

# Half-width of a bottom axis label, in percent of the 0-100 axis, reserved at each
# edge of the flow-breakdown chart. The widest label ("Non-perennial", ~77 px) spans
# about 10 percent of the report's ~790 px column; 6 percent keeps a centred box clear
# of the edge. A label whose slice is narrower than 2 * this margin is not wide enough
# to hold a centred box, so it anchors to the nearest boundary instead. A centred box
# at the boundary is clipped by the plotly SVG viewport because margin.l == 0, so the
# anchor must move, not the axis range.
_LABEL_EDGE_MARGIN_PCT = 6.0


def _append_line_geometry_coords(geom: object, lons: list[float | None], lats: list[float | None]) -> None:
    """Append line-geometry coordinates to Plotly lon/lat arrays.

    Created 2026-12-16.
    Created by copilot.
    """
    if isinstance(geom, LineString):
        x, y = geom.xy
        lons.extend(list(x) + [None])
        lats.extend(list(y) + [None])
        return
    if isinstance(geom, MultiLineString):
        for line in geom.geoms:
            _append_line_geometry_coords(line, lons, lats)
        return
    if isinstance(geom, GeometryCollection):
        for part in geom.geoms:
            _append_line_geometry_coords(part, lons, lats)


def _huc10_hatch_trace(huc10_gdf: gpd.GeoDataFrame, *, hatch_density: int = 18) -> go.Scattermap | None:
    """Build a cross-hatch trace for HUC10 polygons with zero source projects.

    Created 2026-12-16.
    Created by copilot.
    """
    if "source_rme_project_count" not in huc10_gdf.columns:
        return None

    zero_source = huc10_gdf[pd.to_numeric(huc10_gdf["source_rme_project_count"], errors="coerce").fillna(0) == 0]
    if zero_source.empty:
        return None

    lons: list[float | None] = []
    lats: list[float | None] = []

    for geom in zero_source.geometry:
        polygons: list[Polygon] = []
        if isinstance(geom, Polygon):
            polygons = [geom]
        elif isinstance(geom, MultiPolygon):
            polygons = list(geom.geoms)
        for polygon in polygons:
            minx, miny, maxx, maxy = polygon.bounds
            width = maxx - minx
            height = maxy - miny
            span = max(width, height)
            if span <= 0:
                continue
            spacing = max(span / hatch_density, 1e-6)

            diagonal_extent = height if height > 0 else width

            x_start = minx - diagonal_extent
            while x_start <= maxx + diagonal_extent:
                line_down = LineString([(x_start, miny), (x_start + diagonal_extent, maxy)])
                clipped_down = line_down.intersection(polygon)
                _append_line_geometry_coords(clipped_down, lons, lats)

                line_up = LineString([(x_start, maxy), (x_start + diagonal_extent, miny)])
                clipped_up = line_up.intersection(polygon)
                _append_line_geometry_coords(clipped_up, lons, lats)

                x_start += spacing

    if not lons:
        return None

    return go.Scattermap(
        lon=lons,
        lat=lats,
        mode="lines",
        line={"color": "#2f2f2f", "width": 1},
        opacity=0.6,
        name="No source projects",
        showlegend=True,
        hoverinfo="skip",
    )


def _metric_value_format(value: float, unit: str) -> str:
    """Format chart values consistently by metric unit.

    Created 2026-08-18.
    Created by copilot.
    """
    if unit == "count":
        return f"{value:,.0f}"
    return f"{value:,.2f}"


def flow_breakdown_chart(metric_name: str, metric_data: dict[str, float | str] | None) -> go.Figure:
    """Create a single stacked horizontal permanence breakdown bar chart.

    A ``None`` metric_data is treated as an empty mapping so the chart still
    renders (both slices zero-length, both labels anchored to a boundary).

    Created 2026-08-18.
    Created by copilot.
    """
    if metric_data is None:
        metric_data = {}
    perennial = float(metric_data.get("perennial", 0.0))
    non_perennial = float(metric_data.get("non_perennial", 0.0))
    total = float(metric_data.get("total", 0.0))
    unit = str(metric_data.get("unit", ""))

    if total > 0:
        per_pct = (perennial / total) * 100.0
        non_pct = (non_perennial / total) * 100.0
    else:
        per_pct = float(metric_data.get("perennial_pct", 0.0))
        non_pct = float(metric_data.get("non_perennial_pct", 0.0))

    pct_sum = per_pct + non_pct
    if pct_sum > 0:
        scale = 100.0 / pct_sum
        per_pct *= scale
        non_pct *= scale

    fig = go.Figure()
    per_value_label = _metric_value_format(perennial, unit)
    non_value_label = _metric_value_format(non_perennial, unit)
    unit_suffix = f" {unit}" if unit and unit != "count" else ""

    fig.add_trace(
        go.Bar(
            y=["Riverscape"],
            x=[per_pct],
            orientation="h",
            name="Perennial",
            marker_color=PERENNIAL_COLOR,
            hoverinfo="skip",
        )
    )
    fig.add_trace(
        go.Bar(
            y=["Riverscape"],
            x=[non_pct],
            orientation="h",
            name="Non-perennial",
            marker_color=NON_PERENNIAL_COLOR,
            hoverinfo="skip",
        )
    )

    # Centre each label on its slice, but anchor it to the nearest boundary when the
    # slice is too thin to hold a centred box. Without this, a zero-length slice (for
    # example no perennial reach in the AOI) places the label on x=0 with a centred
    # anchor, so half the box sits outside the plot and is cut off.
    per_x = per_pct / 2
    per_xanchor = "center"
    if per_pct < 2 * _LABEL_EDGE_MARGIN_PCT:
        per_x, per_xanchor = 0.0, "left"

    non_x = per_pct + (non_pct / 2)
    non_xanchor = "center"
    if non_pct < 2 * _LABEL_EDGE_MARGIN_PCT:
        non_x, non_xanchor = 100.0, "right"

    fig.add_annotation(
        x=per_x,
        y=0.92,
        xref="x",
        yref="paper",
        text=f"Perennial<br>{per_value_label}{unit_suffix}<br>{per_pct:.0f}%",
        showarrow=False,
        xanchor=per_xanchor,
        yanchor="bottom",
        align="center",
        font={"size": 12},
    )
    fig.add_annotation(
        x=non_x,
        y=0.92,
        xref="x",
        yref="paper",
        text=f"Non-perennial<br>{non_value_label}{unit_suffix}<br>{non_pct:.0f}%",
        showarrow=False,
        xanchor=non_xanchor,
        yanchor="bottom",
        align="center",
        font={"size": 12},
    )

    fig.update_layout(
        title=f"{metric_name}",
        barmode="stack",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        xaxis_title="",
        yaxis_title="",
        showlegend=False,
        margin={"r": 10, "t": 85, "l": 0, "b": 0},
        height=280,
    )

    fig.update_xaxes(
        range=[0, 100],
        showticklabels=False,
        ticks="",
        showgrid=False,
        zeroline=False,
        title=None,
    )
    fig.update_yaxes(
        showticklabels=False,
        ticks="",
        showgrid=False,
        zeroline=False,
        title=None,
    )

    return fig


def huc10_coverage_map(aoi_gdf: gpd.GeoDataFrame, huc10_gdf: gpd.GeoDataFrame) -> go.Figure:
    """Create an AOI map with HUC10 polygons colored by AOI overlap percentage.

    Created 2026-12-16.
    Created by copilot.
    """
    if huc10_gdf.empty:
        return make_aoi_outline_map(aoi_gdf)
    if "pct_huc10_covered_by_aoi" not in huc10_gdf.columns:
        return make_aoi_outline_map(aoi_gdf)

    plot_gdf = huc10_gdf.copy()
    if plot_gdf.crs and plot_gdf.crs.to_string() != "EPSG:4326":
        plot_gdf = plot_gdf.to_crs("EPSG:4326")

    plot_gdf = plot_gdf.reset_index(drop=True)
    plot_gdf["id"] = plot_gdf.index
    plot_gdf["pct_huc10_covered_by_aoi"] = pd.to_numeric(plot_gdf["pct_huc10_covered_by_aoi"], errors="coerce").clip(lower=0.0, upper=100.0).fillna(0.0)

    hover_fields = {
        "pct_huc10_covered_by_aoi": ":.1f",
    }
    if "huc_name" in plot_gdf.columns:
        hover_fields["huc_name"] = True
    if "source_rme_project_count" in plot_gdf.columns:
        hover_fields["source_rme_project_count"] = True
    hover_fields["id"] = False

    zoom, center = get_zoom_and_center(aoi_gdf, "geometry")
    geojson = plot_gdf.set_geometry("geometry").__geo_interface__
    fig = px.choropleth_map(
        plot_gdf,
        geojson=geojson,
        locations="id",
        color="pct_huc10_covered_by_aoi",
        featureidkey="properties.id",
        range_color=(0, 100),
        color_continuous_scale=HUC10_COVERAGE_COLORSCALE,
        opacity=0.4,
        center=center,
        zoom=zoom,
        hover_name="huc10" if "huc10" in plot_gdf.columns else None,
        hover_data=hover_fields,
        labels={
            "huc10": "HUC10",
            "huc_name": "HUC name",
            "source_rme_project_count": "Source projects",
            "pct_huc10_covered_by_aoi": "HUC10 covered by AOI (%)",
        },
    )
    hatch_trace = _huc10_hatch_trace(plot_gdf)
    if hatch_trace is not None:
        fig.add_trace(hatch_trace)
    fig.add_trace(get_aoi_outline_trace(aoi_gdf))
    fig.update_maps(style=DEFAULT_BASEMAP)
    fig.update_layout(
        margin={"r": 0, "t": 0, "l": 0, "b": 0},
        height=500,
        coloraxis_colorbar={
            "title": "AOI overlap (%)",
            "yanchor": "bottom",
            "y": 0.02,
            "len": 0.6,
        },
    )
    return fig


def build_igo_figures(
    aoi_gdf: gpd.GeoDataFrame,
    huc10_gdf: gpd.GeoDataFrame,
    flow_metrics: dict[str, dict[str, float | str]],
) -> dict[str, go.Figure]:
    """Build all report figures for the IGO summary report.

    Created 2026-08-18.
    Created by copilot.
    """
    return {
        "map": huc10_coverage_map(aoi_gdf, huc10_gdf),
        "flow_length": flow_breakdown_chart("Riverscape Length", flow_metrics["length"]),
        "flow_area": flow_breakdown_chart("Riverscape Area", flow_metrics["area"]),
        "flow_segments": flow_breakdown_chart("Riverscape Segments", flow_metrics["segments"]),
    }
