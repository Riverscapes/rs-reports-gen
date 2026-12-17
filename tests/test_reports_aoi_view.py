"""Tests for the report AOI input view helpers.

Created 2026-12-17. Created by copilot.
"""

import pytest
import geopandas as gpd
from shapely.geometry import Polygon

from util.athena.athena import (
    REPORTS_AOI_VIEW,
    build_reports_aoi_cte,
    prepare_aoi_query_from_view,
    resolve_reports_aoi_keys,
    resolve_reports_stage,
)

QUERY_TEMPLATE = "SELECT * FROM input_geom, my_table WHERE {prefilter_condition} AND {intersects_condition}"


# ---------- REPORTS_STAGE validation ----------


def test_resolve_reports_stage_accepts_known_values():
    """Both known stages resolve, case- and whitespace-insensitively."""
    assert resolve_reports_stage("staging") == "STAGING"
    assert resolve_reports_stage(" PRODUCTION ") == "PRODUCTION"


def test_resolve_reports_stage_reads_environment(monkeypatch):
    """The environment supplies the stage when no explicit value is given."""
    monkeypatch.setenv("REPORTS_STAGE", "STAGING")
    assert resolve_reports_stage() == "STAGING"


def test_resolve_reports_stage_fails_fast_when_missing(monkeypatch):
    """A missing stage is an error, not a silent default."""
    monkeypatch.delenv("REPORTS_STAGE", raising=False)
    with pytest.raises(ValueError, match="REPORTS_STAGE must be one of"):
        resolve_reports_stage()


def test_resolve_reports_stage_fails_fast_when_unknown(monkeypatch):
    """An unrecognized stage is an error."""
    monkeypatch.setenv("REPORTS_STAGE", "DEVELOPMENT")
    with pytest.raises(ValueError, match="REPORTS_STAGE must be one of"):
        resolve_reports_stage()


# ---------- AOI key resolution ----------


def test_resolve_reports_aoi_keys_returns_stage_user_report(monkeypatch):
    """All three keys come from the environment."""
    monkeypatch.setenv("REPORTS_STAGE", "STAGING")
    monkeypatch.setenv("USER_ID", "user-1")
    monkeypatch.setenv("REPORT_ID", "report-1")
    assert resolve_reports_aoi_keys() == ("STAGING", "user-1", "report-1")


def test_resolve_reports_aoi_keys_fails_fast_without_ids(monkeypatch):
    """Missing ids are an error, not a silent fallback."""
    monkeypatch.setenv("REPORTS_STAGE", "STAGING")
    monkeypatch.delenv("USER_ID", raising=False)
    monkeypatch.delenv("REPORT_ID", raising=False)
    with pytest.raises(ValueError, match="USER_ID and REPORT_ID must be set"):
        resolve_reports_aoi_keys()


# ---------- CTE and query building ----------


def test_build_reports_aoi_cte_filters_by_keys():
    """The CTE reads the view and filters on all three keys."""
    cte = build_reports_aoi_cte("STAGING", "user-1", "report-1")

    assert cte.startswith("WITH input_geom AS (")
    assert f"FROM {REPORTS_AOI_VIEW}" in cte
    assert "reports_stage = 'STAGING'" in cte
    assert "user_id = 'user-1'" in cte
    assert "report_id = 'report-1'" in cte
    assert "LIMIT 1" in cte
    assert "ST_GeomFromBinary(geom_wkb)" in cte


def test_prepare_aoi_query_from_view_fills_placeholders():
    """Both placeholders are replaced and no AOI hex is embedded."""
    result = prepare_aoi_query_from_view(
        QUERY_TEMPLATE,
        "ST_GeomFromBinary(dgo_geom)",
        "dgo_geom_bbox",
        reports_stage="PRODUCTION",
        user_id="user-1",
        report_id="report-1",
    )

    assert "{prefilter_condition}" not in result
    assert "{intersects_condition}" not in result
    assert "ST_GeomFromBinary(from_hex(" not in result
    assert "ST_Intersects(ST_GeomFromBinary(dgo_geom), input_geom.geom)" in result


def test_prepare_aoi_query_from_view_prefilter_uses_view_bbox():
    """The prefilter compares data-row bbox against the AOI bbox from the view."""
    result = prepare_aoi_query_from_view(
        QUERY_TEMPLATE,
        "geom",
        "dgo_geom_bbox",
        reports_stage="STAGING",
        user_id="user-1",
        report_id="report-1",
    )

    assert "dgo_geom_bbox.xmax >= input_geom.bbox_xmin" in result
    assert "dgo_geom_bbox.xmin <= input_geom.bbox_xmax" in result
    assert "dgo_geom_bbox.ymax >= input_geom.bbox_ymin" in result
    assert "dgo_geom_bbox.ymin <= input_geom.bbox_ymax" in result


def test_prepare_aoi_query_from_view_prefilter_uses_local_literal_bounds_when_provided():
    """Local AOI bounds should become literal constants when aoi_gdf is supplied."""
    gdf = gpd.GeoDataFrame(geometry=[Polygon([(-109, 31), (-109, 33), (-105, 33), (-105, 31), (-109, 31)])], crs="EPSG:4326")
    result = prepare_aoi_query_from_view(
        QUERY_TEMPLATE,
        "geom",
        "dgo_geom_bbox",
        reports_stage="STAGING",
        user_id="user-1",
        report_id="report-1",
        aoi_gdf=gdf,
    )

    assert "dgo_geom_bbox.xmax >= -109" in result
    assert "dgo_geom_bbox.xmin <= -105" in result
    assert "dgo_geom_bbox.ymax >= 31" in result
    assert "dgo_geom_bbox.ymin <= 33" in result


def test_prepare_aoi_query_from_view_uses_flat_bbox_columns():
    """Flat bbox columns are supported for Iceberg-style schemas."""
    result = prepare_aoi_query_from_view(
        QUERY_TEMPLATE,
        "geom",
        None,
        reports_stage="STAGING",
        user_id="user-1",
        report_id="report-1",
        geom_bbox_columns=("bbox_xmin", "bbox_ymin", "bbox_xmax", "bbox_ymax"),
    )

    assert "bbox_xmax >= input_geom.bbox_xmin" in result
    assert "bbox_ymin <= input_geom.bbox_ymax" in result


def test_prepare_aoi_query_from_view_rejects_bad_bbox_columns():
    """A flat bbox tuple must have exactly four entries."""
    with pytest.raises(ValueError, match="geom_bbox_columns must contain exactly four items"):
        prepare_aoi_query_from_view(
            QUERY_TEMPLATE,
            "geom",
            None,
            reports_stage="STAGING",
            user_id="user-1",
            report_id="report-1",
            geom_bbox_columns=("xmin", "ymin", "xmax"),
        )


# ---------- IGO AOI source selection ----------


def test_igo_aoi_source_defaults_to_view(monkeypatch):
    """Without the override the report reads the AOI from the view."""
    from rsxml import Logger

    from reports.rpt_igo_project.main import _resolve_aoi_keys

    monkeypatch.delenv("IGO_AOI_SOURCE", raising=False)
    monkeypatch.setenv("REPORTS_STAGE", "STAGING")
    monkeypatch.setenv("USER_ID", "user-1")
    monkeypatch.setenv("REPORT_ID", "report-1")

    assert _resolve_aoi_keys(Logger("test")) == ("STAGING", "user-1", "report-1")


def test_igo_aoi_source_local_override_skips_view(monkeypatch):
    """The explicit override returns None so the local geometry is embedded instead."""
    from rsxml import Logger

    from reports.rpt_igo_project.main import _resolve_aoi_keys

    monkeypatch.setenv("IGO_AOI_SOURCE", "local_simplified")
    monkeypatch.delenv("REPORTS_STAGE", raising=False)

    assert _resolve_aoi_keys(Logger("test")) is None


def test_igo_aoi_source_fails_fast_without_keys(monkeypatch):
    """Without the override and without the runner's ids, the report fails fast."""
    from rsxml import Logger

    from reports.rpt_igo_project.main import _resolve_aoi_keys

    monkeypatch.delenv("IGO_AOI_SOURCE", raising=False)
    monkeypatch.setenv("REPORTS_STAGE", "STAGING")
    monkeypatch.delenv("USER_ID", raising=False)
    monkeypatch.delenv("REPORT_ID", raising=False)

    with pytest.raises(ValueError, match="USER_ID and REPORT_ID must be set"):
        _resolve_aoi_keys(Logger("test"))
