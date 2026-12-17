"""Helpers for interacting with AWS Athena and S3."""

from .athena import (
    REPORTS_AOI_VIEW,
    DataFrameQueryResult,
    QueryStatus,
    aoi_query_to_dataframe,
    aoi_query_to_dataframe_result,
    aoi_query_to_local_parquet,
    aoi_query_to_local_parquet_from_view,
    athena_select_to_dataframe,
    # legacy
    athena_select_to_dict,
    athena_unload_to_dataframe,
    athena_unload_to_dict,
    build_reports_aoi_cte,
    get_field_metadata,
    get_field_metadata_lakehouse_ref,
    prepare_aoi_query_from_view,
    query_to_dataframe,
    query_to_dataframe_result,
    query_to_local_parquet,
    remap_layer_ids,
    resolve_reports_aoi_keys,
    resolve_reports_stage,
    run_aoi_athena_query,
)

__all__ = [
    # preferred
    "query_to_dataframe",
    "query_to_dataframe_result",
    "QueryStatus",
    "DataFrameQueryResult",
    "aoi_query_to_dataframe",
    "aoi_query_to_dataframe_result",
    "query_to_local_parquet",
    "aoi_query_to_local_parquet",
    "get_field_metadata_lakehouse_ref",
    "remap_layer_ids",
    # report AOI from the input GeoJSON view
    "REPORTS_AOI_VIEW",
    "resolve_reports_stage",
    "resolve_reports_aoi_keys",
    "build_reports_aoi_cte",
    "prepare_aoi_query_from_view",
    "aoi_query_to_local_parquet_from_view",
    # legacy
    "get_field_metadata",
    "athena_select_to_dict",
    "athena_select_to_dataframe",
    "athena_unload_to_dict",
    "athena_unload_to_dataframe",
    "run_aoi_athena_query",
]
