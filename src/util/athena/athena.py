"""Utility functions to get data from AWS Athena and return it in useful formats.

A version/copy of these functions can be found in multiple Riverscapes repositories:
* data-exchange-scripts
* rs-reports-gen (this one)
* athena
* cybercastor_scripts

Consider porting any improvements to these other repositories.

---

## Query Template Contract

Spatial AOI queries use a **CTE-based pattern**.  Callers supply a SQL template string
that contains two mandatory placeholders::

    SELECT <fields>
    FROM input_geom, <your_table>
    WHERE {prefilter_condition} AND {intersects_condition}

**Rules for query templates:**

1. The FROM clause **must** include ``input_geom,`` (with a trailing comma) as a
   cross-join source before your data table.  ``input_geom`` is the CTE that
   ``prepare_aoi_query`` prepends automatically -- it resolves to a single-row
   relation containing the AOI geometry as ``input_geom.geom``.

2. ``{prefilter_condition}`` (no WHERE keyword) is expanded to a bounding-box
   overlap test against the struct field named by ``geom_bbox_field``, e.g.::

       dgo_geom_bbox.xmax >= -109.1 AND dgo_geom_bbox.xmin <= -108.3 ...

3. ``{intersects_condition}`` is expanded to::

       ST_Intersects(<geom_field_expression>, input_geom.geom)

   where ``geom_field_expression`` is a caller-supplied SQL expression that
   evaluates to a geometry (e.g. ``ST_GeomFromBinary(dgo_geom)``).

4. Because the AOI geometry hex is defined **once** in the CTE header, you may
   also reference ``input_geom.geom`` in SELECT expressions (e.g. for
   percent-intersection calculations) without duplicating the geometry string.

**Example — simple DGO query:**::

    query_str = (
        f"SELECT {fields} FROM input_geom, raw_rme_pq2 "
        "WHERE {prefilter_condition} AND {intersects_condition}"
    )
    aoi_query_to_local_parquet(
        query_str,
        geometry_field_expression='ST_GeomFromBinary(dgo_geom)',
        geom_bbox_field='dgo_geom_bbox',
        aoi_gdf=aoi_gdf,
        local_path=output_dir,
    )

**Example — HUC query with percent-intersection in SELECT:**::

    query_str = (
        f"SELECT {fields}, "
        "100 * (ST_AREA(ST_INTERSECTION(huc10.geom, input_geom.geom)) / ST_AREA(huc10.geom)) "
        "    AS percent_intersection "
        "FROM input_geom, "
        "    (SELECT huc10, geometry_bbox, ST_GeomFromBinary(geometry) AS geom FROM wbdhu10_cleaned) huc10 "
        "WHERE {prefilter_condition} AND {intersects_condition}"
    )

---

## Function Index

locals:
    get_aoi_geom_sql_expression
    prepare_aoi_query : builds the CTE header and injects spatial conditions

public:
    query_to_dataframe
    query_to_local_parquet
    aoi_query_to_dataframe
    aoi_query_to_local_parquet

legacy:
    query_to_dict (more lightweight, no awswrangler)

do we need both awswrangler and boto3 versions - perhaps not, but we can keep as legacy
they do not require pandas/pyarrow and can do csv/json parsing

## Older 'public' functions

| Function Name                  | Query Type | Output Format | Use Case                        |
|------------------------------- |------------|---------------|---------------------------------|
| athena_select_to_dict          | SELECT     | list[dict]    | Small/simple queries            |
| athena_select_to_dataframe     | SELECT     | DataFrame     | Small/simple queries            |
| athena_unload_to_dict          | UNLOAD     | list[dict]    | Large/complex/nested data       |
| athena_unload_to_dataframe     | UNLOAD     | DataFrame     | Large/complex/nested data       |

"""

import csv
import gzip
import io
import json
import os
import re
import tempfile
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import awswrangler as wr
import boto3
import geopandas as gpd
import pandas as pd
from rsxml import Logger

from util import round_down, round_up

if TYPE_CHECKING:
    from awswrangler.typing import AthenaCacheSettings

# buffer, in decimal degrees, on centroids to capture DGO.
# value of 0.47 is based on an analysis of distance between centroid and corners of bounding boxes of raw_rme 2025-09-08
BUFFER_CENTROID_TO_BB_DD = 0.47  # DEPRECATED - USE BOUNDING BOX STRUCT instead
S3_ATHENA_BUCKET = "riverscapes-athena-output"
ATHENA_WORKGROUP = "primary"
# The Athena output bucket (and the Athena workgroup/queries that reference it) lives in us-west-2.
# awswrangler and bare boto3.client() calls otherwise fall back to the shell/SSO session's region
# (often us-east-1), which makes Athena reject the S3 output location with:
#   "The S3 location provided to save your query results is invalid ... is in the same region"
# NEVER let this drift: every Athena/S3 call in this module must go through get_boto3_session().
AWS_REGION = "us-west-2"
DEFAULT_FLAT_BBOX_COLUMNS = ("bbox_xmin", "bbox_ymin", "bbox_xmax", "bbox_ymax")

# AOI geometry for a report run comes from this view, keyed by the ids the report runner already has.
REPORTS_AOI_VIEW = "rs_rpt.reports_user_input_geo_vw"
REPORTS_STAGES = ("STAGING", "PRODUCTION")
ATHENA_CACHE_SETTINGS: "AthenaCacheSettings" = {
    "max_cache_seconds": 7200,
    "max_cache_query_inspections": 150,
}

_boto3_session: boto3.Session | None = None


def get_boto3_session() -> boto3.Session:
    """Return a lazily-created boto3 Session pinned to AWS_REGION (us-west-2).

    Credentials are still resolved lazily from the default credential chain (e.g. SSO cache),
    so this works whether or not ``aws sso login`` ran before or after import. Only the region
    is forced, so the Athena output bucket is always in the same region as the Athena endpoint.
    """
    global _boto3_session
    if _boto3_session is None:
        _boto3_session = boto3.Session(region_name=AWS_REGION)
    return _boto3_session


class QueryStatus(StrEnum):
    """Status values for Athena dataframe query helpers.

    Created by copilot.
    """

    OK = "ok"
    EMPTY = "empty"
    ERROR = "error"


@dataclass
class DataFrameQueryResult:
    """Structured result for Athena query helpers that return DataFrames.

    Created by copilot.
    """

    status: QueryStatus
    data: pd.DataFrame | None = None
    message: str | None = None
    error: Exception | None = None


# ===== Local Helpers =====


def get_aoi_geom_sql_expression(gdf: gpd.GeoDataFrame, max_size_bytes=261000) -> str | None:
    """check the geometry, union and return expression for a geometry object to be used in SQL

    maximum size of athena query is 256 kb or 262144 bytes
    the default max_size assumes we need just under 5000 bytes for the rest of the query so this part needs to be under
    if it is too big returns None
    returns a SQL expression for the geometry
    According to the internet ( and my experience), WKB is **almost always ** smaller than WKT
     (extremely simple geometries sometimes are bigger but in those cases we don't care)
     see compare_wkb_wkt function
    """
    log = Logger('build aoi geom expression')
    # Get the union of all geometries in the GeoDataFrame
    aoi_geom = gdf.union_all()

    # WKB representation (as hex string)
    aoi_wkb = aoi_geom.wkb.hex()
    wkb_length = len(aoi_wkb) + 31  # this is to account for the text ST_GeomFromBinary(from_hex(''))

    log.debug(f"WKB hex length: {wkb_length} bytes")
    if wkb_length > max_size_bytes:
        log.error(f"aoi geometry results in too big a query (greater than {max_size_bytes} bytes) - simplify it and try again")
        return None

    return f"ST_GeomFromBinary(from_hex('{aoi_wkb}'))"


def prepare_aoi_query(
    querystr: str,
    geom_field_expression: str,
    geom_bbox_field: str | None,
    aoi_gdf: gpd.GeoDataFrame,
    *,
    geom_bbox_columns: tuple[str, str, str, str] | None = None,
) -> str:
    """Build a complete, ready-to-execute Athena SQL string from a spatial query template.

    Prepends a CTE that defines the AOI geometry once::

        WITH input_geom AS (SELECT ST_GeomFromBinary(from_hex('<wkb_hex>')) AS geom)

    then injects two spatial conditions into the template:

    * ``{prefilter_condition}`` → bounding-box overlap expression against
      ``geom_bbox_field`` (fast row pre-filter, no geometry parsing required).
    * ``{intersects_condition}`` → ``ST_Intersects(<geom_field_expression>, input_geom.geom)``
      (precise polygon-level spatial filter).

    The AOI geometry hex appears **exactly once** (in the CTE), so it counts against
    Athena's 262,144-byte query-size limit only once.  The size budget is computed
    precisely before requesting the geometry expression; if the geometry still exceeds
    the limit after all other query text has been accounted for, a ``ValueError`` is raised.

    **Query template requirements** (see module docstring for full examples):

    * The template's FROM clause **must** include ``input_geom,`` so the CTE row is
      available as a cross join::

          FROM input_geom, my_table

    * ``{prefilter_condition}`` and ``{intersects_condition}`` must both appear
      exactly once in the template (immediately after the WHERE keyword and after
      AND respectively).

    * ``input_geom.geom`` may be used freely in the SELECT list (e.g. for
      percent-intersection area calculations) without increasing the geometry
      size cost, because it references the CTE alias.

    Args:
        querystr: SQL template containing ``{prefilter_condition}`` and
            ``{intersects_condition}`` placeholders.  Must include ``input_geom,``
            in the FROM clause.
        geom_field_expression: SQL expression that evaluates to a geometry for
            each data row, e.g. ``'ST_GeomFromBinary(dgo_geom)'``.  Used as the
            first argument to ``ST_Intersects``.
        geom_bbox_field: Name of the Athena struct field holding the row's
            bounding box (with ``.xmin``, ``.xmax``, ``.ymin``, ``.ymax`` sub-fields),
            e.g. ``'dgo_geom_bbox'``. Can be ``None`` when ``geom_bbox_columns`` is provided.
        aoi_gdf: GeoDataFrame representing the Area of Interest.  All geometries
            are unioned and converted to WKB hex.
        geom_bbox_columns: Optional 4-item tuple naming flat bbox columns in the
            order ``(xmin, ymin, xmax, ymax)``. Use this for Iceberg-style schemas
            with separate numeric columns.

    Returns:
        str: Complete SQL string ready to pass to ``query_to_dataframe`` or
        ``query_to_local_parquet``.

    Raises:
        ValueError: If the AOI geometry (even after the precise size budget is
            applied) would push the query over Athena's 262,144-byte limit.
    """
    log = Logger("Prepare AOI Query")
    prefilter_condition = _resolve_bbox_condition(aoi_gdf, geom_bbox_field, geom_bbox_columns)

    # Size budget: the AOI hex appears exactly once (in the CTE).
    cte_wrapper = "WITH input_geom AS (SELECT  AS geom) "  # 46 chars of overhead
    intersects_template = f"ST_Intersects({geom_field_expression}, input_geom.geom) AND ST_Area(ST_Intersection({geom_field_expression},input_geom.geom)) > 0"
    placeholder_chars = len("{prefilter_condition}") + len("{intersects_condition}")
    non_geom_overhead = len(cte_wrapper) + len(querystr) - placeholder_chars + len(prefilter_condition) + len(intersects_template)
    max_geom_size = 262144 - non_geom_overhead
    aoi_geom_str = get_aoi_geom_sql_expression(aoi_gdf, max_geom_size)

    if not aoi_geom_str:
        raise ValueError("AOI geometry exceeds Athena size limit. Simplify and try again.")

    # using strictly greater than 0 for now but could filter out inconsequential slivers here. Either with an absolute size or relative to the size of the DGO geometry
    # Units would be square decimal degrees, divide by 9.5 x 10E9 for square meter approximation.
    intersects_condition = f"ST_Intersects({geom_field_expression}, input_geom.geom) AND ST_Area(ST_Intersection({geom_field_expression},input_geom.geom)) > 0"
    cte = f"WITH input_geom AS (SELECT {aoi_geom_str} AS geom) "

    prepared_query = cte + querystr.format(
        prefilter_condition=prefilter_condition,
        intersects_condition=intersects_condition,
    )
    # log.debug(f"Query is \n{prepared_query}") # our execute functions also output the Query string, so this is usually redundant (and voluminous)
    return prepared_query


def _normalize_to_sql_list(arg: str | Sequence[str]) -> str | None:
    """Convert user-friendly filter input into a SQL-ready, quoted list.

    Accepts either a comma-delimited string ("a,b,c"), an explicit list/tuple (['a','b']), or
    the sentinel '*' to indicate no filtering. Returned string is safe for IN (...) clauses.
    """
    if arg == '*':
        return None
    if isinstance(arg, str):
        values = [part.strip() for part in arg.split(',') if part.strip()]
    else:
        values = [str(part).strip() for part in arg if str(part).strip()]
    if not values:
        return None
    escaped = [val.replace("'", "''") for val in values]
    return ", ".join(f"'{val}'" for val in escaped)


# ===== New Public API (uses awswrangler) =====


def get_field_metadata_lakehouse_ref(lakehouse_ref: str | Sequence[str]) -> pd.DataFrame:
    """Fetch field metadata records from new (July 2026) source keyed on lakehouse reference (ie database.table/view name)

    lakehouse_ref: single value or sequence of values to filter on

    Returns metadata rows satisfying the provided filter.

    The layer_id values returned are those of the source object for the metadata (e.g. for rs_rpt.rme_datamart_base_vw could be rs_raw.raw_rs_metric_engine2) or None;
    Consuming reports normally consider layer_id to correspond to the dataframe they are loading data into, they may want to rewrite this field.
    """
    log = Logger('Get lakehouse metadata')
    log.info("Getting metadata from Athena")
    lakehouse_ref_clause = _normalize_to_sql_list(lakehouse_ref)

    if lakehouse_ref_clause:
        where_lakehouse = f'lakehouse_ref in ({lakehouse_ref_clause})'
    else:
        log.warning("Wildcard query for metadata permitted but not recommended.")
        where_lakehouse = "1=1"

    query = f"""
SELECT lakehouse_ref, layer_id, layer_name, column_name as name, friendly_name, data_unit, description, theme, dtype, preferred_format
FROM default.lakehouse_resolved_column_catalog
WHERE {where_lakehouse}
"""
    df = query_to_dataframe(query, "layer_definitions", unload_approach=False)
    if df.empty:
        raise RuntimeError("Failed to retrieve metadata from Athena.")
    return df


def remap_layer_ids(meta_df: pd.DataFrame, lakehouse_to_layerid: dict[str, str]) -> pd.DataFrame:
    """Remap metadata layer_id values from lakehouse_ref using supplied mapping.

    Args:
        meta_df: Metadata table containing lakehouse_ref and layer_id columns.
        lakehouse_to_layerid: Mapping of lakehouse_ref -> layer_id.

    Returns:
        A copy of meta_df with layer_id rewritten for mapped lakehouse references.

    Raises:
        ValueError: If a lakehouse_ref in the metadata is not present in the mapping.
    """
    lakehouse_refs = meta_df["lakehouse_ref"].astype("string").str.strip()
    has_ref = lakehouse_refs.notna() & (lakehouse_refs != "")
    unmapped_refs = sorted(lakehouse_refs[has_ref & ~lakehouse_refs.isin(lakehouse_to_layerid)].dropna().unique())
    if unmapped_refs:
        raise ValueError(f"Missing lakehouse_to_layerid entries for: {unmapped_refs}")

    remapped_df = meta_df.copy()
    remapped_df.loc[has_ref, "layer_id"] = lakehouse_refs[has_ref].map(lakehouse_to_layerid)
    return remapped_df


def get_field_metadata(authority: str | Sequence[str] = 'data-exchange-scripts', tool_schema_name: str | Sequence[str] = 'rscontext_to_athena', layer_id: str | Sequence[str] = '*', column_names: str | Sequence[str] = '*') -> pd.DataFrame:
    """Fetch field metadata records filtered by authority/layer/column info.

    Parameters
    ----------
    authority: str | Sequence[str]
        Partition authority to filter on. Accepts '*', comma-delimited string, or iterable of names.
    tool_schema_name: str | Sequence[str]
        Pipeline/name filter. Accepts '*', comma-delimited string, or iterable of names.
    layer_id: str | Sequence[str]
        Layer/layer-group identifier(s). Same input rules as tool_schema_name.
    column_names: str | Sequence[str]
        Specific column names to include. Same input rules as tool_schema_name.

    Returns
    -------
    pandas.DataFrame
        Metadata rows satisfying the provided filters.
    """
    log = Logger('Get metadata')
    log.info("Getting metadata from Athena")

    authority_clause = _normalize_to_sql_list(authority)
    if authority_clause:
        where_authority = f"authority IN ({authority_clause})"
    else:
        where_authority = "1=1"

    tool_schema_name_clause = _normalize_to_sql_list(tool_schema_name)
    if tool_schema_name_clause:
        and_schema_name = f" AND tool_schema_name IN ({tool_schema_name_clause})"
    else:
        and_schema_name = ""

    layer_clause = _normalize_to_sql_list(layer_id)
    if layer_clause:
        and_layer_id = f" AND layer_id IN ({layer_clause})"
    else:
        and_layer_id = ""

    column_clause = _normalize_to_sql_list(column_names)
    if column_clause:
        and_col_name = f" AND name IN ({column_clause})"
    else:
        and_col_name = ""

    query = f"""
SELECT authority, layer_id, layer_name, name, friendly_name, data_unit, description, theme, dtype, preferred_format
FROM layer_definitions_latest
WHERE {where_authority} {and_schema_name} {and_layer_id} {and_col_name}
ORDER BY authority, layer_name, column_index, name
"""
    df = query_to_dataframe(query, "layer_definitions", unload_approach=False)
    if df.empty:
        raise RuntimeError("Failed to retrieve metadata from Athena.")
    return df


def query_to_local_parquet(query: str, local_path: Path, querylabel: str = "") -> None:
    """
    Runs an Athena UNLOAD query and downloads the resulting Parquet files
    to a local directory.
    """
    log = Logger("Athena UNLOAD to Local Parquet")
    s3_output = f's3://{S3_ATHENA_BUCKET}/athena_unload/{uuid.uuid4()}/'

    log.debug(f"Query {querylabel}:\n{query}")
    log.info(f"Executing UNLOAD to {s3_output}...")
    # This runs the query and saves the output to a new "folder" in S3
    wr.athena.unload(
        sql=query,
        path=s3_output,
        file_format="parquet",
        database="default",
        boto3_session=get_boto3_session(),
    )

    log.info(f"Downloading Parquet files from {s3_output} to {local_path}...")
    local_path.mkdir(parents=True, exist_ok=True)

    # List all the files in the S3 output folder
    s3_files = wr.s3.list_objects(path=s3_output, boto3_session=get_boto3_session())

    # Download each file one by one
    for s3_file in s3_files:
        # Get just the filename from the full S3 path
        file_name = Path(s3_file).name
        # Create the full local destination path
        local_file_path = local_path / file_name
        # Download the file
        wr.s3.download(
            path=s3_file,
            local_file=str(local_file_path),
            boto3_session=get_boto3_session(),
        )

    log.info(f"Download complete. Files are in {local_path}")


def query_to_dataframe_result(
    query: str,
    querylabel: str = "",
    *,
    unload_approach: bool = True,
) -> DataFrameQueryResult:
    """Execute Athena query and return structured status plus DataFrame payload.

    Distinguishes successful empty results from execution errors.
    Uses awswrangler Athena query caching to avoid repeated execution of identical
    statements over short intervals.

    Created by copilot.
    """
    log = Logger("Athena query to DF")
    s3_output = f's3://{S3_ATHENA_BUCKET}/athena_unload/{uuid.uuid4()}/' if unload_approach else None

    query_bytes = len(query.encode('utf-8'))
    if query_bytes > 262144:
        err = ValueError(f"Query exceeds Athena's 256 KB limit ({query_bytes} bytes).")
        log.error(str(err))
        return DataFrameQueryResult(status=QueryStatus.ERROR, message=str(err), error=err)

    log.debug(f"Query {querylabel}:\n{query}")
    client_start = time.perf_counter()
    try:
        df = wr.athena.read_sql_query(
            query,
            database='default',
            ctas_approach=False,
            unload_approach=unload_approach,
            s3_output=s3_output,
            athena_cache_settings=ATHENA_CACHE_SETTINGS,
            boto3_session=get_boto3_session(),
        )
        log.debug(f"Query {querylabel} to dataframe completed.")

        query_metadata = getattr(df, "query_metadata", {}) or {}
        stats = query_metadata.get("Statistics", {}) if isinstance(query_metadata, dict) else {}
        data_scanned_bytes = stats.get("DataScannedInBytes")
        execution_time_ms = stats.get("TotalExecutionTimeInMillis")
        query_execution_id = query_metadata.get("QueryExecutionId") if isinstance(query_metadata, dict) else None
        client_elapsed_ms = round((time.perf_counter() - client_start) * 1000, 1)
        log.debug(f"Query {querylabel} Athena query stats: query_execution_id={query_execution_id}, client_elapsed_ms={client_elapsed_ms}, athena_execution_time_ms={execution_time_ms}, athena_data_scanned_bytes={data_scanned_bytes}")

        if df.empty:
            return DataFrameQueryResult(
                status=QueryStatus.EMPTY,
                data=df,
                message=f"Query {querylabel} completed successfully with no rows.",
            )
        return DataFrameQueryResult(status=QueryStatus.OK, data=df)
    except Exception as e:
        error_text = str(e)
        # Keep warning-level logging for the known no-results/untyped dataframe case.
        if "Query would return untyped, empty dataframe" in error_text:
            log.warning(f"Query {querylabel} returned no results: {e}")
            return DataFrameQueryResult(
                status=QueryStatus.EMPTY,
                data=pd.DataFrame(),
                message=f"Query {querylabel} returned no rows.",
            )
        # Missing table should always be elevated to error.
        if "TABLE_NOT_FOUND" in error_text:
            log.error(f"Query {querylabel} failed (TABLE_NOT_FOUND): {e}")
        else:
            log.error(f"Query {querylabel} failed: {e}")
        return DataFrameQueryResult(status=QueryStatus.ERROR, message=error_text, error=e)


def query_to_dataframe(
    query: str,
    querylabel: str = "",
    *,
    unload_approach: bool = True,
) -> pd.DataFrame:
    """uses awswrangler to return a dataframe for a given query
    args:
        query : the query to execute
        querylabel : optional label for log messages, handy when queries are running in parallel

    * ctas False, unload True is "approach 2"
    Does an UNLOAD query on Athena and parse the Parquet result on s3
    see docs for details https://aws-sdk-pandas.readthedocs.io/en/3.14.0/stubs/awswrangler.athena.read_sql_query.html

    PROS:
    *   Faster for mid and big result sizes
    *   Can handle some level of nested types.
    *   Does not modify Glue Data Catalog

    CONS:
    *   Output S3 path must be empty.
    *   Does not support timestamp with time zone.
    *   Does not support columns with repeated names.
    *   Does not support columns with undefined data types.
    *   data has to fit into RAM memory. do not use for results with millions of rows
    """
    result = query_to_dataframe_result(query, querylabel, unload_approach=unload_approach)
    if result.status == QueryStatus.ERROR:
        if isinstance(result.error, ValueError):
            # Keep legacy behavior for query-size validation failures.
            raise result.error
        return pd.DataFrame()
    if result.data is None:
        return pd.DataFrame()
    return result.data


def aoi_query_to_dataframe_result(
    querystr: str,
    geometry_field_expression: str,
    geom_bbox_field: str | None,
    aoi_gdf: gpd.GeoDataFrame,
    *,
    geom_bbox_columns: tuple[str, str, str, str] | None = None,
) -> DataFrameQueryResult:
    """Execute a spatial AOI query and return structured status plus DataFrame payload.

    Created by copilot.
    """
    try:
        prepared_query = prepare_aoi_query(
            querystr,
            geometry_field_expression,
            geom_bbox_field,
            aoi_gdf,
            geom_bbox_columns=geom_bbox_columns,
        )
    except Exception as e:
        return DataFrameQueryResult(status=QueryStatus.ERROR, message=str(e), error=e)

    return query_to_dataframe_result(prepared_query, 'aoi_query')


def aoi_query_to_dataframe(
    querystr: str,
    geometry_field_expression: str,
    geom_bbox_field: str | None,
    aoi_gdf: gpd.GeoDataFrame,
    *,
    geom_bbox_columns: tuple[str, str, str, str] | None = None,
    querylabel: str = "aoi_query",
) -> pd.DataFrame:
    """Execute a spatial AOI query against Athena and return the results as a DataFrame.

    Delegates spatial condition injection to ``prepare_aoi_query`` (see that function's
    docstring for the full query template contract and requirements).

    The query template must:

    * Contain ``input_geom,`` in the FROM clause.
    * Contain ``{prefilter_condition}`` and ``{intersects_condition}`` placeholders.

    Example::

        df = aoi_query_to_dataframe(
            querystr="SELECT allot_no, allot_name FROM input_geom, blm_natl_grazing_allotments "
                     "WHERE {prefilter_condition} AND {intersects_condition}",
            geometry_field_expression="ST_GeomFromBinary(geometry)",
            geom_bbox_field="geometry_bbox",
            aoi_gdf=my_aoi_gdf,
        )

    Args:
        querystr: SQL template with ``{prefilter_condition}`` and ``{intersects_condition}``
            placeholders and ``input_geom,`` in the FROM clause.
        geometry_field_expression: SQL expression evaluating to a geometry for each data
            row, e.g. ``'ST_GeomFromBinary(dgo_geom)'``.
        geom_bbox_field: Name of the bounding-box struct field used for the pre-filter,
            e.g. ``'dgo_geom_bbox'``. Can be ``None`` when ``geom_bbox_columns`` is
            provided.
        aoi_gdf: GeoDataFrame representing the Area of Interest.
        geom_bbox_columns: Optional 4-item tuple naming flat bbox columns ``(xmin, ymin, xmax, ymax)``.
            If not provided, defaults bbox_xmin etc are assumed.

    Returns:
        pandas.DataFrame: Query results.  Returns an empty DataFrame if the query
        fails or returns no rows.
    """
    prepared_query = prepare_aoi_query(
        querystr,
        geometry_field_expression,
        geom_bbox_field,
        aoi_gdf,
        geom_bbox_columns=geom_bbox_columns,
    )
    df = query_to_dataframe(prepared_query, querylabel)
    return df


def aoi_query_to_local_parquet(
    querystr: str,
    geometry_field_expression: str,
    geom_bbox_field: str | None,
    aoi_gdf: gpd.GeoDataFrame,
    local_path: Path,
    *,
    geom_bbox_columns: tuple[str, str, str, str] | None = None,
    querylabel: str = "aoi_query",
) -> None:
    """Execute a spatial AOI query against Athena and save the results as Parquet files locally.

    Two-stage spatial filter:

    1. **Bounding-box pre-filter** (``{prefilter_condition}``) — cheap struct-field
       comparison that eliminates rows without unpacking geometry binaries.
    2. **Precise polygon intersection** (``{intersects_condition}``) — full
       ``ST_Intersects`` check against the AOI geometry defined in the
       ``input_geom`` CTE.

    Delegates spatial condition injection to ``prepare_aoi_query`` (see that function's
    docstring for the full query template contract and requirements).

    The query template must:

    * Contain ``input_geom,`` in the FROM clause (cross-join to the AOI CTE).
    * Contain ``{prefilter_condition}`` and ``{intersects_condition}`` placeholders.
    * Use curly-brace escaping for any other literal braces in f-strings, e.g. ``{{}}``.

    Example::

        query_str = (
            f"SELECT {fields} FROM input_geom, raw_rme_pq2 "
            "WHERE {prefilter_condition} AND {intersects_condition}"
        )
        aoi_query_to_local_parquet(
            querystr=query_str,
            geometry_field_expression="ST_GeomFromBinary(dgo_geom)",
            geom_bbox_field="dgo_geom_bbox",
            aoi_gdf=aoi_gdf,
            local_path=Path("output/dgo_pq"),
        )

    Args:
        querystr: SQL template with ``{prefilter_condition}`` and ``{intersects_condition}``
            placeholders and ``input_geom,`` in the FROM clause.
        geometry_field_expression: SQL expression that evaluates to a geometry for each
            data row.  Must produce an actual geometry object (not raw WKB/WKT bytes),
            e.g. ``'ST_GeomFromBinary(dgo_geom)'``.
        geom_bbox_field: Name of the Athena struct field holding the row's bounding box
            (sub-fields: ``.xmin``, ``.xmax``, ``.ymin``, ``.ymax``),
            e.g. ``'dgo_geom_bbox'``. Can be ``None`` when ``geom_bbox_columns`` is
            provided.
        aoi_gdf: GeoDataFrame representing the Area of Interest.  All geometries are
            unioned before being embedded in the CTE.
        local_path: Directory where the resulting Parquet file(s) will be saved.
            Created automatically if it does not exist.
        geom_bbox_columns: Optional 4-item tuple naming flat bbox columns in the
            order ``(xmin, ymin, xmax, ymax)``.
        querylabel: Optional label for log messages, useful when running
            multiple Athena queries in parallel.
    """
    log = Logger("AOI Query to Local PQ")

    fullquerystr = prepare_aoi_query(
        querystr,
        geometry_field_expression,
        geom_bbox_field,
        aoi_gdf,
        geom_bbox_columns=geom_bbox_columns,
    )

    # 4. Execute the unload to local Parquet files
    query_to_local_parquet(fullquerystr, local_path, querylabel)
    log.info(f"Successfully unloaded data for AOI to {local_path}")


# === LEGACY Helpers (do not use awswrangler) ===


def _run_athena_query(s3_output_path: str, query: str, max_wait: int = 600) -> tuple[str, str] | None:
    """
    Run an Athena query and wait for completion.

    Args:
        s3_bucket (str): S3 bucket AND prefix for Athena output e.g. s3://my-bucket/my-prefix . For UNLOAD-type queries has to be empty folder.
        query (str): SQL query string.
        max_wait (int): Maximum wait time in seconds.

    Returns:
    * tuple[str, str] | None: (output_path, query_execution_id) on success, or None on failure.

    This is core function called by `athena_query_get_path` and `athena_query_get_rows` and
    """
    log = Logger("Athena query")

    # Debugging output
    query_length = len(query.encode('utf-8'))
    if query_length < 2000:
        log.debug(f'Query:\n{query}')
    else:
        log.debug(f'Query is {query_length} bytes')
        log.debug(f"Query starts with: {query[:1900]}")
        log.debug(f"Query ends with: {repr(query[-100:])}")

    athena = get_boto3_session().client('athena')

    # s3_output should be a full s3://bucket/prefix or s3://bucket/file.csv
    # and this has to be empty for unload queries
    # will fail if not

    response = athena.start_query_execution(
        QueryString=query,
        WorkGroup=ATHENA_WORKGROUP,
        QueryExecutionContext={'Database': 'default', 'Catalog': 'AwsDataCatalog'},
        ResultConfiguration={'OutputLocation': s3_output_path},
    )
    query_execution_id = response['QueryExecutionId']
    start_time = time.time()
    log.debug(f"Query started at: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(start_time))}")

    # Poll for completion
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_execution_id)
        state = status['QueryExecution']['Status']['State']
        if state in ['SUCCEEDED', 'FAILED', 'CANCELLED']:
            break
        if time.time() - start_time > max_wait:
            log.error(f"Timed out waiting for Athena query to complete. Waited {max_wait} seconds.")
            log.error(f"Check the Athena console for QueryExecutionId {query_execution_id} for more details.")
            log.error(f"Query string (truncated): {query[:500]}{'...' if len(query) > 500 else ''}")
            output_path = status['QueryExecution']['ResultConfiguration'].get('OutputLocation', '')
            log.error(f"S3 OutputLocation (may be empty): {output_path}")
            return None
        time.sleep(2)

    if state != 'SUCCEEDED':
        reason = status['QueryExecution']['Status'].get('StateChangeReason', '')
        log.error(f"Athena query failed or was cancelled: {state}. Reason: {reason}")
        return None

    log.debug(f'Query completed at: {time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time()))}')
    output_path = status['QueryExecution']['ResultConfiguration'].get('OutputLocation', '')
    return output_path, query_execution_id


def fix_s3_uri(argstr: str) -> str:
    """the parser is messing up s3 paths. this should fix them
    launch.json value (a valid s3 string): "s3://riverscapes-athena/athena_query_results/d40eac38-0d04-4249-8d55-ad34901fee82.csv"
    agrstr (input to this function) 's3:\\\\riverscapes-athena\\\\athena_query_results\\\\d40eac38-0d04-4249-8d55-ad34901fee82.csv'
    Returns: a valid s3 string
    """
    # Replace all backslashes with slashes
    uri = argstr.replace("\\", "/")
    # Ensure exactly two slashes after 's3:'
    uri = re.sub(r'^s3:/+', 's3://', uri)
    return uri


def get_s3_file(s3path: str, localpath: str):
    """Download a file from S3 to local path, fixing S3 URI if needed."""
    s3_uri = fix_s3_uri(s3path)
    download_file_from_s3(s3_uri, localpath)


def download_file_from_s3(s3_uri: str, local_path: str) -> None:
    """
    Download a file from S3 to a local path.
    Works but not necessary if using awswrangler versions (prefered)

    Args:
        s3_uri (str): S3 URI of the file, e.g. 's3://bucket/key'.
        local_path (str): Local filesystem path to save the downloaded file.

    Raises:
        ValueError: If s3_uri is not a valid S3 URI.

    Example:
        download_file_from_s3('s3://riverscapes-athena/adhoc/yct_sample4.csv', '/tmp/yct_sample4.csv')
    """
    log = Logger('Download File')
    # Validate and parse S3 URI
    if not isinstance(s3_uri, str) or not s3_uri.startswith('s3://'):
        raise ValueError(f"Invalid S3 URI: {s3_uri}. Must start with 's3://'")
    parts = s3_uri[5:].split('/', 1)
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"Invalid S3 URI: {s3_uri}. Must be in format 's3://bucket/key'")
    s3_bucket, s3_key = parts

    log.info(f"Downloading {s3_key} from bucket {s3_bucket} to {local_path}")
    s3 = get_boto3_session().client('s3')
    response = s3.head_object(Bucket=s3_bucket, Key=s3_key)
    size_bytes = response['ContentLength']
    log.info(f"ContentType: {response['ContentType']}\t File size: {size_bytes} bytes")
    # NOTE Could be very large might want progress bar
    s3.download_file(s3_bucket, s3_key, local_path)
    log.info("Download complete.")


def parse_athena_results(rows):
    """Convert Athena result rows to a list of dicts.

    Args:
        rows (list): Raw Athena result rows.

    Returns:
        list[dict]: List of dictionaries representing query results.
    """
    if not rows or len(rows) < 2:
        return []
    headers = [col['VarCharValue'] for col in rows[0]['Data']]
    data = []
    for row in rows[1:]:
        values = [col.get('VarCharValue', None) for col in row['Data']]
        data.append(dict(zip(headers, values)))
    return data


def _parse_csv_from_s3(s3_uri: str) -> list[dict]:
    """Download and parse a CSV file from S3 into a list of dicts."""
    log = Logger('Parse CSV from S3')
    with tempfile.NamedTemporaryFile(delete=True, suffix='.csv') as tmp:
        download_file_from_s3(s3_uri, tmp.name)
        with open(tmp.name, encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
            log.debug(f"Parsed {len(rows)} rows from {s3_uri}")
            return rows


def _parse_json_from_s3_prefix(s3_prefix: str) -> list[dict]:
    """Download and parse all JSON files from an S3 prefix into a list of dicts.
    Handles both .json and .json.gz files, and paginates for large result sets.
    """

    log = Logger('Parse JSON from S3 prefix')
    s3 = get_boto3_session().client('s3')
    parsed = urlparse(s3_prefix)
    bucket = parsed.netloc
    prefix = parsed.path.lstrip('/')

    # Use paginator for scalability

    paginator = s3.get_paginator("list_objects_v2")
    file_keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".json") or key.endswith(".gz"):
                file_keys.append(key)

    rows = []
    for key in file_keys:
        response = s3.get_object(Bucket=bucket, Key=key)
        body = response["Body"].read()
        if key.endswith(".gz"):
            try:
                with gzip.GzipFile(fileobj=io.BytesIO(body)) as gz:
                    for raw_line in gz:
                        line = raw_line.decode("utf-8").strip()
                        if line:
                            rows.append(json.loads(line))
            except gzip.BadGzipFile:
                log.error(f"File {key} is not a valid gzip file")
        else:
            for line in body.decode("utf-8").splitlines():
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
    log.info(f"Parsed {len(rows)} rows from {len(file_keys)} files in {s3_prefix}")
    return rows


# === LEGACY Public API (does not use awswrangler) ===
def athena_select_to_dict(query: str, s3_output: str | None = None, max_wait: int = 600) -> list[dict]:
    """Run a SELECT query and return results as a list of dicts."""
    if s3_output is None:
        s3_output = f's3://{S3_ATHENA_BUCKET}/athena_query_results'
    result = _run_athena_query(s3_output, query, max_wait)
    if result is None:
        raise RuntimeError("Did not get a valid result from the query. check logs")
    output_path, _executionid = result
    return _parse_csv_from_s3(output_path)


def athena_select_to_dataframe(query: str, s3_output: str | None = None, max_wait: int = 600) -> pd.DataFrame:
    """Run a SELECT query and return results as a pandas DataFrame."""
    rows = athena_select_to_dict(query, s3_output, max_wait)
    return pd.DataFrame(rows)


def athena_unload_to_dict(query: str, s3_output: str | None = None, max_wait: int = 600) -> list[dict]:
    """Run an UNLOAD query and return results as a list of dicts."""
    if s3_output is None:
        s3_output = f's3://{S3_ATHENA_BUCKET}/athena_unload/{uuid.uuid4()}/'
    # Compose UNLOAD SQL
    cleaned_query = query.strip().rstrip(';')
    unload_sql = f"UNLOAD ({cleaned_query}) TO '{s3_output}' WITH (format='JSON', compression='GZIP')"
    _run_athena_query(s3_output, unload_sql, max_wait)
    # Now we need to list and fetch the results. We CAN use the manifest file but it's easier for now to just
    # to list all the .gz files and read them in order we find them.
    return _parse_json_from_s3_prefix(s3_output)


def athena_unload_to_dataframe(query: str, s3_output: str | None = None, max_wait: int = 600) -> pd.DataFrame:
    """Run an UNLOAD query and return results as a pandas DataFrame."""
    rows = athena_unload_to_dict(query, s3_output, max_wait)
    return pd.DataFrame(rows)


def compare_wkb_wkt(gdf: gpd.GeoDataFrame):
    """check the geometry(union all)
    to see if a wkb or wkt would be smaller
    """
    log = Logger('check geometry size')
    # Get the union of all geometries in the GeoDataFrame
    aoi_geom = gdf.union_all()

    # Convert to WKT
    aoi_wkt = aoi_geom.wkt
    wkt_length = len(aoi_wkt.encode('utf-8')) + 23  # this is to account for the text ST_GeometryFromText('')

    # WKB representation (as hex string)
    aoi_wkb = aoi_geom.wkb.hex()
    wkb_length = len(aoi_wkb) + 31  # this is to account for the text ST_GeomFromBinary(from_hex(''))

    log.info(f"WKT length: {wkt_length} bytes")
    log.info(f"WKB hex length: {wkb_length} bytes")

    log.info("WKT version:")
    log.info(f"ST_GeometryFromText('{aoi_wkt}')")
    log.info("WKB version:")
    log.info(f"ST_GeomFromBinary(from_hex('{aoi_wkb}'))")


# =============================================================
# === LEGACY SPECIALIZED QUERIES FOR SPATIAL INTERSECTION =====
# could still be useful for some purposes
# =============================================================


def generate_sql_where_clause_for_bounds(gdf: gpd.GeoDataFrame) -> str:
    """
    DEPRECATED -
    Get the total bounds (minx, miny, maxx, maxy)
    'buffer' by BUFFER_CENTROID_TO_BB_DD and
    return SQL where clause for latitude and longitude within this expanded box
    we round to 6 decimal places (<10cm) to control size of the SQL string

    Assumes the geodataframe is in decimal degrees
    Todo: check the assumption

    Previously: tried buffering the bounding box with buffer, but
    that produces rounded corners and smooth edges - no longer a straightforward box

    ```
     from shapely.geometry import box
     # Create a bounding box geometry
     bbox = box(minx, miny, maxx, maxy)

     print("Unbuffered bounding box WKT:", bbox.wkt)

     buffered_bbox = bbox.buffer(0.01)
     print("Buffered bounding box WKT:", buffered_bbox.wkt)
    ```
    """

    # these are fun variable names :-)
    minx, miny, maxx, maxy = gdf.total_bounds
    bufminx = round(float(minx) - BUFFER_CENTROID_TO_BB_DD, 6)
    bufminy = round(float(miny) - BUFFER_CENTROID_TO_BB_DD, 6)
    bufmaxx = round(float(maxx) + BUFFER_CENTROID_TO_BB_DD, 6)
    bufmaxy = round(float(maxy) + BUFFER_CENTROID_TO_BB_DD, 6)

    bounds_where_clause = f'WHERE (latitude between {bufminy} AND {bufmaxy}) AND (longitude between {bufminx} AND {bufmaxx})'
    return bounds_where_clause


def generate_sql_bbox_where_condition_for_bounds(aoi_gdf: gpd.GeoDataFrame, bbox_fld_nm: str) -> str:
    """Return SQL expression to find records whose bounding boxes overlap the AOI bounds.

    Assumes both are in the same spatial reference system (probably degrees), and rounds to 6 decimal places.

    Args:
        aoi_gdf (gpd.GeoDataFrame): geodataframe containing area of interest
        bbox_fld_nm (str): name of the bounding box field

    Returns:
        str: SQL expression (without the WHERE keyword)
    """

    minx, miny, maxx, maxy = aoi_gdf.total_bounds
    minx = round_down(float(minx), 6)
    miny = round_down(float(miny), 6)
    maxx = round_up(float(maxx), 6)
    maxy = round_up(float(maxy), 6)
    bounds_expression = f"{bbox_fld_nm}.xmax >= {minx} AND {bbox_fld_nm}.xmin <= {maxx} AND {bbox_fld_nm}.ymax >= {miny} AND {bbox_fld_nm}.ymin <= {maxy}"
    return bounds_expression


def generate_sql_bbox_where_condition_for_bounds_columns(
    aoi_gdf: gpd.GeoDataFrame,
    xmin_col: str,
    ymin_col: str,
    xmax_col: str,
    ymax_col: str,
) -> str:
    """Return SQL expression for AOI overlap against flat bbox columns.

    Created by copilot.
    """
    minx, miny, maxx, maxy = aoi_gdf.total_bounds
    minx = round_down(float(minx), 6)
    miny = round_down(float(miny), 6)
    maxx = round_up(float(maxx), 6)
    maxy = round_up(float(maxy), 6)
    bounds_expression = f"{xmax_col} >= {minx} AND {xmin_col} <= {maxx} AND {ymax_col} >= {miny} AND {ymin_col} <= {maxy}"
    return bounds_expression


def _resolve_bbox_condition(
    aoi_gdf: gpd.GeoDataFrame,
    geom_bbox_field: str | None,
    geom_bbox_columns: tuple[str, str, str, str] | None,
) -> str:
    """Resolve the AOI bbox prefilter expression for struct or flat-column schemas.

    Created by copilot.
    """
    if geom_bbox_columns is not None:
        if len(geom_bbox_columns) != 4:
            raise ValueError("geom_bbox_columns must contain exactly four items: (xmin, ymin, xmax, ymax)")
        xmin_col, ymin_col, xmax_col, ymax_col = geom_bbox_columns
        if not all([xmin_col, xmax_col, ymin_col, ymax_col]):
            raise ValueError("geom_bbox_columns entries must be non-empty strings")
        return generate_sql_bbox_where_condition_for_bounds_columns(aoi_gdf, xmin_col, ymin_col, xmax_col, ymax_col)

    if not geom_bbox_field:
        xmin_col, ymin_col, xmax_col, ymax_col = DEFAULT_FLAT_BBOX_COLUMNS
        return generate_sql_bbox_where_condition_for_bounds_columns(aoi_gdf, xmin_col, ymin_col, xmax_col, ymax_col)

    return generate_sql_bbox_where_condition_for_bounds(aoi_gdf, geom_bbox_field)


# ===== Report AOI from the input GeoJSON view =====


def resolve_reports_stage(stage: str | None = None) -> str:
    """Return the validated ``REPORTS_STAGE``, failing fast on a missing or unknown value.

    Created by copilot.
    """
    value = (stage or os.getenv("REPORTS_STAGE") or "").strip().upper()
    if value not in REPORTS_STAGES:
        raise ValueError(f"REPORTS_STAGE must be one of {REPORTS_STAGES}, got {value!r}")
    return value


def resolve_reports_aoi_keys() -> tuple[str, str, str]:
    """Return ``(reports_stage, user_id, report_id)`` from the environment, failing fast.

    Created by copilot.
    """
    reports_stage = resolve_reports_stage()
    user_id = (os.getenv("USER_ID") or "").strip()
    report_id = (os.getenv("REPORT_ID") or "").strip()
    if not user_id or not report_id:
        raise ValueError("USER_ID and REPORT_ID must be set to look up the report AOI from Athena")
    return reports_stage, user_id, report_id


def build_reports_aoi_cte(
    reports_stage: str,
    user_id: str,
    report_id: str,
    view_name: str = REPORTS_AOI_VIEW,
) -> str:
    """Build the ``input_geom`` CTE that reads the run's AOI from the report input view.

    The view holds one row per report run, so this resolves to a single AOI geometry and its
    bounding box. Created by copilot.
    """
    return (
        "WITH input_geom AS ("
        "SELECT ST_GeomFromBinary(geom_wkb) AS geom, bbox_xmin, bbox_ymin, bbox_xmax, bbox_ymax "
        f"FROM {view_name} "
        f"WHERE reports_stage = '{reports_stage}' AND user_id = '{user_id}' AND report_id = '{report_id}' "
        "LIMIT 1"
        ") "
    )


def _view_bbox_prefilter(
    geom_bbox_field: str | None,
    geom_bbox_columns: tuple[str, str, str, str] | None,
) -> str:
    """Prefilter comparing each data row's bounding box against the AOI bbox from the view.

    Created by copilot.
    """
    if geom_bbox_columns is not None:
        if len(geom_bbox_columns) != 4:
            raise ValueError("geom_bbox_columns must contain exactly four items: (xmin, ymin, xmax, ymax)")
        xmin_col, ymin_col, xmax_col, ymax_col = geom_bbox_columns
    elif geom_bbox_field:
        xmin_col, ymin_col, xmax_col, ymax_col = (
            f"{geom_bbox_field}.xmin",
            f"{geom_bbox_field}.ymin",
            f"{geom_bbox_field}.xmax",
            f"{geom_bbox_field}.ymax",
        )
    else:
        xmin_col, ymin_col, xmax_col, ymax_col = DEFAULT_FLAT_BBOX_COLUMNS

    return (
        f"{xmax_col} >= input_geom.bbox_xmin AND {xmin_col} <= input_geom.bbox_xmax "
        f"AND {ymax_col} >= input_geom.bbox_ymin AND {ymin_col} <= input_geom.bbox_ymax"
    )


def prepare_aoi_query_from_view(
    querystr: str,
    geom_field_expression: str,
    geom_bbox_field: str | None,
    *,
    reports_stage: str,
    user_id: str,
    report_id: str,
    view_name: str = REPORTS_AOI_VIEW,
    geom_bbox_columns: tuple[str, str, str, str] | None = None,
    aoi_gdf: gpd.GeoDataFrame | None = None,
) -> str:
    """Build a spatial query whose AOI comes from the report input view instead of embedded WKB.

    Same template contract as :func:`prepare_aoi_query`, except the ``input_geom`` CTE is read
    from ``view_name`` by ``reports_stage``/``user_id``/``report_id``. The AOI geometry is never
    embedded in the query text, so no simplification is needed.

    When ``aoi_gdf`` is provided, the bbox prefilter uses local literal bounds (same pattern as
    ``prepare_aoi_query``) while geometry still comes from the view. This keeps planner-friendly
    constant predicates without embedding AOI geometry text.
    """
    if aoi_gdf is not None:
        prefilter_condition = _resolve_bbox_condition(aoi_gdf, geom_bbox_field, geom_bbox_columns)
    else:
        prefilter_condition = _view_bbox_prefilter(geom_bbox_field, geom_bbox_columns)
    intersects_condition = f"ST_Intersects({geom_field_expression}, input_geom.geom) AND ST_Area(ST_Intersection({geom_field_expression},input_geom.geom)) > 0"
    cte = build_reports_aoi_cte(reports_stage, user_id, report_id, view_name)
    return cte + querystr.format(
        prefilter_condition=prefilter_condition,
        intersects_condition=intersects_condition,
    )


def aoi_query_to_local_parquet_from_view(
    querystr: str,
    geom_field_expression: str,
    geom_bbox_field: str | None,
    local_path: Path,
    *,
    reports_stage: str,
    user_id: str,
    report_id: str,
    view_name: str = REPORTS_AOI_VIEW,
    geom_bbox_columns: tuple[str, str, str, str] | None = None,
    aoi_gdf: gpd.GeoDataFrame | None = None,
    querylabel: str = "aoi_query",
) -> None:
    """Run a view-backed AOI query and save the results as local Parquet files.

    Created by copilot.
    """
    log = Logger("AOI Query to Local PQ (view)")
    fullquerystr = prepare_aoi_query_from_view(
        querystr,
        geom_field_expression,
        geom_bbox_field,
        reports_stage=reports_stage,
        user_id=user_id,
        report_id=report_id,
        view_name=view_name,
        geom_bbox_columns=geom_bbox_columns,
        aoi_gdf=aoi_gdf,
    )
    query_to_local_parquet(fullquerystr, local_path, querylabel)
    log.info(f"Successfully unloaded data for AOI to {local_path}")


def run_aoi_athena_query(
    aoi_gdf: gpd.GeoDataFrame,
    s3_bucket: str | None = None,
    fields_str: str = "",
    source_table: str = "raw_rme_pq",
    geometry_field_clause: str | None = 'ST_GeomFromBinary(dgo_geom)',
    bbox_field: str | None = None,
) -> str | None:
    """Run Athena query `select (field_str) from (source_table)` on supplied AOI geodataframe
    also includes the dgo geometry (polygon)
    the source table must have fields:
     * latitude + longitude OR bbox_field (bounding box structure)
     * dgo_geom (WKB) OR geometry_field_clause specifying the geometry field to use that is an actual geometry, not WKB or WKT
    return path to results on S3 - does not download it
    Raises ValueError if the AOI geometry exceeds Athena query limits.
    Callers should simplify the AOI (for example via util.prepare_gdf_for_athena)
    before invoking this function.
    """
    log = Logger('Run AOI Query on Athena')
    log.warning('This function is deprecated.')
    if s3_bucket is None:
        s3_output_path = f's3://{S3_ATHENA_BUCKET}/aoi_query_results/{uuid.uuid4()}/'
    else:
        s3_output_path = f's3://{s3_bucket}/aoi_query_results/{uuid.uuid4()}/'

    if bbox_field:
        bbox_condition = generate_sql_bbox_where_condition_for_bounds(aoi_gdf, bbox_field)
        prefilter_where_clause = f"WHERE {bbox_condition}"
    else:
        # we are going to filter the centroids, but clip to polygon
        # So we need to buffer by the maximum distance between a centroid and its bounding polygon
        prefilter_where_clause = generate_sql_where_clause_for_bounds(aoi_gdf)

    # # To count the prefiltered records (e.g. for diagnostic purposes), uncomment these lines.
    # # In production this is unncessary extra overhead & should be not be used.
    # query_str = f'SELECT count(*) AS record_count FROM {source_table} {prefilter_where_clause}'
    # results = athena_select_to_dict(query_str, s3_output_path)
    # log.debug(f'Prefiltered records: {results}')

    aoi_geom_str = get_aoi_geom_sql_expression(aoi_gdf)
    if not aoi_geom_str:
        raise ValueError("AOI geometry exceeds the maximum supported size for Athena. Simplify the AOI with util.prepare_gdf_for_athena before calling run_aoi_athena_query.")

    log.info(f'Built AOI geometry string for query. Length {len(aoi_geom_str):,} bytes')

    # For a query to pull just the lat/lon of DGOs that intersect, use this instead
    # fields_str = "longitude, latitude"
    # query to get all the details _except_ the dgo geometry
    if fields_str == "":
        fields_str = "rme_version, rme_version_int, rme_date_created_ts, level_path, seg_distance, centerline_length, segment_area, fcode, longitude, latitude, ownership, state, county, drainage_area, watershed_id, stream_name, stream_order, headwater, stream_length, waterbody_type, waterbody_extent, ecoregion3, ecoregion4, elevation, geology, huc12, prim_channel_gradient, valleybottom_gradient, rel_flow_length, confluences, diffluences, tributaries, tribs_per_km, planform_sinuosity, lowlying_area, elevated_area, channel_area, floodplain_area, integrated_width, active_channel_ratio, low_lying_ratio, elevated_ratio, floodplain_ratio, acres_vb_per_mile, hect_vb_per_km, channel_width, confinement_ratio, constriction_ratio, confining_margins, constricting_margins, lf_evt, lf_bps, lf_agriculture_prop, lf_agriculture, lf_conifer_prop, lf_conifer, lf_conifer_hardwood_prop, lf_conifer_hardwood, lf_developed_prop, lf_developed, lf_exotic_herbaceous_prop, lf_exotic_herbaceous, lf_exotic_tree_shrub_prop, lf_exotic_tree_shrub, lf_grassland_prop, lf_grassland, lf_hardwood_prop, lf_hardwood, lf_riparian_prop, lf_riparian, lf_shrubland_prop, lf_shrubland, lf_sparsely_vegetated_prop, lf_sparsely_vegetated, lf_hist_conifer_prop, lf_hist_conifer, lf_hist_conifer_hardwood_prop, lf_hist_conifer_hardwood, lf_hist_grassland_prop, lf_hist_grassland, lf_hist_hardwood_prop, lf_hist_hardwood, lf_hist_hardwood_conifer_prop, lf_hist_hardwood_conifer, lf_hist_peatland_forest_prop, lf_hist_peatland_forest, lf_hist_peatland_nonforest_prop, lf_hist_peatland_nonforest, lf_hist_riparian_prop, lf_hist_riparian, lf_hist_savanna_prop, lf_hist_savanna, lf_hist_shrubland_prop, lf_hist_shrubland, lf_hist_sparsely_vegetated_prop, lf_hist_sparsely_vegetated, ex_riparian, hist_riparian, prop_riparian, hist_prop_riparian, riparian_veg_departure, ag_conversion, develop, grass_shrub_conversion, conifer_encroachment, invasive_conversion, riparian_condition, qlow, q2, splow, sphigh, road_len, road_dens, rail_len, rail_dens, land_use_intens, road_dist, rail_dist, div_dist, canal_dist, infra_dist, fldpln_access, access_fldpln_extent, brat_capacity, brat_hist_capacity, brat_risk, brat_opportunity, brat_limitation, brat_complex_size, brat_hist_complex_size, dam_setting"
    query_str = f"""
WITH pre_filtered_rme AS (
    SELECT
        {fields_str}
        , {geometry_field_clause} AS dgo_geom_obj
    FROM
        {source_table}
    {prefilter_where_clause}
    )
SELECT
    *
FROM
    pre_filtered_rme AS t1
WHERE
    ST_Intersects(
        t1.dgo_geom_obj,
        {aoi_geom_str}
    );
"""

    result = _run_athena_query(s3_output_path, query_str)
    if not result:
        raise RuntimeError("Did not get a valid result from query")
    result_path, _ = result
    return result_path
