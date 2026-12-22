"""Main entry point"""

# Standard library imports
import argparse
import logging
import os
import shutil
import sys
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# Third party imports
import geopandas as gpd
import pandas as pd
from jinja2 import Template  # or maybe use util.html RSReport instead
from rsxml import Logger, dotenv
from rsxml.util import safe_makedirs

from reports.rpt_igo_project import __version__ as report_version
from reports.rpt_igo_project.dataprep import (
    build_source_project_table,
    build_summary_metric_cards,
    compute_summary_statistics,
    define_fields,
    load_igo_report_data,
)
from reports.rpt_igo_project.figures import build_igo_figures
from reports.rpt_igo_project.rawrme_to_igos_project import create_gpkg_igos_from_parquet, create_igos_project

# Local imports
from util import prepare_gdf_for_athena
from util.athena import (
    REPORTS_AOI_VIEW,
    aoi_query_to_local_parquet,
    aoi_query_to_local_parquet_from_view,
    get_field_metadata_lakehouse_ref,
    remap_layer_ids,
    resolve_reports_aoi_keys,
)
from util.html import RSReport
from util.html.table import render_table
from util.pandas import load_meta_from_file, save_meta_to_file
from util.pdf import make_pdf_from_html

THEME_TO_TABLE = {
    'Beaver': 'dgo_beaver',
    'Descriptive': 'dgo_desc',
    'Geomorphic': 'dgo_geomorph',
    'Hydrologic context': 'dgo_hydro',
    'Anthropogenic Impact': 'dgo_impacts',
    'Vegetation Context': 'dgo_veg',
    'DGOS': 'dgos',
}
LAKEHOUSE_TO_LAYERID = {
    'default.raw_rme_pq2': 'raw_rme',
    'rs_rpt.rme_huc10_rollup_vw': 'huc10',
}
HUC10_DERIVED_FIELD_DEFS = (
    {
        'name': 'aoi_overlap_area_m2',
        'dtype': 'FLOAT',
        'friendly_name': 'AOI overlap area',
        'data_unit': 'm2',
        'description': 'Area where AOI overlaps this HUC10 polygon.',
    },
    {
        'name': 'pct_huc10_covered_by_aoi',
        'dtype': 'FLOAT',
        'friendly_name': 'HUC10 covered by AOI',
        'data_unit': 'percent',
        'description': 'Percent of this HUC10 polygon covered by the AOI.',
    },
    {
        'name': 'pct_aoi_covered_by_huc10',
        'dtype': 'FLOAT',
        'friendly_name': 'AOI covered by HUC10',
        'data_unit': 'percent',
        'description': 'Percent of total AOI area covered by this HUC10 polygon.',
    },
)


def get_igo_table_defs(layerdefs: pd.DataFrame) -> pd.DataFrame:
    """Gets the table definitions from layer_definitions in Athena

    Also adds sequential integer dgoid to all tables and geom, because this added in processing and isn't in the layer_definitions

    Returns:
        ordered dataframe containing table_name, col_name, dtype (possibly other columns in future)
        table_names are taken from theme in layer_definitions and then remapped using THEME_TO_TABLE

    """
    log = Logger('Get table defs')
    # remap theme to table name, preserving row order
    df = layerdefs.copy()
    df['table_name'] = df['theme'].map(THEME_TO_TABLE)

    # Warn of any themes we don't know how to map to tables, we will drop those rows
    missing_mask = df['table_name'].isna()
    if missing_mask.any():
        missing = df.loc[missing_mask, 'theme'].unique()  # sorted doesn't work if there are pd.NA values
        log.debug(f"Missing THEME_TO_TABLE mapping for themes: {missing}.")
        log.debug("The following fields will not be added to the GeoPackage:")
        log.debug(f"{df[df['table_name'].isna()][["theme", "name"]]}")
        df = df.dropna(subset=['table_name']).copy()

    # Add dgoid for each table that doesn't have it
    # 1. Identify tables that ALREADY have 'dgoid'
    # We filter once to find the 'dgoid' rows, then get the unique table names.
    tables_with_dgoid = df.loc[df['name'] == 'dgoid', 'table_name'].unique()

    # 2. Identify tables that represent the 'universe' (all tables)
    all_tables = df['table_name'].unique()

    # 3. Find the difference (Tables MISSING dgoid)
    missing_tables = list(set(all_tables) - set(tables_with_dgoid))

    # 4. Insert dgoid as the first row for each table missing it, using all_tables order for determinism
    if missing_tables:
        for table in all_tables:
            if table in missing_tables:
                idx = df.index[df['table_name'] == table][0]
                new_row = pd.DataFrame(
                    {
                        'table_name': [table],
                        'layer_id': ['raw_rme'],
                        'name': ['dgoid'],
                        'dtype': ['INTEGER'],
                        'description': 'Key from dgos table',
                    }
                )
                df = pd.concat([df.iloc[:idx], new_row, df.iloc[idx:]], ignore_index=True)

    # 5. Insert any other columns that aren't in the definitions
    new_col_defs = pd.DataFrame(
        [
            {
                'table_name': 'dgos',
                'layer_id': 'raw_rme',
                'name': 'geom',
                'dtype': 'GEOMETRY',
                'friendly_name': 'Geometry',
                'description': 'Point geometry created from latitude and longitude',
            },
        ]
    )
    df = pd.concat([df, new_col_defs], ignore_index=True)

    return df


def get_huc10_table_defs(layerdefs: pd.DataFrame) -> pd.DataFrame:
    """Build huc10 table definitions from layer metadata plus derived overlap fields. Created by copilot."""
    df = layerdefs.copy()
    df['table_name'] = 'huc10'
    df['layer_id'] = 'huc10'
    derived_defs = pd.DataFrame(HUC10_DERIVED_FIELD_DEFS)
    if not derived_defs.empty:
        derived_defs = derived_defs.assign(table_name='huc10', layer_id='huc10')
        df = pd.concat([df, derived_defs], ignore_index=True)
    return df


def field_metadata_to_file(output_path: Path, table_defs: pd.DataFrame):
    """Export field metadata from Athena to a CSV file."""
    # users won't understand all columns
    df = table_defs[['table_name', 'name', 'friendly_name', 'data_unit', 'description']].copy()
    df = df.rename(columns={'name': 'column_name'})
    df.to_csv(output_path, index=False)


def generate_readme(project_dir: Path):
    """Write the report README markdown file from template."""
    # build readme
    src_dir = Path(__file__).resolve().parent
    template_path = src_dir / 'templates' / 'template_readme.md'
    with template_path.open(encoding='utf-8') as f:
        template = Template(f.read())
    context = {"report_version": report_version}
    readme_contents = template.render(context)
    with (project_dir / 'README.md').open('w', encoding='utf-8') as f:
        f.write(readme_contents)


def _fetch_layerdefs() -> pd.DataFrame:
    """Retrieve raw_rme field metadata from Athena."""
    layerdefs = get_field_metadata_lakehouse_ref(['default.raw_rme_pq2', 'rs_rpt.rme_huc10_rollup_vw'])
    return remap_layer_ids(layerdefs, LAKEHOUSE_TO_LAYERID)


def _resolve_aoi_keys(log: Logger) -> tuple[str, str, str] | None:
    """Resolve the report AOI view keys, or ``None`` when the local geometry override is requested.

    The report runner always supplies ``REPORTS_STAGE``/``USER_ID``/``REPORT_ID``, so the view is
    the default. ``IGO_AOI_SOURCE=local_simplified`` is an explicit developer override for local
    runs against example AOI files that are not report inputs in S3.
    """
    if os.getenv("IGO_AOI_SOURCE", "").strip().lower() == "local_simplified":
        log.info("IGO_AOI_SOURCE=local_simplified: embedding the local AOI geometry instead of reading the report input view")
        return None
    aoi_keys = resolve_reports_aoi_keys()
    log.info(f"Reading AOI from {REPORTS_AOI_VIEW} for reports_stage={aoi_keys[0]} user_id={aoi_keys[1]} report_id={aoi_keys[2]}")
    return aoi_keys


def _query_raw_rme_data(query_gdf: gpd.GeoDataFrame | None, output_path: Path, aoi_keys: tuple[str, str, str] | None = None) -> None:
    """Run the raw_rme AOI query and stage parquet output.

    When ``aoi_keys`` is supplied the AOI comes from the report input view; otherwise the local
    (possibly simplified) geometry is embedded in the query.
    """
    fields_we_need = (
        "ST_AsBinary(ST_POINT(longitude, latitude)) AS geom, "
        "dep.name AS source_project_name, dep.created_on_date AS source_project_created_on, "
        "rme_version, rme_version_int, rme_date_created_ts, level_path, seg_distance, centerline_length, segment_area, fcode, longitude, latitude, ownership, state, county, drainage_area, watershed_id, stream_name, "
        "stream_order, headwater, stream_length, waterbody_type, waterbody_extent, ecoregion3, ecoregion4, elevation, geology, huc12, prim_channel_gradient, valleybottom_gradient, rel_flow_length, confluences, diffluences, "
        "tributaries, tribs_per_km, planform_sinuosity, lowlying_area, elevated_area, channel_area, floodplain_area, integrated_width, active_channel_ratio, low_lying_ratio, elevated_ratio, floodplain_ratio, acres_vb_per_mile, "
        "hect_vb_per_km, channel_width, confinement_ratio, constriction_ratio, confining_margins, constricting_margins, lf_evt, lf_bps, lf_agriculture_prop, lf_agriculture, lf_conifer_prop, lf_conifer, lf_conifer_hardwood_prop, "
        "lf_conifer_hardwood, lf_developed_prop, lf_developed, lf_exotic_herbaceous_prop, lf_exotic_herbaceous, lf_exotic_tree_shrub_prop, lf_exotic_tree_shrub, lf_grassland_prop, lf_grassland, lf_hardwood_prop, lf_hardwood, "
        "lf_riparian_prop, lf_riparian, lf_shrubland_prop, lf_shrubland, lf_sparsely_vegetated_prop, lf_sparsely_vegetated, lf_hist_conifer_prop, lf_hist_conifer, lf_hist_conifer_hardwood_prop, lf_hist_conifer_hardwood, "
        "lf_hist_grassland_prop, lf_hist_grassland, lf_hist_hardwood_prop, lf_hist_hardwood, lf_hist_hardwood_conifer_prop, lf_hist_hardwood_conifer, lf_hist_peatland_forest_prop, lf_hist_peatland_forest, "
        "lf_hist_peatland_nonforest_prop, lf_hist_peatland_nonforest, lf_hist_riparian_prop, lf_hist_riparian, lf_hist_savanna_prop, lf_hist_savanna, lf_hist_shrubland_prop, lf_hist_shrubland, lf_hist_sparsely_vegetated_prop, "
        "lf_hist_sparsely_vegetated, ex_riparian, hist_riparian, prop_riparian, hist_prop_riparian, riparian_veg_departure, ag_conversion, develop, grass_shrub_conversion, conifer_encroachment, invasive_conversion, riparian_condition, "
        "qlow, q2, splow, sphigh, road_len, road_dens, rail_len, rail_dens, land_use_intens, road_dist, rail_dist, div_dist, canal_dist, infra_dist, fldpln_access, access_fldpln_extent, brat_capacity, brat_hist_capacity, brat_risk, "
        "brat_opportunity, brat_limitation, brat_complex_size, brat_hist_complex_size, dam_setting, rme_project_id"
    )
    query_str = f"SELECT {fields_we_need} FROM input_geom, raw_rme_pq2 LEFT JOIN default.data_exchange_projects dep ON raw_rme_pq2.rme_project_id = dep.project_id WHERE {{prefilter_condition}} AND {{intersects_condition}}"
    if aoi_keys:
        aoi_query_to_local_parquet_from_view(
            query_str,
            'ST_GeomFromBinary(dgo_geom)',
            'dgo_geom_bbox',
            output_path,
            reports_stage=aoi_keys[0],
            user_id=aoi_keys[1],
            report_id=aoi_keys[2],
            aoi_gdf=query_gdf,
            querylabel="igo_raw_rme",
        )
    else:
        aoi_query_to_local_parquet(query_str, 'ST_GeomFromBinary(dgo_geom)', 'dgo_geom_bbox', query_gdf, output_path, querylabel="igo_raw_rme")


def _query_huc10_data(query_gdf: gpd.GeoDataFrame | None, output_path: Path, aoi_keys: tuple[str, str, str] | None = None) -> None:
    """Run HUC10 AOI query and stage one row per HUC10 with latest source project info.

    When ``aoi_keys`` is supplied the AOI comes from the report input view; otherwise the local
    (possibly simplified) geometry is embedded in the query.
    """
    # NOTE: `with input_geom as (...)` will be prepended to this querystring
    query_str = """
SELECT
    huc10,
    huc_name,
    hutype,
    hutype_definition,
    humod,
    states,
    source_rme_project_count,
    rme_project_id,
    source_project_name,
    source_project_created_on,
    source_project_updated_on,
    source_project_url,
    project_type_id,
    model_version,
    model_version_int,
    centerline_length_km,
    segment_area_km2,
    area_per_length_ha_per_km,
    historic_brat_capacity_per_km,
    brat_capacity_per_km,
    avg_land_use_intens,
    prop_dev_or_ag,
    prop_fragmented,
    geometry as geom
FROM input_geom,
    rs_rpt.rme_huc10_rollup_vw
WHERE {prefilter_condition} AND {intersects_condition}
"""
    if aoi_keys:
        aoi_query_to_local_parquet_from_view(
            query_str,
            'ST_GeomFromBinary(geometry)',
            'geometry_bbox',
            output_path,
            reports_stage=aoi_keys[0],
            user_id=aoi_keys[1],
            report_id=aoi_keys[2],
            aoi_gdf=query_gdf,
            querylabel="igo_huc10",
        )
    else:
        aoi_query_to_local_parquet(
            query_str,
            'ST_GeomFromBinary(geometry)',
            'geometry_bbox',
            query_gdf,
            output_path,
            querylabel="igo_huc10",
        )


def generate_igo_report(
    project_dir: Path,
    project_name: str,
    aoi_gdf: gpd.GeoDataFrame,
    huc10_gdf: gpd.GeoDataFrame,
    parquet_source: Path,
    layerdefs: pd.DataFrame,
    source_project_list_df: pd.DataFrame,
    unit_system: str = 'SI',
    include_pdf: bool = False,
):
    """Generate interactive HTML, static HTML, and PDF summaries for the IGO package."""
    log = Logger('IGO report')

    define_fields(unit_system=unit_system, field_meta_df=layerdefs)
    report_df = load_igo_report_data(parquet_source)

    card_summary = compute_summary_statistics(report_df, aoi_gdf, unit_system=unit_system)
    flow_summary = report_df.flow_summary
    summary_cards = build_summary_metric_cards(card_summary)
    figures = build_igo_figures(aoi_gdf, huc10_gdf, flow_summary)

    source_projects_df = build_source_project_table(report_df, source_project_list_df=source_project_list_df)

    html_source_table = source_projects_df.copy()
    if not html_source_table.empty and 'project_url' in html_source_table.columns:
        html_source_table['project_name'] = html_source_table.apply(
            lambda row: f'<a href="{row["project_url"]}" target="_blank" rel="noopener">{row["project_name"]} <span class="material-icons" aria-hidden="true" style="font-size:1rem;vertical-align:text-bottom;">open_in_new</span></a>',
            axis=1,
        )
        html_source_table = html_source_table.drop(columns=['project_url', 'source_rme_project'])

    html_row_limit = 5
    html_source_table = html_source_table.head(html_row_limit)

    html_source_table = html_source_table.rename(
        columns={
            'huc10_code': 'HUC10 code',
            'project_name': 'Project name and link to Data Exchange',
            'project_version_or_date': 'Project version or date',
            'dgo_count': 'DGO count',
            'dgo_percent': 'DGO share (%)',
            'citation': 'Citation',
        }
    )

    tables = {
        'source_projects': render_table(
            html_source_table,
            escape=False,  # open_project column carries a pre-rendered <a> link
            use_friendly=False,  # column names are already display-ready
            include_units=False,
            empty_message='No contributing source projects were found in the AOI dataset.',
        )
    }
    source_project_count = len(source_projects_df)
    if source_project_count <= html_row_limit:
        footer_message = f'Showing all {source_project_count} source projects.'
    else:
        footer_message = f'Showing first {html_row_limit} out of {source_project_count} source projects.'

    huc10_hucs = set(huc10_gdf['huc10'].unique())
    source_project_hucs = set(source_projects_df['huc10_code'].unique())
    caption_parts = [footer_message]
    if source_project_hucs != huc10_hucs:
        caption_parts.append('The watersheds projects may differ from HUC10 watersheds selected because DGOs can cross HUC10 boundaries.')
    caption_parts.append('Full list of projects available in <code>source_projects.csv</code> included as part of the package.')
    messages = {'source_projects_caption': ' '.join(caption_parts)}

    report = RSReport(
        report_name=project_name,
        report_type='Custom Riverscapes Metrics Dataset',
        report_dir=project_dir,
        report_version=report_version,
        body_template_path=str(Path(__file__).resolve().parent / 'templates' / 'body.html'),
        css_paths=[str(Path(__file__).resolve().parent / 'templates' / 'report.css')],
    )

    for name, fig in figures.items():
        report.add_figure(name, fig)

    report.add_html_elements('summary_cards', summary_cards)
    report.add_html_elements('tables', tables)
    report.add_html_elements('messages', messages)

    interactive_path = report.render(fig_mode='interactive', suffix='')
    static_path = None
    pdf_path = None
    if include_pdf:
        static_path = report.render(fig_mode='svg', suffix='_static')
        pdf_path = make_pdf_from_html(static_path)

    log.info(f'Interactive report written to {interactive_path}')
    if static_path:
        log.info(f'Static report written to {static_path}')
    if pdf_path:
        log.info(f'PDF report written to {pdf_path}')


def get_and_process_aoi(
    path_to_shape: Path,
    spatialite_path,
    project_dir: Path,
    project_name: str,
    log_path: Path,
    parquet_override: Path | None = None,
    keep_parquet: bool = False,
    unit_system: str = 'SI',
    include_pdf: bool = False,
):
    """Get and process AOI orchestrator

    Args:
        path_to_shape (Path): Path to the AOI shapefile.
        spatialite_path (str): Path to the mod_spatialite library.
        project_dir (Path): Directory for the project.
        project_name (str): Name of the project.
        log_path (str): Path to the log file.
        parquet_override (Path or None): for running multiple times in development/test can supply path to staged data and skip Athena queries (expects raw_rme/ and huc10/ subfolders)
        keep_parquet (bool, default False): keep parquet files, e.g. for debugging purposes

    Raises:
        ValueError: If no valid S3 path is returned from Athena query.
    """
    log = Logger('Get and Process AOI orchestrator')
    log.info("Report orchestration begun")
    aoi_gdf = gpd.read_file(path_to_shape)

    staging_root = Path(parquet_override) if parquet_override else project_dir / "pq"
    raw_rme_parquet_source = staging_root / "raw_rme"
    huc10_parquet_source = staging_root / "huc10"
    metadata_cache_path = staging_root / "registry_field_meta.parquet"

    if parquet_override:
        if not staging_root.exists():
            raise FileNotFoundError(f"Parquet path '{staging_root}' does not exist")
        if not raw_rme_parquet_source.exists():
            raise FileNotFoundError(f"Missing required raw_rme staged data at '{raw_rme_parquet_source}'")
        if not huc10_parquet_source.exists():
            raise FileNotFoundError(f"Missing required huc10 staged data at '{huc10_parquet_source}'")
        log.info(f"Using supplied staged Athena data files at {staging_root}")
        if metadata_cache_path.exists():
            log.info(f"Loading metadata cache from {metadata_cache_path}")
            layerdefs = load_meta_from_file(metadata_cache_path)
        else:
            log.warning(f"No metadata cache found at {metadata_cache_path}; fetching metadata from Athena")
            layerdefs = _fetch_layerdefs()
    else:
        safe_makedirs(str(staging_root))
        safe_makedirs(str(raw_rme_parquet_source))
        safe_makedirs(str(huc10_parquet_source))
        aoi_keys = _resolve_aoi_keys(log)
        query_gdf = None
        if aoi_keys is None:
            # Local developer override: embed the (possibly simplified) AOI geometry in the query.
            query_gdf, simplification_results = prepare_gdf_for_athena(aoi_gdf)
            if not simplification_results.success:
                raise ValueError("Unable to simplify input geometry sufficiently to insert into Athena query")
            if simplification_results.simplified:
                log.warning(
                    f"""Input polygon was simplified using tolerance of {simplification_results.tolerance_m} metres for the purpose of intersecting with DGO geometries in the database. 
                    If you require a higher precision extract, please contact support@riverscapes.freshdesk.com."""
                )
        else:
            query_gdf = aoi_gdf
        log.info(f"Running AOI queries and writing staged Parquet output under {staging_root}")
        with ThreadPoolExecutor(max_workers=3) as executor:
            layerdefs_future = executor.submit(_fetch_layerdefs)
            raw_rme_future = executor.submit(_query_raw_rme_data, query_gdf, raw_rme_parquet_source, aoi_keys)
            huc10_future = executor.submit(_query_huc10_data, query_gdf, huc10_parquet_source, aoi_keys)
            raw_rme_future.result()
            huc10_future.result()
            layerdefs = layerdefs_future.result()
        save_meta_to_file(layerdefs, metadata_cache_path)

    # Retrieve table definitions
    igo_table_defs = get_igo_table_defs(layerdefs[layerdefs["lakehouse_ref"] == 'default.raw_rme_pq2'])
    huc10_table_defs = get_huc10_table_defs(layerdefs[layerdefs["lakehouse_ref"] == 'rs_rpt.rme_huc10_rollup_vw'])
    table_defs = pd.concat([igo_table_defs, huc10_table_defs], ignore_index=True)
    # NOTE: only columns found in `table_defs` will be added, regardless of what is selected from Athena (in this case raw_rme_pq2);
    gpkg_path, source_projects_df = create_gpkg_igos_from_parquet(
        project_dir,
        spatialite_path,
        raw_rme_parquet_source,
        huc10_parquet_source,
        aoi_gdf,
        table_defs,
    )
    huc10_gdf = gpd.read_file(gpkg_path, layer="huc10")
    create_igos_project(project_dir, project_name, gpkg_path, log_path, aoi_gdf)
    # column_meta
    field_metadata_to_file(project_dir / 'column_metadata.csv', table_defs)
    generate_readme(project_dir)
    generate_igo_report(
        project_dir,
        project_name,
        aoi_gdf,
        huc10_gdf,
        raw_rme_parquet_source,
        layerdefs,
        source_project_list_df=source_projects_df,
        unit_system=unit_system,
        include_pdf=include_pdf,
    )

    if not parquet_override and not keep_parquet:
        try:
            if staging_root.exists():
                shutil.rmtree(staging_root)
                log.info(f"Deleted Parquet staging folder {staging_root}")
        except Exception as cleanup_err:
            log.warning(f"Failed to delete Parquet folder {staging_root}: {cleanup_err}")

    log.info(f'IGO project created successfully in {project_dir}.')


def main():
    """
    main rpt-igo-project routine
    get an AOI geometry and query athena for data within
    """
    parser = argparse.ArgumentParser()
    parser.add_argument('spatialite_path', help='Path to the mod_spatialite library', type=str)
    parser.add_argument('output_path', help='Nonexistent folder to store the outputs (will be created)', type=Path)
    parser.add_argument('path_to_shape', help='path to the geojson that is the aoi to process', type=Path)
    parser.add_argument('project_name', help='name for the new project')
    parser.add_argument(
        '--use-parquet',
        dest='parquet_path',
        type=Path,
        default=None,
        help='Use an existing staged Parquet directory (expects raw_rme/ and huc10/ subfolders) instead of running Athena AOI queries',
    )
    parser.add_argument(
        '--keep-parquet',
        action='store_true',
        help='Keep the downloaded AOI Parquet files instead of deleting the pq folder',
    )
    parser.add_argument(
        '--include_pdf',
        help='Include a PDF version of the report',
        action='store_true',
        default=False,
    )
    parser.add_argument('--unit_system', help='Unit system to use for summary only: SI or imperial', type=str, default='SI')
    # NOTE: IF WE CHANGE THESE VALUES PLEASE UPDATE ./launch.py

    args = dotenv.parse_args_env(parser)

    # Set up some reasonable folders to store things
    output_path = Path(args.output_path)
    safe_makedirs(str(output_path))

    log = Logger('Setup')
    log_path = output_path / 'report.log'
    log.setup(log_path=log_path, log_level=logging.DEBUG)  # NOTE in future, parameterize level and reduce log size in prod
    log.title('rpt-igo-project')
    log.info(f"Version: {report_version}")

    try:
        get_and_process_aoi(
            args.path_to_shape,
            args.spatialite_path,
            output_path,
            args.project_name,
            log_path,
            parquet_override=args.parquet_path,
            keep_parquet=args.keep_parquet,
            unit_system=args.unit_system,
            include_pdf=args.include_pdf,
        )
        # print(path_to_results)
        print("done")
        sys.exit(0)

    except Exception as e:
        log.error(e)
        traceback.print_exc(file=sys.stdout)
        sys.exit(1)


if __name__ == '__main__':
    main()
