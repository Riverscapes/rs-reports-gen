# Changelog for IGO project building report

## Version 0

### Version 0.6.0 2026-12

* read the AOI geometry from the Athena view `rs_rpt.reports_user_input_geo_vw` instead of embedding a simplified geometry in the query, so complex AOIs are no longer simplified
* `IGO_AOI_SOURCE=local_simplified` keeps the previous local-geometry behaviour for development
* add DGO contribution metrics (count and percent of AOI DGOs) to the source projects table in the report
* include DGO contribution metrics in `source_projects.csv`

### Version 0.5.3 2026-12

* Fix bar-chart labels being cut off when a permanence slice is empty - GH issue #205

### Version 0.5.2 2026-12

* improvements to map in html report

### Version 0.5.1 2026-12

* add metadata for HUC10 layer

### Version 0.5.0 2026-11

* add HUC10 as another layer in GeoPackage
* add HUC10 AOI overlap area and AOI/HUC10 coverage percentages to the `huc10` layer

### Version 0.4.1 2026-08

* Allows report to be in user-selected unit system (SI or imperial)
* Extracts summaries from parquet files individually and only loading needed columns rather than loading the entire dataset into memory to compute summary statistics

### Version 0.4.0 2026-08

* Rebrand from **IGO Scraper** to **Custom Riverscapes Metrics Dataset**
* Adds a report with summary of area

### Version 0.3.3 2026-03-04

* Bug fix for geometry column problem. geom in the geopackage comes from the latitude and longitude

### Version 0.3.2

* Changes to metadata retrieval from Athena view `layer_definitions_latest` to support ver schema 0.8

### 0.3.1 2025-12-11

* use layer definitions data from Athena (which is populated by the `layer_definitions.json` in `data-exchange-script` where the scrape occurs)
* add metadata to the output geopackage for tables and views

### 0.2.0 2025-11-25

* downloading parquet not csv and using the raw_rme metadata from athena

### 0.1.3 2025-11-18

* Add input AOI to project - GH issue #101
* Change structure of the project.rs.xml to match business logic (which is also shifting)

### 0.1.2 2025-11-05

* [x] fix to project.rs.xml to be compliant - GH issue #94

### 0.1.1 In progress 2025 Oct 08

* [x] change to use new scrape of raw_rme that exports to parquet and includes project id
* [x] add projects from which it was scraped to readme

### 0.1.0

Version that works with staging.reports.riverscapes.net infrastructure.
