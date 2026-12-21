# About this project

This project generates a Riverscapes Project of type `igos` by scraping raw_rme for a supplied area of interest. It's not really a 'report' _per se_.

The output GeoPackage now includes an additional `huc10` polygon layer generated from `default.wbdhu10_cleaned` for the AOI, including joined latest-source-project attributes, per-HUC10 source-project counts, AOI overlap area, and AOI/HUC10 coverage percentages.

The HTML report map now renders those HUC10 polygons as a choropleth using `pct_huc10_covered_by_aoi` (0-100), with the AOI outline overlaid for reference.

The report summary panel is rendered as enhanced text-first metric cards (no icons), emphasizing headline values with short context notes.
