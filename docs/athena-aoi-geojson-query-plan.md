# Athena AOI-from-GeoJSON Query Plan

Last updated: 2026-12-17

## Goal

Replace AOI-in-SQL (WKB embedded string + local simplification) with AOI geometry read from Athena view `rs_rpt.reports_user_input_geo_vw`, so AOI filtering is accurate for complex geometries and does not depend on query-size simplification.

## Context and constraints

- Input files already exist in S3 as `.../USERS/INPUTS/<USER_ID>/REPORTS/<REPORT_ID>/input.geojson`.
- separate buckets for production and staging report front end interface 
- Input files are pruned from S3 after ~7 days.
- Runtime must provide `USER_ID`, `REPORT_ID`, and `REPORTS_STAGE` for AOI view lookups.
- We want to avoid hardcoding bucket names in code.
- We do **not** want report code to require S3 write permissions although this could be an option for local developer testing
- This pattern should be reusable across reports; the IGO report is just the first test case

## Primary Athena interface

- `rs_rpt.reports_user_input_geo_vw`

Expected columns used by reports:

- `reports_stage`
- `user_id`
- `report_id`
- `input_geojson_path`
- `geom_wkb` (WKB; consumed as geometry in report SQL with `ST_GeomFromBinary(...)`)
- `bbox_xmin`, `bbox_ymin`, `bbox_xmax`, `bbox_ymax`

## Backing tables (reference/background)

**THESE MAY CHANGE** - MR is going to set up new database with AWS SDK, so we will not query the reports buckets directly from rs_raw. 

- `rs_raw.reports_stg_user_input_geojson`
- `rs_raw.reports_prod_user_input_geojson`

These raw tables expose a single text column (`raw_line`) over S3 GeoJSON files and are used internally by the view.

## Path-filter strategy (view internals)

Use hidden system column `"$path"` with a suffix match:

- Pattern: `'%/USERS/INPUTS/{USER_ID}/REPORTS/{REPORT_ID}/input.geojson'`

This mirrors the `runReport` ID contract and avoids bucket coupling in application code. Reports query by ids/stage; only the view logic touches `"$path"`.

## AOI SQL shape (supports Feature and FeatureCollection)

Use a CTE that:

1. Filters rows by `"$path" LIKE ...`.
2. Parses top-level `Feature` geometry.
3. Parses `FeatureCollection.features[*].geometry`.
4. Converts to geometry (`to_geometry(from_geojson_geometry(...))`).
5. Unions all parts via `geometry_union_agg`.

Result in the view: one AOI row per `reports_stage` + `user_id` + `report_id`.

## Implementation strategy (build reusable utility first)

Implement common Athena AOI helpers in shared utility code first, then integrate them into IGO. This keeps report-specific code small and makes rollout to other reports straightforward.

### A. Shared utility additions (`src/util/athena/athena.py`)

Add reusable helpers (for all reports):

- `REPORTS_STAGE` validation/normalization (`STAGING` vs `PRODUCTION`).
- Query fragment builder that reads AOI from `rs_rpt.reports_user_input_geo_vw` by `reports_stage`, `user_id`, and `report_id`.
- Conversion helper for view `geom_wkb` -> geometry in consuming SQL.
- Query-preparation variant that uses AOI geometry/bbox from the view instead of embedded WKB.

### B. IGO integration (`src/reports/rpt_igo_project/main.py`)

- Default to AOI lookup from `rs_rpt.reports_user_input_geo_vw` in report runs.
- Require `REPORTS_STAGE`, `USER_ID`, and `REPORT_ID` for view-backed AOI lookup; fail fast if missing/invalid.
- Keep `local_simplified` only as an explicit local developer override, not as implicit fallback.
- Route both raw_rme and huc10 AOI queries through the new shared helper when using view-backed AOI lookup.

### C. Runner/env propagation

Current runner already exports/uses `USER_ID`, `REPORT_ID`, `REPORTS_STAGE`:

- `scripts/automation/fargate-report.sh`
- `src/api/runReport.py`

For POC, no runner change is required except optional explicit logging of selected AOI source mode.

### D. Local development

`rsxml.dotenv.parse_args_env` only substitutes `{env:VAR}` placeholders in argparse defaults; it does
**not** populate `os.environ`. So `.env` reaches the report only when the process environment is set
for it:

- VS Code launch configs (`.vscode/launch.json`) use `envFile: ${workspaceFolder}/.env`, so the
  Report Launcher and the download/upload configs do populate the environment.
- A bare `uv run python -m reports.rpt_igo_project.main ...` from a terminal does not read `.env`.

To run locally against the view, set `REPORTS_STAGE`, `USER_ID`, and `REPORT_ID` in the process
environment (or use a VS Code launch config). To run locally against a local example AOI file
instead, set `IGO_AOI_SOURCE=local_simplified`.

## Rollout plan

## Phase 1 — POC (IGO only)

Deliverables:

- Shared helper(s) for view-backed AOI lookup and `REPORTS_STAGE` validation.
- IGO wiring with view-backed AOI as default behavior.
- Logging of:
  - selected AOI source mode
  - selected AOI view
  - `reports_stage/user_id/report_id` lookup keys

POC acceptance criteria:

- [x] IGO runs end-to-end in staging.
- [x] No AOI simplification warning in table-backed mode.
- [x] HUC10 output no longer includes rows where overlap is artifactually introduced by simplification.

## Phase 2 — Testing hardening

Unit tests:

- `REPORTS_STAGE` normalization
- AOI view lookup SQL builder for `reports_stage/user_id/report_id`
- `geom_wkb` conversion SQL path
- fail-fast behavior when required env vars are missing/invalid for view-backed lookup

Integration/smoke:

- one `Feature` input
- one `FeatureCollection` input
- one complex AOI previously requiring simplification
- negative case: missing row/path -> clear error

Operational checks:

- Athena query bytes remain comfortably under limit (no embedded AOI hex)
- query performance and scan-size compared against legacy path

## Phase 3 — Production enablement

- Keep view-backed AOI lookup as default in code.
- Enable in staging first, then production.
- Keep `local_simplified` as explicit local/dev override only.
- After confidence window, remove or gate legacy simplification path in production paths.

## Phase 4 — Cross-report generalization

Adopt same helper in other AOI-driven reports by replacing AOI query prep only, leaving report-specific SQL unchanged.

Candidate targets:

- reports already using `aoi_query_to_*` helper patterns.

## Transitional behavior note

Local overlap recomputation in IGO is currently useful as a validation backstop during rollout. Long term, once table-backed AOI querying is trusted and verified, we can decide whether to retain this as a permanent safety check or simplify the pipeline.

## Risks and mitigations

- Mixed GeoJSON root types -> handled by dual-branch SQL.
- View schema constraints in Glue/Hive prevent `geometry` as persisted view type -> keep `geom_wkb` in view and convert in consuming SQL.
- Bad/malformed geometry rows -> `try(...)` diagnostics during testing; fail clearly in production path.
- Athena function availability differences (`geometry_union_agg` vs alternatives) -> keep function use centralized in one helper.
- Silent fallback hiding problems -> avoid implicit fallback; log explicit AOI source selection.

## Retention impact on optimization

Because input objects are pruned after ~7 days, query volume and table cardinality remain bounded. This lowers pressure for heavy optimization (complex partitioning/index-like strategies) in the POC and early production rollout; correctness and clear failure behavior should be prioritized first.

## Open decisions

1. Should missing AOI row in Athena be hard-fail in all environments, or allow explicit dev-only override?
2. How long should explicit `local_simplified` override remain before deprecation?
3. Should we add a temporary env override to force legacy mode for incident response?

## Tracking checklist

- [x] Add shared AOI-from-GeoJSON Athena helper(s)
- [x] Integrate AOI lookup from `rs_rpt.reports_user_input_geo_vw`
- [x] Set view-backed AOI lookup as IGO default
- [x] Wire raw_rme query path
- [x] Wire huc10 query path
- [x] Add targeted unit tests
- [ ] Add/adjust smoke test scenario for FeatureCollection AOI
- [x] Add changelog entries for IGO and utility change
- [ ] Staging validation run
- [ ] Production rollout
- [ ] Cross-report adoption plan
