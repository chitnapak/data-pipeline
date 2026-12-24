# Pipeline Progress

Last updated: 2026-12-24

## Backfill: `orders_daily_elt`

Date range: **2016-09-04 through 2016-12-31 (inclusive)**

| Check | Status | Result |
|---|---|---|
| Extract orders to GCS raw | PASS | Successful for all 119 DAG dates |
| Load GCS raw to BigQuery | PASS | Successful for all 119 DAG dates |
| Run dbt models | PASS | Successful for all 119 DAG dates |
| Run dbt data tests | PASS | Successful for all 119 DAG dates |
| Airflow DAG runs | PASS | 119/119 runs succeeded; 476 tasks succeeded, 0 failed |

The completed window starts at 2016-09-04 and ends at 2016-12-31 inclusive.
The final DAG run for 2016-12-31 completed successfully.
The source API has no records on 2016-12-31, so its BigQuery partition is
empty. BigQuery contains 329 records across 15 active dates in the target
window; the latest active date found is 2016-12-23.

## Staging View Fix

Status: **Fixed and verified.**

- Removed the `target_date` filter from `stg_orders`.
- Rebuilt `olist_staging.stg_orders` as a view without a hard-coded run date.
- `stg_orders`, `raw_orders`, and `fct_orders` now each contain 329 rows across
  15 active dates in the target window.

## dbt Mart Rebuild

Status: **Verified.**

- Rebuilt `olist_marts.fct_orders` for the final target date.
- Rebuilt `olist_marts.dim_customers`.
- The latest BigQuery verification shows:
  - `raw_orders`: 329 rows across 15 active dates
  - `stg_orders`: 329 rows across 15 active dates
  - `fct_orders`: 329 rows across 15 active dates
  - `dim_customers`: 1,316 distinct customers

## Additional Backfill

Status: **Complete.**

- Preserve the completed 2016-09-04 to 2016-12-31 data.
- Add 2017-01-01 to 2018-10-17 inclusively.
- Default environment dates are set to the additional backfill window.
- Verified completed window: **2017-01-01 through 2018-10-17**.
- The full requested backfill window for the final data range is
  **2016-09-04 through 2018-10-17**.

## Looker Studio

Status: **Ready to connect; not yet verified in Looker Studio.**

- BigQuery project: the configured `GCP_PROJECT_ID`
- Dataset: `olist_marts`
- Tables: `fct_orders` and `dim_customers`
- Add a date range control using `fct_orders.order_date`; `fct_orders` requires
  a partition filter.
- The initial backfill covered 2016-09-04 through 2016-12-31.
- The additional backfill covers 2017-01-01 through 2018-10-17.
- The Google account used by Looker Studio needs permission to read the
  BigQuery tables and run BigQuery jobs.

## `plan-validator` Skill

The repository's `plan-validator` is a **pre-execution architecture and
repository checklist**, not a runtime test. It applies before creating or
modifying source files, or before major architectural refactors. This progress
update records an already-completed backfill and does not change source files,
so the skill's five-pillar review was not required or re-run here.

The successful dbt tests confirm the data-test run for this backfill; they do
not, by themselves, certify every architecture, security, cost, and repository
completeness item in the skill.

## Follow-up

- [x] Complete and verify the 2016-09-04 to 2016-12-31 backfill.
- [x] Complete and verify the 2017-01-01 to 2018-10-17 additional backfill.
