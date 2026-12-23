---
name: plan-validator
description: >-
  Pre-execution validation hook for the GCP Batch ELT Data Analytics Pipeline
  using the olistbr/brazilian-ecommerce Kaggle dataset via kagglehub. Verifies
  architecture alignment, data grain & idempotency safety, security & secrets
  hygiene, cost & free-tier guardrails, and repository completeness before any
  project source files are created or modified.
---

# Plan Validator (Pre-Execution Skill Hook)

Use this skill as a **mandatory gate** before scaffolding, generating, or
modifying any source files in the `gcp-batch-elt-pipeline` repository.

## When to Activate

- Before Phase 1 scaffolding of the pipeline repository.
- Before any major architectural refactor affecting ingestion, data grain,
  storage, BigQuery partitioning, dbt models, or CI/CD workflows.

## Mandatory Validation Checklist

Every implementation plan MUST be audited against all 5 pillars below. A plan
passes ONLY when every item is explicitly satisfied (`PASS`). If any item is
`WARN` or `FAIL`, halt execution and resolve the gap in the plan first.

### 1. Architecture Alignment
- [ ] Flow strictly follows:
      `Kaggle (olistbr/brazilian-ecommerce via kagglehub) -> GCS (mock_source/ Parquet) -> Mock API (FastAPI in Docker) -> Apache Airflow (Docker) -> GCS (raw/ Parquet) -> BigQuery (Daily Partitioned) -> dbt Core (staging -> marts) -> Looker Studio`
- [ ] Separation of GCS zones is preserved:
      - `mock_source/` — read-only upstream data source owned by the Mock API (sliced once from `olistbr/brazilian-ecommerce` via `kagglehub`).
      - `raw/` — immutable landing zone written daily by Airflow.
- [ ] Airflow orchestrates Extract -> Upload -> BQ Load -> `dbt run` -> `dbt test` cleanly in a single daily DAG (`orders_daily_elt.py`).

### 2. Data Grain & Idempotency Safety
- [ ] `olist_orders_dataset.csv` is kept strictly at **1-row-per-`order_id` grain**:
      - `olist_order_items_dataset.csv` is aggregated by `order_id` (e.g., `item_count`, `items_price_total`, `freight_total`, `order_total_value`) **before** left-joining to orders.
      - Optional joins to `olist_customers_dataset.csv` (1:1 on `customer_id`) or aggregated `olist_order_payments_dataset.csv` preserve 1-row-per-`order_id`.
- [ ] Every extraction and load step uses Airflow logical dates (`{{ ds }}` / `{{ ds_nodash }}`) rather than `datetime.now()` or `CURRENT_DATE()`.
- [ ] Mock API pagination (`GET /v1/orders?target_date=YYYY-MM-DD&page=1&page_size=200`) is deterministic (explicit sort by `order_id` before slicing).
- [ ] GCS `raw/` upload writes to a deterministic date-partitioned path (`raw/orders/dt={{ ds }}/orders_{{ ds_nodash }}.parquet`) so re-runs overwrite the same object cleanly.
- [ ] BigQuery raw load targets the exact date partition decorator (`table$YYYYMMDD`) using `WRITE_TRUNCATE` disposition.
- [ ] dbt staging model (`stg_orders.sql`) deduplicates deterministically using `QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ...) = 1`.
- [ ] dbt mart fact table (`fct_orders.sql`) uses `materialized='incremental'` with `incremental_strategy='insert_overwrite'` on the daily `order_date` partition.

### 3. Security & Secrets Hygiene
- [ ] `.gitignore` explicitly excludes:
      - `secrets/` (except `secrets/.gitkeep`)
      - `*.json`
      - `.env`
      - `profiles.yml` (only `profiles.yml.example` is committed)
      - Local Kaggle caches & downloaded datasets (`.kaggle/`, `kaggle.json`, `*.cache`, `data/`)
- [ ] Zero hardcoded credentials, service account keys, Kaggle tokens, project IDs, or bucket names in source code, DAGs, Dockerfiles, or CI workflows.
- [ ] All runtime configuration is injected via environment variables (`.env` locally, GitHub Actions mock/env vars in CI).
- [ ] `secrets/` contains only `.gitkeep` in version control.

### 4. Cost & Free-Tier Guardrails
- [ ] Columnar **Parquet** format (snappy compression) is used for both `mock_source/` and `raw/` on GCS.
- [ ] Mock API `gcs_reader.py` implements `@lru_cache` (bounded size) to prevent repeated GCS object downloads across paginated requests for the same `target_date`.
- [ ] BigQuery raw and mart tables define `partition_by` (daily on date column) and `cluster_by` (high-cardinality filter/join keys).
- [ ] `require_partition_filter` is enabled on partitioned fact/raw tables where appropriate to prevent accidental full-table scans.
- [ ] CI workflows validate SQL/dbt using a mock profile without connecting to or incurring charges on GCP.

### 5. Repo Completeness
- [ ] `docker-compose.yml` defines local Apache Airflow + FastAPI `mock-api` services with healthchecks and clean networking.
- [ ] `scripts/partition_to_gcs.py` uses `kagglehub.dataset_download("olistbr/brazilian-ecommerce")`.
- [ ] CI workflows included:
      - `.github/workflows/ci.yml` (Ruff/Flake8, sqlfluff, `dbt parse`/`compile` with mock profile)
      - `.github/workflows/docker-check.yml` (`docker compose config` validation and `mock_api` build check)
- [ ] Unit/data tests included:
      - dbt schema tests (`not_null`, `unique`, `accepted_values`, `relationships`) and singular tests in `dbt_project/tests/`
- [ ] Documentation included:
      - `README.md` (quickstart, GCP setup, `kagglehub` partition step, backfill command, Looker Studio guide)
      - `docs/architecture.md` (`mock_source/` vs `raw/`, Olist grain preservation, idempotency & backfill design)

## Execution Gate

1. Record the validation result for each of the 5 pillars (`PASS` / `FAIL`) in a concise table.
2. Present the complete file-by-file implementation plan.
3. **STOP and wait for explicit user approval** before creating or editing any project source files.
