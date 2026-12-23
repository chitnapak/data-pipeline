# Architecture & Design

## End-to-End Pipeline Flow

```mermaid
flowchart LR
    K["Kaggle Dataset<br/>(olistbr/brazilian-ecommerce<br/>via kagglehub)"] -->|scripts/partition_to_gcs.py<br/>One-time load| MS["GCS: mock_source/<br/>orders/dt=YYYY-MM-DD/*.parquet"]
    MS -->|Read-only + @lru_cache| API["Mock API (FastAPI)<br/>Docker :8000"]
    API -->|GET /v1/orders<br/>deterministic pagination| AF["Apache Airflow (Docker)<br/>orders_daily_elt DAG"]
    AF -->|WRITE Parquet<br/>dt=ds/orders_ds_nodash.parquet| RAW["GCS: raw/<br/>orders/dt=YYYY-MM-DD/*.parquet"]
    RAW -->|GCSToBigQueryOperator<br/>$YYYYMMDD + WRITE_TRUNCATE| BQ["BigQuery Raw<br/>olist_raw.raw_orders"]
    BQ -->|dbt run + dbt test| STG["dbt Staging<br/>stg_orders (view)"]
    STG --> MARTS["dbt Marts<br/>fct_orders (incremental)<br/>dim_customers (table)"]
    MARTS --> LS["Looker Studio<br/>Analytics Dashboard"]
```

## Why `mock_source/` vs `raw/`?

Keeping two distinct prefixes inside GCS mirrors a real production architecture:

| Zone | GCS Path Pattern | Owner | Purpose |
|------|------------------|-------|---------|
| **`mock_source/`** | `mock_source/orders/dt=YYYY-MM-DD/orders_YYYYMMDD.parquet` | Upstream simulator (`partition_to_gcs.py` -> read-only by Mock API) | Represents the external transactional database/API backend. Airflow **never** reads from this prefix directly. |
| **`raw/`** | `raw/orders/dt=YYYY-MM-DD/orders_YYYYMMDD.parquet` | Apache Airflow (`orders_daily_elt` DAG) | Immutable daily landing zone captured from the API. Re-running a logical date overwrites the exact same object cleanly. |

## Olist Data Grain Preservation (1-Row-Per-`order_id`)

In the raw `olistbr/brazilian-ecommerce` dataset:
- `olist_orders_dataset.csv` has **1 row per `order_id`**.
- `olist_order_items_dataset.csv` has **1 row per line item** (multiple rows per `order_id`).
- `olist_order_payments_dataset.csv` has **1 row per payment record** (multiple rows per `order_id`).
- `olist_customers_dataset.csv` has **1 row per `customer_id`** (many-to-one with `customer_unique_id`).

To avoid join fan-out and double-counted revenue, `scripts/partition_to_gcs.py`:
1. Aggregates `olist_order_items_dataset.csv` to `order_id` (`item_count`, `items_price_total`, `freight_total`, `order_total_value`).
2. Aggregates `olist_order_payments_dataset.csv` to `order_id` (`payment_total_value`, `payment_installments_max`).
3. Left-joins both pre-aggregated tables and `olist_customers_dataset.csv` onto `olist_orders_dataset.csv`.
4. Asserts `len(df) == df["order_id"].nunique(dropna=False)` before emitting any Parquet partition.

## Idempotency & Backfill Safety

Every stage can be safely retried or backfilled for any historical date `YYYY-MM-DD` without producing duplicates:

1. **Deterministic API Pagination:** `mock_api/app/gcs_reader.py` sorts each daily partition by `order_id` before slicing pages (`page`, `page_size`), so repeated fetches return identical page boundaries.
2. **Logical Date Partitioning (`{{ ds }}`):** Airflow never uses wall-clock time (`datetime.now()` / `CURRENT_DATE()`) to choose which data to extract or load.
3. **GCS `raw/` Overwrite:** Each run writes to `raw/orders/dt={{ ds }}/orders_{{ ds_nodash }}.parquet`, deterministically replacing the prior attempt for that date.
4. **BigQuery Partition Decorator:** `GCSToBigQueryOperator` targets `olist_raw.raw_orders${{ ds_nodash }}` with `write_disposition="WRITE_TRUNCATE"`, replacing only that single day's partition.
5. **dbt Staging Deduplication:** `stg_orders.sql` uses `QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ingested_at DESC, order_purchase_ts_utc DESC) = 1` as a defense-in-depth guarantee.
6. **dbt Incremental `insert_overwrite`:** `fct_orders.sql` overwrites only the `order_date = target_date` partition in BigQuery.

## Cost & Free-Tier Guardrails

- **Columnar Parquet (Snappy):** Minimizes GCS storage footprint and network egress between GCS, Mock API, Airflow, and BigQuery.
- **LRU Partition Cache:** `mock_api/app/gcs_reader.py` uses `@lru_cache(maxsize=32)` so multi-page API extraction reads each daily GCS object once instead of once per page.
- **BigQuery Partitioning & Clustering:** `raw_orders` and `fct_orders` are partitioned daily on `order_date` and clustered by `customer_unique_id, order_status`.
- **`require_partition_filter = true`:** Enabled on `fct_orders` to prevent accidental full-table scans from downstream BI queries.
- **Zero-Cost CI:** `.github/workflows/ci.yml` compiles and lints dbt using a mock profile without connecting to GCP.
