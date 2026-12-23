# GCP Batch ELT Data Analytics Pipeline (Olist E-Commerce)

Production-style **Local Docker Batch ELT** pipeline built with the **`olistbr/brazilian-ecommerce`** Kaggle dataset via `kagglehub`.

```text
Kaggle (olistbr/brazilian-ecommerce via kagglehub)
  └─> GCS (mock_source/ Parquet)
        └─> Mock API (FastAPI in Docker, @lru_cache)
              └─> Apache Airflow (Docker, LocalExecutor)
                    └─> GCS (raw/ Parquet)
                          └─> BigQuery (Daily Partitioned)
                                └─> dbt Core (staging -> marts)
                                      └─> Looker Studio
```

See [docs/architecture.md](docs/architecture.md) for the full design rationale, `mock_source/` vs `raw/` separation, data grain guarantees, and idempotency mechanics.

---

## Repository Structure

```text
.
├── .github/workflows/
│   ├── ci.yml                  # Ruff, SQLFluff, dbt parse/compile (mock profile)
│   └── docker-check.yml        # docker compose config & mock_api image build check
├── airflow/
│   ├── Dockerfile              # apache/airflow + GCP providers + dbt-bigquery
│   └── dags/
│       └── orders_daily_elt.py # Daily idempotent ELT DAG
├── dbt_project/
│   ├── dbt_project.yml
│   ├── packages.yml
│   ├── profiles.yml.example
│   ├── models/
│   │   ├── staging/            # sources.yml, stg_orders.sql, schema.yml
│   │   └── marts/              # fct_orders.sql, dim_customers.sql, schema.yml
│   └── tests/                  # Singular SQL data quality tests
├── docs/
│   └── architecture.md
├── mock_api/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── main.py             # GET /v1/orders?target_date=YYYY-MM-DD&page=1&page_size=200
│       └── gcs_reader.py       # Read-only GCS Parquet reader with @lru_cache
├── scripts/
│   └── partition_to_gcs.py     # One-time kagglehub -> GCS mock_source/ partitioner
├── secrets/                    # Place GCP service account JSON here (gitignored)
├── .env.example
├── .gitignore
└── docker-compose.yml
```

---

## Prerequisites

- **Docker Desktop** (with Compose v2)
- **Python 3.11+** (to run the one-time `scripts/partition_to_gcs.py` script locally)
- **Google Cloud Project** with:
  - A GCS bucket (e.g., `my-olist-elt-bucket`)
  - BigQuery datasets: `olist_raw`, `olist_staging`, `olist_marts`
  - A Service Account with:
    - `roles/storage.objectAdmin` (scoped to your bucket)
    - `roles/bigquery.dataEditor` & `roles/bigquery.jobUser`
- **Kaggle access** (optional if public download works via `kagglehub`; otherwise configure `~/.kaggle/kaggle.json`)

---

## Quickstart

### 1. Configure Environment & Secrets

```bash
cp .env.example .env
cp dbt_project/profiles.yml.example dbt_project/profiles.yml
```

1. Download your GCP Service Account JSON key and save it to:
   ```text
   secrets/gcp-sa-key.json
   ```
   > **Note:** `secrets/*` (except `.gitkeep`), `*.json`, `.env`, and `dbt_project/profiles.yml` are all excluded by `.gitignore`.
2. Update `.env` with your `GCP_PROJECT_ID` and `GCS_BUCKET_NAME`.

### 2. One-Time Step: Partition Kaggle Dataset to GCS `mock_source/`

Install local dependencies and run the partitioner:

```bash
pip install kagglehub pandas pyarrow google-cloud-storage
export GOOGLE_APPLICATION_CREDENTIALS=./secrets/gcp-sa-key.json

# Dry-run validation first (verifies 1-row-per-order_id grain)
python scripts/partition_to_gcs.py --dry-run --start-date 2017-10-01 --end-date 2017-10-07

# Upload partitions to GCS mock_source/
python scripts/partition_to_gcs.py \
  --bucket "$GCS_BUCKET_NAME" \
  --start-date 2017-10-01 \
  --end-date 2017-10-31
```

On Windows PowerShell:
```powershell
$env:GOOGLE_APPLICATION_CREDENTIALS="./secrets/gcp-sa-key.json"
python scripts/partition_to_gcs.py --bucket "<your-bucket>" --start-date 2017-10-01 --end-date 2017-10-31
```

*(Omit `--start-date` and `--end-date` to upload the full Olist history from ~2016-09 to 2018-10.)*

### 3. Start Local Docker Stack

```bash
docker compose up --build -d
```

Services started:
- **Mock API (FastAPI):** http://localhost:8000/docs
- **Airflow Web UI:** http://localhost:8080 (default login: `admin` / `admin`)

Verify the Mock API responds:
```bash
curl "http://localhost:8000/health"
curl "http://localhost:8000/v1/orders?target_date=2017-10-02&page=1&page_size=5"
```

### 4. Run Backfill via Airflow CLI

Unpause the DAG and backfill any date range deterministically:

```bash
docker compose exec airflow-webserver airflow dags unpause orders_daily_elt

docker compose exec airflow-webserver airflow dags backfill orders_daily_elt \
  --start-date 2017-10-01 \
  --end-date 2017-10-07
```

Each day runs:
1. `extract_orders_to_gcs_raw` -> writes `gs://<bucket>/raw/orders/dt={{ ds }}/orders_{{ ds_nodash }}.parquet`
2. `load_gcs_raw_to_bigquery` -> loads `olist_raw.raw_orders${{ ds_nodash }}` (`WRITE_TRUNCATE`)
3. `dbt_run` -> updates `stg_orders`, `fct_orders` (`insert_overwrite`), `dim_customers`
4. `dbt_test` -> validates schema & singular SQL tests

---

## Looker Studio Connection Guide

1. Open [Looker Studio](https://lookerstudio.google.com/) and create a **Blank Report**.
2. Choose **BigQuery** as the data connector.
3. Select your `GCP_PROJECT_ID` -> dataset `olist_marts` -> tables `fct_orders` and `dim_customers`.
4. **Important:** `fct_orders` enforces `require_partition_filter = true`. Always include a **Date Range Control** mapped to `order_date` on your report pages to keep queries fast and free-tier friendly.
5. Recommended KPIs & charts:
   - **Total Revenue & Orders:** `SUM(order_total_value)`, `COUNT_DISTINCT(order_id)`
   - **On-Time vs Late Deliveries:** breakdown by `is_late_delivery`
   - **Revenue by State:** join `fct_orders` with `dim_customers` on `customer_unique_id` using `customer_state`
   - **Average Delivery Time (hours):** `AVG(delivery_hours)` for `order_status = 'delivered'`

---

## Local CI Checks (Optional)

```bash
# Python lint
ruff check mock_api airflow/dags scripts

# Validate docker compose config
docker compose config --quiet
```
