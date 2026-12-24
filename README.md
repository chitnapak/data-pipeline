# Olist Batch ELT Data Pipeline

**A local Docker-based ELT pipeline that loads Olist e-commerce orders from Kaggle into Google Cloud Storage and BigQuery, transforms them with dbt, and prepares them for Looker Studio.**

## Table of contents

- [Overview](#overview)
- [Key Features](#key-features)
- [Tools / Technologies](#tools--technologies)
- [Development environment](#development-environment)
- [How things work](#how-things-work)
- [How to setup](#how-to-setup)
  - [Prerequisites](#prerequisites)
  - [Configure GCP and credentials](#configure-gcp-and-credentials)
  - [Prepare the source data in GCS](#prepare-the-source-data-in-gcs)
  - [Start with Docker Compose](#start-with-docker-compose)
  - [Run a backfill](#run-a-backfill)
  - [Connect Looker Studio](#connect-looker-studio)
  - [Cleanup](#cleanup)
- [References / Useful resources](#references--useful-resources)
- [My notes](#my-notes)

## Overview

This repository implements a daily, idempotent ELT pipeline for the
[`olistbr/brazilian-ecommerce`](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
dataset. It is designed to run locally with Docker Compose while using Google
Cloud Storage (GCS) and BigQuery for data storage and analytics.

The completed historical data window is **2016-09-04 through 2018-10-17**
(inclusive). The pipeline architecture and design decisions are documented in
[docs/architecture.md](docs/architecture.md); verified backfill progress is
tracked in [docs/progress.md](docs/progress.md).

```text
Kaggle Olist dataset
  -> GCS mock_source/ (daily Parquet partitions)
  -> Mock Orders API (FastAPI)
  -> Airflow (extract and load orchestration)
  -> GCS raw/ (daily Parquet landing files)
  -> BigQuery (partitioned raw tables)
  -> dbt (staging and marts)
  -> Looker Studio
```

## Key Features

- **Repeatable daily ELT:** Airflow runs extraction, BigQuery loading, dbt
  models, and data tests in order for each logical date.
- **Deterministic API pagination:** The Mock API returns records sorted by
  `order_id`, with stable page boundaries for retries.
- **Order-level grain:** The one-time source loader aggregates order items and
  payments before joining them, preserving one row per `order_id`.
- **Idempotent backfills:** Each run replaces its GCS object and BigQuery daily
  partition; the dbt fact model uses BigQuery `insert_overwrite`.
- **Data quality checks:** dbt schema tests and singular SQL tests validate
  the transformed data.
- **Analytics-ready marts:** `fct_orders` supports order and delivery
  analysis; `dim_customers` provides customer-level metrics.
- **Cost-aware storage:** Parquet, daily partitioning, clustering, and a
  required partition filter on `fct_orders` help reduce unnecessary scans.
- **Historical backfill verified:** Airflow run records show 655 successful
  runs for 2017-01-01 through 2018-10-17, with no failed or unfinished runs.
  The earlier 2016-09-04 through 2016-12-31 window is also documented as
  complete in [docs/progress.md](docs/progress.md).

## Tools / Technologies

| Area | Technology |
|---|---|
| Local orchestration | Docker Compose |
| Workflow orchestration | Apache Airflow 2.9.3, LocalExecutor |
| API | FastAPI, Uvicorn |
| Source data preparation | Python, kagglehub, pandas, PyArrow |
| File format | Snappy-compressed Parquet |
| Object storage | Google Cloud Storage |
| Data warehouse | Google BigQuery |
| Transformation and tests | dbt Core with the BigQuery adapter |
| Local Airflow metadata | PostgreSQL 15 |
| Analytics | Looker Studio |
| CI | GitHub Actions, Ruff, SQLFluff, dbt parse/compile, Docker validation |

## Development environment

Required locally:

1. Docker Desktop with Docker Compose v2.
2. Python 3.11 or newer for the one-time GCS source partitioning script.
3. A Google Cloud project, a GCS bucket, and BigQuery access.
4. Kaggle access to download the public Olist dataset through `kagglehub`.

The Airflow image is based on Apache Airflow 2.9.3 with Python 3.11. The
project installs dbt-bigquery in a separate virtual environment in that image
to avoid conflicts with Airflow dependencies.

## How things work

1. **Prepare the source dataset.** `scripts/partition_to_gcs.py` downloads the
   Olist files through `kagglehub`, aggregates line items and payments to
   `order_id`, validates the resulting grain, then writes daily Parquet files
   under `mock_source/orders/dt=YYYY-MM-DD/`.
2. **Serve daily source partitions.** The read-only FastAPI Mock API reads
   those GCS partitions and exposes deterministic, paginated results through
   `GET /v1/orders`.
3. **Extract with Airflow.** The `orders_daily_elt` DAG requests all API pages
   for its logical date and writes a Snappy Parquet file to
   `raw/orders/dt={{ ds }}/`.
4. **Load to BigQuery.** Airflow loads the file into that day's
   `olist_raw.raw_orders` partition using `WRITE_TRUNCATE`.
5. **Transform with dbt.** `stg_orders` cleans and deduplicates source data;
   `fct_orders` incrementally overwrites the requested order-date partition;
   `dim_customers` builds customer-level measures from the fact table.
6. **Validate and analyze.** Airflow runs `dbt test` after `dbt run`. The marts
   in `olist_marts` can then be connected to Looker Studio.

The `mock_source/` and `raw/` prefixes are intentionally separate:
`mock_source/` is the prepared upstream dataset read by the API, while `raw/`
is the daily landing zone written by Airflow. See
[docs/architecture.md](docs/architecture.md) for partitioning, grain, and
idempotency details.

## How to setup

### Prerequisites

Create or select a Google Cloud project and configure:

- A GCS bucket for the source and raw Parquet objects.
- BigQuery datasets named `olist_raw`, `olist_staging`, and `olist_marts`.
- An Airflow/dbt service account with GCS object read/write access to the
  bucket, BigQuery data edit access to the required datasets, and BigQuery job
  creation access in the project.
- A Mock API service account with read access to the `mock_source/` objects.
- A local principal with permission to upload the one-time source partitions.

Use separate service accounts for the Mock API and Airflow where practical.
Grant only the permissions each service needs. Do not commit credentials.

### Configure GCP and credentials

Copy the example configuration files:

```powershell
Copy-Item .env.example .env
Copy-Item dbt_project/profiles.yml.example dbt_project/profiles.yml
```

Edit `.env` and set your project, bucket, BigQuery location, ports, and
credential file paths. Place the service-account JSON files at the paths
configured by `AIRFLOW_GOOGLE_APPLICATION_CREDENTIALS` and
`MOCK_API_GOOGLE_APPLICATION_CREDENTIALS` inside the `secrets/` directory.
The example configuration expects separate files for Airflow/dbt and the
Mock API; adjust the paths if using another arrangement.

The actual `.env`, `dbt_project/profiles.yml`, and JSON credentials are
excluded from version control. Never paste credentials into this README or
commit them.

### Prepare the source data in GCS

Install the local loader dependencies:

```powershell
python -m pip install kagglehub pandas pyarrow google-cloud-storage
$env:GOOGLE_APPLICATION_CREDENTIALS = (Resolve-Path .\secrets\copper-depot-airflow-dbt.json).Path
```

First run a local dry run to validate the data and partition generation:

```powershell
python scripts/partition_to_gcs.py --dry-run --start-date 2017-10-01 --end-date 2017-10-07
```

Upload a small date range as a smoke test:

```powershell
python scripts/partition_to_gcs.py --bucket "<your-gcs-bucket>" --start-date 2017-10-01 --end-date 2017-10-07
```

For a complete source upload, omit `--start-date` and `--end-date`:

```powershell
python scripts/partition_to_gcs.py --bucket "<your-gcs-bucket>"
```

The loader writes to the configured mock-source prefix, by default
`mock_source/orders/`. The daily objects are named
`orders_YYYYMMDD.parquet`.

### Start with Docker Compose

Build and start the services:

```powershell
docker compose up --build -d
docker compose ps
```

The local endpoints are:

- Airflow UI: <http://localhost:8080> (default development login: `admin` /
  `admin`; change these values in `.env` before use).
- Mock API documentation: <http://localhost:8000/docs>
- Mock API health: <http://localhost:8000/health>

Verify the API can serve a prepared source date:

```powershell
Invoke-RestMethod "http://localhost:8000/v1/orders?target_date=2017-10-02&page=1&page_size=5"
```

### Run a backfill

Unpause the DAG in the Airflow UI, or run:

```powershell
docker compose exec airflow-webserver airflow dags unpause orders_daily_elt
```

Then run a short test backfill:

```powershell
docker compose exec airflow-webserver airflow dags backfill orders_daily_elt `
  --start-date 2017-10-01 `
  --end-date 2017-10-07
```

The current DAG's `start_date` is `2017-01-01`, so the direct backfill command
above supports that date onward. The earlier `2016-09-04` through
`2016-12-31` history was backfilled with a DAG configuration whose start date
included that window. To reproduce the complete historical range, update the
DAG start date before running the backfill, then restore the normal start date
if appropriate. For a partially completed environment, inspect existing DAG
run/task states in Airflow before choosing whether to clear or rerun tasks.

Check progress in the Airflow UI or with:

```powershell
docker compose exec airflow-webserver airflow dags list-runs -d orders_daily_elt
```

### Connect Looker Studio

1. Create a report in [Looker Studio](https://lookerstudio.google.com/).
2. Add a BigQuery data source and select the `olist_marts` dataset.
3. Connect to `fct_orders` and/or `dim_customers`.
4. Add a date-range control bound to `fct_orders.order_date`. The fact table
   requires a partition filter.

Example metrics include order count (`COUNT_DISTINCT(order_id)`), revenue
(`SUM(order_total_value)`), delivery time (`AVG(delivery_hours)`), and late
delivery status (`is_late_delivery`). For revenue by customer state, join the
fact and customer dimension on `customer_unique_id`.

### Cleanup

Stop the local services and keep the local PostgreSQL volume:

```powershell
docker compose down
```

To also delete the local Airflow metadata database volume, run
`docker compose down -v`. This removes local container data; it does not delete
objects from GCS or tables from BigQuery.

## References / Useful resources

- [Olist Brazilian E-Commerce dataset on Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- [Apache Airflow documentation](https://airflow.apache.org/docs/)
- [Google Cloud Storage documentation](https://cloud.google.com/storage/docs)
- [BigQuery documentation](https://cloud.google.com/bigquery/docs)
- [dbt documentation](https://docs.getdbt.com/)
- [FastAPI documentation](https://fastapi.tiangolo.com/)
- [Looker Studio](https://lookerstudio.google.com/)
- [Project architecture](docs/architecture.md)
- [Backfill progress and verification](docs/progress.md)

## My notes

- The project runs Airflow locally but uses GCS and BigQuery as external
  services; Docker Compose does not create the Google Cloud resources.
- Source partitions must be uploaded to `mock_source/` before the API can
  serve those dates.
- Empty source dates can still produce valid, empty raw partitions.
- `fct_orders` requires an `order_date` partition filter for downstream
  queries.
- GitHub Actions lint and compile dbt without connecting to GCP. The Docker
  workflow validates Compose configuration and builds the Mock API image.
- For rationale and known design constraints, see
  [docs/architecture.md](docs/architecture.md).
