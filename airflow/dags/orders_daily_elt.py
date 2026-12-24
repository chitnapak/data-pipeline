"""Daily Batch ELT DAG for Olist orders.

Pipeline flow:
  1. Extract deterministically paginated orders from Mock API for logical date {{ ds }}
  2. Write snappy-compressed Parquet to GCS raw/orders/dt={{ ds }}/orders_{{ ds_nodash }}.parquet
  3. Load Parquet into BigQuery daily partition raw_orders${{ ds_nodash }} (WRITE_TRUNCATE)
  4. Run dbt staging & mart models scoped to target_date={{ ds }}
  5. Run dbt data quality tests
"""

from __future__ import annotations

import io
import logging
import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from google.cloud import storage

LOGGER = logging.getLogger(__name__)

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "your-gcp-project-id")
GCS_BUCKET_NAME = os.getenv("GCS_BUCKET_NAME", "your-olist-elt-bucket")
GCS_RAW_PREFIX = os.getenv("GCS_RAW_PREFIX", "raw/orders").strip("/")
BQ_DATASET_RAW = os.getenv("BQ_DATASET_RAW", "olist_raw")
BQ_RAW_ORDERS_TABLE = os.getenv("BQ_RAW_ORDERS_TABLE", "raw_orders")
MOCK_API_BASE_URL = os.getenv("MOCK_API_BASE_URL", "http://mock-api:8000").rstrip("/")
API_PAGE_SIZE = int(os.getenv("API_PAGE_SIZE", "200"))
DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt_project")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/opt/airflow/dbt_project")

# Explicit Arrow schema ensures stable Parquet writes even on 0-row days
RAW_ORDERS_ARROW_SCHEMA = pa.schema(
    [
        ("order_id", pa.string()),
        ("customer_id", pa.string()),
        ("customer_unique_id", pa.string()),
        ("customer_zip_code_prefix", pa.string()),
        ("customer_city", pa.string()),
        ("customer_state", pa.string()),
        ("order_status", pa.string()),
        ("order_purchase_timestamp", pa.string()),
        ("order_approved_at", pa.string()),
        ("order_delivered_carrier_date", pa.string()),
        ("order_delivered_customer_date", pa.string()),
        ("order_estimated_delivery_date", pa.string()),
        ("item_count", pa.int64()),
        ("items_price_total", pa.float64()),
        ("freight_total", pa.float64()),
        ("order_total_value", pa.float64()),
        ("payment_total_value", pa.float64()),
        ("payment_installments_max", pa.int64()),
        ("order_date", pa.date32()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
    ]
)

BQ_RAW_SCHEMA_FIELDS = [
    {"name": "order_id", "type": "STRING", "mode": "NULLABLE"},
    {"name": "customer_id", "type": "STRING", "mode": "NULLABLE"},
    {"name": "customer_unique_id", "type": "STRING", "mode": "NULLABLE"},
    {"name": "customer_zip_code_prefix", "type": "STRING", "mode": "NULLABLE"},
    {"name": "customer_city", "type": "STRING", "mode": "NULLABLE"},
    {"name": "customer_state", "type": "STRING", "mode": "NULLABLE"},
    {"name": "order_status", "type": "STRING", "mode": "NULLABLE"},
    {"name": "order_purchase_timestamp", "type": "STRING", "mode": "NULLABLE"},
    {"name": "order_approved_at", "type": "STRING", "mode": "NULLABLE"},
    {"name": "order_delivered_carrier_date", "type": "STRING", "mode": "NULLABLE"},
    {"name": "order_delivered_customer_date", "type": "STRING", "mode": "NULLABLE"},
    {"name": "order_estimated_delivery_date", "type": "STRING", "mode": "NULLABLE"},
    {"name": "item_count", "type": "INT64", "mode": "NULLABLE"},
    {"name": "items_price_total", "type": "FLOAT64", "mode": "NULLABLE"},
    {"name": "freight_total", "type": "FLOAT64", "mode": "NULLABLE"},
    {"name": "order_total_value", "type": "FLOAT64", "mode": "NULLABLE"},
    {"name": "payment_total_value", "type": "FLOAT64", "mode": "NULLABLE"},
    {"name": "payment_installments_max", "type": "INT64", "mode": "NULLABLE"},
    {"name": "order_date", "type": "DATE", "mode": "NULLABLE"},
    {"name": "ingested_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
]


def extract_orders_to_gcs_raw(ds: str, ds_nodash: str, **_context) -> str:
    """Paginate through Mock API for logical date `ds` and overwrite GCS raw/ Parquet."""
    endpoint = f"{MOCK_API_BASE_URL}/v1/orders"
    all_records: list[dict] = []
    page = 1

    session = requests.Session()
    while True:
        response = session.get(
            endpoint,
            params={
                "target_date": ds,
                "page": page,
                "page_size": API_PAGE_SIZE,
            },
            timeout=30,
        )
        response.raise_for_status()
        payload = response.json()

        batch = payload.get("data", [])
        all_records.extend(batch)
        LOGGER.info(
            "Fetched page %d/%d (%d rows) for target_date=%s",
            payload.get("page", page),
            payload.get("total_pages", 0),
            len(batch),
            ds,
        )

        if not payload.get("has_next", False):
            break
        page += 1

    ingested_at = datetime.now(timezone.utc)
    if all_records:
        df = pd.DataFrame(all_records)
        df["order_date"] = pd.to_datetime(df["order_date"]).dt.date
        df["ingested_at"] = ingested_at
        for col in ("item_count", "payment_installments_max"):
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype("int64")
        for col in (
            "items_price_total",
            "freight_total",
            "order_total_value",
            "payment_total_value",
        ):
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0).astype("float64")
        table = pa.Table.from_pandas(df, schema=RAW_ORDERS_ARROW_SCHEMA, preserve_index=False)
    else:
        empty_arrays = [pa.array([], type=field.type) for field in RAW_ORDERS_ARROW_SCHEMA]
        table = pa.Table.from_arrays(empty_arrays, schema=RAW_ORDERS_ARROW_SCHEMA)

    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)

    blob_path = f"{GCS_RAW_PREFIX}/dt={ds}/orders_{ds_nodash}.parquet"
    gcs_client = storage.Client(project=GCP_PROJECT_ID)
    blob = gcs_client.bucket(GCS_BUCKET_NAME).blob(blob_path)
    blob.upload_from_file(buffer, content_type="application/octet-stream")

    LOGGER.info(
        "Wrote %d records to gs://%s/%s",
        len(all_records),
        GCS_BUCKET_NAME,
        blob_path,
    )
    return blob_path


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="orders_daily_elt",
    description="Daily idempotent ELT: Mock API -> GCS raw/ Parquet -> BigQuery partition -> dbt",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2017, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["olist", "elt", "bigquery", "dbt", "gcp"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract_orders_to_gcs_raw",
        python_callable=extract_orders_to_gcs_raw,
        op_kwargs={"ds": "{{ ds }}", "ds_nodash": "{{ ds_nodash }}"},
    )

    load_to_bq_task = GCSToBigQueryOperator(
        task_id="load_gcs_raw_to_bigquery",
        bucket=GCS_BUCKET_NAME,
        source_objects=[f"{GCS_RAW_PREFIX}/dt={{{{ ds }}}}/orders_{{{{ ds_nodash }}}}.parquet"],
        destination_project_dataset_table=(
            f"{GCP_PROJECT_ID}.{BQ_DATASET_RAW}.{BQ_RAW_ORDERS_TABLE}${{{{ ds_nodash }}}}"
        ),
        source_format="PARQUET",
        schema_fields=BQ_RAW_SCHEMA_FIELDS,
        create_disposition="CREATE_IF_NEEDED",
        write_disposition="WRITE_TRUNCATE",
        time_partitioning={"type": "DAY", "field": "order_date"},
        cluster_fields=["customer_unique_id", "order_status"],
    )

    dbt_run_task = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"([ -d dbt_packages/dbt_utils ] || dbt deps --profiles-dir {DBT_PROFILES_DIR}) && "
            f"dbt run --profiles-dir {DBT_PROFILES_DIR} "
            "--vars '{\"target_date\": \"{{ ds }}\"}'"
        ),
    )

    dbt_test_task = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt test --profiles-dir {DBT_PROFILES_DIR} "
            "--vars '{\"target_date\": \"{{ ds }}\"}'"
        ),
    )

    extract_task >> load_to_bq_task >> dbt_run_task >> dbt_test_task
