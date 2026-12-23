"""One-time loader: download Olist dataset via kagglehub and partition to GCS mock_source/.

Enforces strict 1-row-per-order_id grain by aggregating order_items and order_payments
before left-joining onto olist_orders_dataset.csv.
"""

from __future__ import annotations

import argparse
import io
import logging
import os
from pathlib import Path

import kagglehub
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import storage

LOGGER = logging.getLogger(__name__)

DATASET_SLUG = "olistbr/brazilian-ecommerce"


def build_daily_orders_dataframe(dataset_dir: Path) -> pd.DataFrame:
    """Read Olist CSV files and assemble a 1-row-per-order_id DataFrame."""
    orders_path = dataset_dir / "olist_orders_dataset.csv"
    items_path = dataset_dir / "olist_order_items_dataset.csv"
    customers_path = dataset_dir / "olist_customers_dataset.csv"
    payments_path = dataset_dir / "olist_order_payments_dataset.csv"

    LOGGER.info("Reading Olist CSV files from %s", dataset_dir)
    orders = pd.read_csv(orders_path, dtype={"order_id": "string", "customer_id": "string"})
    items = pd.read_csv(items_path, dtype={"order_id": "string"})
    customers = pd.read_csv(
        customers_path,
        dtype={
            "customer_id": "string",
            "customer_unique_id": "string",
            "customer_zip_code_prefix": "string",
            "customer_city": "string",
            "customer_state": "string",
        },
    )
    payments = pd.read_csv(payments_path, dtype={"order_id": "string"})

    # Aggregate order items to order_id grain BEFORE joining to prevent fan-out
    items_agg = (
        items.groupby("order_id", as_index=False)
        .agg(
            item_count=("order_item_id", "count"),
            items_price_total=("price", "sum"),
            freight_total=("freight_value", "sum"),
        )
        .assign(
            order_total_value=lambda d: (d["items_price_total"] + d["freight_total"]).round(2),
            items_price_total=lambda d: d["items_price_total"].round(2),
            freight_total=lambda d: d["freight_total"].round(2),
        )
    )

    # Aggregate order payments to order_id grain BEFORE joining
    payments_agg = payments.groupby("order_id", as_index=False).agg(
        payment_total_value=("payment_value", "sum"),
        payment_installments_max=("payment_installments", "max"),
    )
    payments_agg["payment_total_value"] = payments_agg["payment_total_value"].round(2)

    # Join customers (1:1 on customer_id) and pre-aggregated items/payments
    merged = (
        orders.merge(
            customers[
                [
                    "customer_id",
                    "customer_unique_id",
                    "customer_zip_code_prefix",
                    "customer_city",
                    "customer_state",
                ]
            ],
            on="customer_id",
            how="left",
            validate="many_to_one",
        )
        .merge(items_agg, on="order_id", how="left", validate="one_to_one")
        .merge(payments_agg, on="order_id", how="left", validate="one_to_one")
    )

    # Guarantee 1-row-per-order_id grain
    unique_orders = merged["order_id"].nunique(dropna=False)
    if len(merged) != unique_orders:
        raise ValueError(
            f"Grain check failed: expected {unique_orders} rows (1 per order_id), "
            f"got {len(merged)}"
        )

    # Fill numeric defaults for orders without items/payments (e.g., canceled/unavailable)
    merged["item_count"] = merged["item_count"].fillna(0).astype("int64")
    for col in ("items_price_total", "freight_total", "order_total_value", "payment_total_value"):
        merged[col] = merged[col].fillna(0.0).astype("float64")
    merged["payment_installments_max"] = merged["payment_installments_max"].fillna(0).astype("int64")

    # Derive deterministic partition date from order_purchase_timestamp
    purchase_ts = pd.to_datetime(merged["order_purchase_timestamp"], errors="coerce")
    merged["order_date"] = purchase_ts.dt.strftime("%Y-%m-%d")
    merged = merged.dropna(subset=["order_date"])

    # Normalize timestamp columns to ISO strings for consistent Parquet/JSON serialization
    ts_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    for col in ts_cols:
        merged[col] = merged[col].astype("string")

    # Deterministic ordering across every partition
    merged = merged.sort_values(by=["order_date", "order_id"], kind="mergesort").reset_index(
        drop=True
    )
    LOGGER.info(
        "Built unified orders dataset: %d rows across %d days (grain: 1 row per order_id)",
        len(merged),
        merged["order_date"].nunique(),
    )
    return merged


def upload_partitions(
    df: pd.DataFrame,
    bucket_name: str,
    prefix: str,
    start_date: str | None = None,
    end_date: str | None = None,
    dry_run: bool = False,
) -> int:
    """Write daily snappy-compressed Parquet partitions to GCS mock_source/."""
    filtered = df
    if start_date:
        filtered = filtered[filtered["order_date"] >= start_date]
    if end_date:
        filtered = filtered[filtered["order_date"] <= end_date]

    if filtered.empty:
        LOGGER.warning("No records matched date filter (start=%s, end=%s)", start_date, end_date)
        return 0

    clean_prefix = prefix.strip("/")
    client = None if dry_run else storage.Client()
    bucket = None if dry_run else client.bucket(bucket_name)

    partition_count = 0
    for order_date, partition_df in filtered.groupby("order_date", sort=True):
        ds_nodash = order_date.replace("-", "")
        blob_path = f"{clean_prefix}/dt={order_date}/orders_{ds_nodash}.parquet"
        sorted_part = partition_df.sort_values("order_id", kind="mergesort").reset_index(drop=True)

        if dry_run:
            LOGGER.info(
                "[DRY-RUN] Would upload %d rows -> gs://%s/%s",
                len(sorted_part),
                bucket_name,
                blob_path,
            )
        else:
            table = pa.Table.from_pandas(sorted_part, preserve_index=False)
            buffer = io.BytesIO()
            pq.write_table(table, buffer, compression="snappy")
            buffer.seek(0)
            blob = bucket.blob(blob_path)
            blob.upload_from_file(buffer, content_type="application/octet-stream")
            LOGGER.info(
                "Uploaded %d rows -> gs://%s/%s", len(sorted_part), bucket_name, blob_path
            )
        partition_count += 1

    return partition_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download Olist dataset via kagglehub and upload daily Parquet partitions to GCS."
    )
    parser.add_argument(
        "--bucket",
        default=os.getenv("GCS_BUCKET_NAME"),
        help="Target GCS bucket name (defaults to GCS_BUCKET_NAME env var).",
    )
    parser.add_argument(
        "--prefix",
        default=os.getenv("GCS_MOCK_SOURCE_PREFIX", "mock_source/orders"),
        help="GCS prefix for mock source partitions.",
    )
    parser.add_argument(
        "--start-date",
        default=None,
        help="Optional inclusive start date filter (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--end-date",
        default=None,
        help="Optional inclusive end date filter (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and validate partitions locally without uploading to GCS.",
    )
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    args = parse_args()
    if not args.dry_run and not args.bucket:
        raise ValueError("GCS bucket is required. Set --bucket or GCS_BUCKET_NAME env var.")

    LOGGER.info("Downloading dataset '%s' via kagglehub...", DATASET_SLUG)
    dataset_path = Path(kagglehub.dataset_download(DATASET_SLUG))
    LOGGER.info("Dataset downloaded to: %s", dataset_path)

    orders_df = build_daily_orders_dataframe(dataset_path)
    total_partitions = upload_partitions(
        df=orders_df,
        bucket_name=args.bucket or "dry-run-bucket",
        prefix=args.prefix,
        start_date=args.start_date,
        end_date=args.end_date,
        dry_run=args.dry_run,
    )
    LOGGER.info("Completed. Processed %d daily partitions.", total_partitions)


if __name__ == "__main__":
    main()
