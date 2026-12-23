"""Read-only GCS Parquet reader for mock_source/ with bounded LRU caching."""

from __future__ import annotations

import io
import logging
import os
from functools import lru_cache

import pandas as pd
import pyarrow.parquet as pq
from google.api_core.exceptions import NotFound
from google.cloud import storage

LOGGER = logging.getLogger(__name__)

_CACHE_MAXSIZE = int(os.getenv("MOCK_API_CACHE_MAXSIZE", "32"))


@lru_cache(maxsize=1)
def _get_storage_client() -> storage.Client:
    """Create a singleton GCS client for read-only access."""
    return storage.Client()


def _build_blob_path(prefix: str, target_date: str) -> str:
    ds_nodash = target_date.replace("-", "")
    clean_prefix = prefix.strip("/")
    return f"{clean_prefix}/dt={target_date}/orders_{ds_nodash}.parquet"


@lru_cache(maxsize=_CACHE_MAXSIZE)
def _load_partition_records_cached(
    bucket_name: str, prefix: str, target_date: str
) -> tuple[dict, ...]:
    """Read a daily Parquet partition from GCS and cache immutable records.

    Returning a tuple of dicts guarantees cached state cannot be mutated by callers
    while eliminating repeated GCS downloads across paginated requests.
    """
    blob_path = _build_blob_path(prefix, target_date)
    LOGGER.info("Cache miss: reading gs://%s/%s", bucket_name, blob_path)

    client = _get_storage_client()
    blob = client.bucket(bucket_name).blob(blob_path)

    try:
        payload = blob.download_as_bytes()
    except NotFound:
        LOGGER.info("Partition not found (0 records): gs://%s/%s", bucket_name, blob_path)
        return ()

    table = pq.read_table(io.BytesIO(payload))
    df = table.to_pandas()

    if df.empty:
        return ()

    # Enforce deterministic sort order by primary key before pagination
    df = df.sort_values(by="order_id", kind="mergesort").reset_index(drop=True)

    # Convert pandas NaN/NA values to JSON-safe None
    df = df.astype(object).where(pd.notna(df), None)
    return tuple(df.to_dict(orient="records"))


def get_orders_for_date(target_date: str) -> list[dict]:
    """Return a fresh list copy of cached records for the requested target_date."""
    bucket_name = os.getenv("GCS_BUCKET_NAME", "")
    prefix = os.getenv("GCS_MOCK_SOURCE_PREFIX", "mock_source/orders")
    if not bucket_name:
        raise RuntimeError("GCS_BUCKET_NAME environment variable is not configured.")

    cached_records = _load_partition_records_cached(bucket_name, prefix, target_date)
    return [dict(record) for record in cached_records]


def clear_cache() -> None:
    """Clear the LRU partition cache (useful for testing or manual refresh)."""
    _load_partition_records_cached.cache_clear()
