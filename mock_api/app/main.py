"""FastAPI Mock API serving deterministic daily Olist orders from GCS mock_source/."""

from __future__ import annotations

import logging
import math
from datetime import date

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from app.gcs_reader import get_orders_for_date

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

app = FastAPI(
    title="Olist Mock Orders API",
    description="Read-only FastAPI service exposing daily Parquet partitions from GCS mock_source/.",
    version="1.0.0",
)


class OrdersPageResponse(BaseModel):
    target_date: str
    page: int
    page_size: int
    total_records: int
    total_pages: int
    has_next: bool
    data: list[dict]


@app.get("/health", tags=["system"])
def health_check() -> dict[str, str]:
    """Liveness and readiness probe."""
    return {"status": "ok"}


@app.get("/v1/orders", response_model=OrdersPageResponse, tags=["orders"])
def list_orders(
    target_date: date = Query(..., description="Target partition date in YYYY-MM-DD format."),
    page: int = Query(1, ge=1, description="1-indexed page number."),
    page_size: int = Query(200, ge=1, le=1000, description="Records per page (max 1000)."),
) -> OrdersPageResponse:
    """Return deterministically paginated orders for a single logical date."""
    target_date_str = target_date.isoformat()

    try:
        all_records = get_orders_for_date(target_date_str)
    except RuntimeError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to read partition for {target_date_str} from GCS.",
        ) from exc

    total_records = len(all_records)
    total_pages = math.ceil(total_records / page_size) if total_records > 0 else 0

    start_idx = (page - 1) * page_size
    end_idx = start_idx + page_size
    page_records = all_records[start_idx:end_idx] if start_idx < total_records else []
    has_next = page < total_pages

    return OrdersPageResponse(
        target_date=target_date_str,
        page=page,
        page_size=page_size,
        total_records=total_records,
        total_pages=total_pages,
        has_next=has_next,
        data=page_records,
    )
