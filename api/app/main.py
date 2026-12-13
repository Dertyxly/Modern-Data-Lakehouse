from datetime import date

from fastapi import FastAPI, Query

from app.db import build_date_range_conditions, fetch_paginated
from app.schemas import (
    OrderDailyItem,
    OrderRollingMetricItem,
    PaginatedResponse,
    UserCohortItem,
)

app = FastAPI(title="Gold Lakehouse API", version="0.1.0")

ORDER_DAILY_COLUMNS = [
    "order_date",
    "status",
    "currency",
    "product_category",
    "user_country",
    "user_acquisition_channel",
    "orders_count",
    "unique_buyers_count",
    "total_units",
    "gross_revenue",
    "net_revenue",
    "avg_order_value",
]

ORDER_ROLLING_COLUMNS = [
    "order_date",
    "currency",
    "orders_count",
    "unique_buyers",
    "net_revenue",
    "prev_day_revenue",
    "dod_revenue_change_pct",
    "rolling_7d_revenue",
    "rolling_7d_avg_revenue",
    "mtd_cumulative_revenue",
]

USER_COHORTS_COLUMNS = [
    "cohort_month",
    "acquisition_channel",
    "currency",
    "cohort_size",
    "months_since_signup",
    "active_users",
    "retention_rate_pct",
    "orders_count",
    "cohort_revenue",
    "revenue_per_cohort_user",
]


@app.get("/health")
def healthcheck() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/v1/orders/daily", response_model=PaginatedResponse[OrderDailyItem])
def list_orders_daily(
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    status: str | None = Query(default=None),
    currency: str | None = Query(default=None),
    product_category: str | None = Query(default=None),
    user_country: str | None = Query(default=None),
    user_acquisition_channel: str | None = Query(default=None),
) -> PaginatedResponse[OrderDailyItem]:
    conditions = build_date_range_conditions("order_date", date_from, date_to)
    if status is not None:
        conditions.append(("status = ?", status))
    if currency is not None:
        conditions.append(("currency = ?", currency))
    if product_category is not None:
        conditions.append(("product_category = ?", product_category))
    if user_country is not None:
        conditions.append(("user_country = ?", user_country))
    if user_acquisition_channel is not None:
        conditions.append(("user_acquisition_channel = ?", user_acquisition_channel))

    items, total = fetch_paginated(
        table="gld_orders_daily",
        columns=ORDER_DAILY_COLUMNS,
        order_by="order_date DESC",
        conditions=conditions,
        limit=limit,
        offset=offset,
    )
    return PaginatedResponse(items=items, total=total, limit=limit, offset=offset)


@app.get(
    "/api/v1/orders/rolling-metrics",
    response_model=PaginatedResponse[OrderRollingMetricItem],
)
def list_orders_rolling_metrics(
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    date_from: date | None = Query(default=None),
    date_to: date | None = Query(default=None),
    currency: str | None = Query(default=None),
) -> PaginatedResponse[OrderRollingMetricItem]:
    conditions = build_date_range_conditions("order_date", date_from, date_to)
    if currency is not None:
        conditions.append(("currency = ?", currency))

    items, total = fetch_paginated(
        table="gld_orders_rolling_metrics",
        columns=ORDER_ROLLING_COLUMNS,
        order_by="order_date DESC",
        conditions=conditions,
        limit=limit,
        offset=offset,
    )
    return PaginatedResponse(items=items, total=total, limit=limit, offset=offset)


@app.get("/api/v1/users/cohorts", response_model=PaginatedResponse[UserCohortItem])
def list_user_cohorts(
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    cohort_month_from: date | None = Query(default=None),
    cohort_month_to: date | None = Query(default=None),
    acquisition_channel: str | None = Query(default=None),
    currency: str | None = Query(default=None),
    months_since_signup: int | None = Query(default=None, ge=0),
) -> PaginatedResponse[UserCohortItem]:
    conditions = build_date_range_conditions(
        "cohort_month", cohort_month_from, cohort_month_to
    )
    if acquisition_channel is not None:
        conditions.append(("acquisition_channel = ?", acquisition_channel))
    if currency is not None:
        conditions.append(("currency = ?", currency))
    if months_since_signup is not None:
        conditions.append(("months_since_signup = ?", months_since_signup))

    items, total = fetch_paginated(
        table="gld_user_cohorts",
        columns=USER_COHORTS_COLUMNS,
        order_by="cohort_month DESC, months_since_signup ASC",
        conditions=conditions,
        limit=limit,
        offset=offset,
    )
    return PaginatedResponse(items=items, total=total, limit=limit, offset=offset)