from datetime import date
from typing import Generic, TypeVar

from pydantic import BaseModel, Field

ItemT = TypeVar("ItemT")


class PaginatedResponse(BaseModel, Generic[ItemT]):
    items: list[ItemT]
    total: int = Field(ge=0)
    limit: int = Field(ge=1)
    offset: int = Field(ge=0)


class OrderDailyItem(BaseModel):
    order_date: date
    status: str
    currency: str
    product_category: str
    user_country: str
    user_acquisition_channel: str
    orders_count: int
    unique_buyers_count: int
    total_units: int
    gross_revenue: float
    net_revenue: float
    avg_order_value: float


class OrderRollingMetricItem(BaseModel):
    order_date: date
    currency: str
    orders_count: int
    unique_buyers: int
    net_revenue: float
    prev_day_revenue: float | None = None
    dod_revenue_change_pct: float | None = None
    rolling_7d_revenue: float | None = None
    rolling_7d_avg_revenue: float | None = None
    mtd_cumulative_revenue: float | None = None


class UserCohortItem(BaseModel):
    cohort_month: date
    acquisition_channel: str
    currency: str
    cohort_size: int
    months_since_signup: int
    active_users: int
    retention_rate_pct: float
    orders_count: int
    cohort_revenue: float
    revenue_per_cohort_user: float