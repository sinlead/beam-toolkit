"""Generic, reusable e-commerce record and metric-row shapes.

These are deliberately semantic (sessions_count, conversion_rate,
order_count, average_order_value, revenue, registered_members) rather
than any single company's internal field naming. Adapt them with your
own field names/adapter layer if your reporting system uses a different
convention. Money fields are decimal-literal strings (e.g. "1000.00"),
never binary floats.
"""
from __future__ import annotations

from decimal import Decimal
from typing import NamedTuple, Optional


class SessionRecord(NamedTuple):
    """A daily session-count record for one shop."""

    shop_id: str
    metric_date: str
    sessions_count: Optional[int]
    event_time: str


class OrderRecord(NamedTuple):
    """A single e-commerce order, as reported by the source system."""

    shop_id: str
    order_id: str
    order_date: str
    total_price: str  # decimal literal string, e.g. "1000.00" -- never a binary float
    status: str
    return_status: Optional[str]
    user_marker: Optional[str]


class CustomerRecord(NamedTuple):
    """A customer registration event for one shop."""

    shop_id: str
    customer_id: str
    created_at: str


class DailyMetricRow(NamedTuple):
    """Semantic daily e-commerce metric row -- one row per (shop_id, metric_date)."""

    shop_id: str
    metric_date: str
    sessions_count: Optional[int]
    conversion_rate: Optional[Decimal]
    order_count: int
    average_order_value: Decimal
    revenue: Decimal
    registered_members: int


class InvalidRecord(NamedTuple):
    """A dead-lettered raw record that failed structural/duplicate validation.

    Deliberately carries no raw payload -- only enough to attribute the
    failure to a key and a reason code.
    """

    record_kind: str  # "session" | "order" | "customer"
    shop_id: Optional[str]
    metric_date: Optional[str]
    error_code: str
