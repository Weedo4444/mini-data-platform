"""V6 in-memory shapes and the probe JSON encoding (spec task-7 `## Data model` V6; field names are binding).

Shapes are immutable: one `Snapshot` is shared by every browser session of the server process (ADR 0007 s. 3), so
no session may change what another one renders.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

# The five lifecycle statuses in display order (Task 1, M10).
STATUS_ORDER: tuple[str, ...] = ("NEW", "PAID", "SHIPPED", "DELIVERED", "CANCELLED")

# Read set (V1) in the order of the refresh log line.
FACT = "fact_orders"
DIM_PRODUCT = "dim_product"
DIM_CUSTOMER = "dim_customer"
DIM_DATE = "dim_date"
AGG_DAILY = "agg_daily_sales"
FLOW = "agg_order_flow_1m"
TABLES: tuple[str, ...] = (FACT, DIM_PRODUCT, DIM_CUSTOMER, DIM_DATE, AGG_DAILY, FLOW)

# F5 panel titles (st.subheader, so AppTest can address them). Never "funnel": the status panel shows the current
# state, not transitions (Head of Data, Q4).
PANEL_TITLES: tuple[str, ...] = (
    "Revenue over time", "Revenue by product category", "Revenue by customer country", "Live order flow per minute",
    "Status distribution", "Data freshness",
)
# Session-state key under which the page leaves the snapshot it rendered, so the AppTest check compares the page
# with exactly that snapshot (same LakeCache, same table versions; ADR 0007 s. 9).
SNAPSHOT_KEY = "_dashboard_snapshot"

# The counters of agg_order_flow_1m (S9), in the order they are printed.
FLOW_COUNTERS: tuple[str, ...] = (
    "new_orders_cnt", "to_paid_cnt", "to_shipped_cnt", "to_delivered_cnt", "to_cancelled_cnt", "purged_cnt",
    "events_cnt",
)


@dataclass(frozen=True)
class TableRead:
    table: str
    status: str  # ok | missing | empty | error
    version: int | None
    last_write_ts: datetime | None
    rows: int
    # Extra, not in V6: why a table is `error` ("contract mismatch: <table>.<column> (<reason>)" or an exception
    # class). Lets the page say which panel is affected without a second lookup. Never a message text (may hold a key).
    problem: str | None = None


@dataclass(frozen=True)
class Kpis:
    revenue: Decimal
    orders: int
    non_cancelled_orders: int
    cancelled_orders: int
    avg_order_value: Decimal | None
    cancellation_rate: Decimal | None


@dataclass(frozen=True)
class DateRange:
    from_ts: datetime | None
    to_ts: datetime | None
    data_time: datetime | None
    order_days: int


@dataclass(frozen=True)
class RevenueByDay:
    calendar_date: date
    date_key: int
    revenue: Decimal
    orders: int


@dataclass(frozen=True)
class RevenueByGroup:
    label: str
    revenue: Decimal
    orders: int


@dataclass(frozen=True)
class StatusCount:
    status: str
    orders: int
    share: Decimal | None


@dataclass(frozen=True)
class FlowMinute:
    window_start: datetime
    window_end: datetime
    new_orders_cnt: int
    to_paid_cnt: int
    to_shipped_cnt: int
    to_delivered_cnt: int
    to_cancelled_cnt: int
    purged_cnt: int
    events_cnt: int
    new_orders_amount: Decimal
    filled: bool


@dataclass(frozen=True)
class OrderFlow:
    flow_from: datetime
    flow_to: datetime | None  # None = no closed window inside the chart range
    minutes: tuple[FlowMinute, ...]


@dataclass(frozen=True)
class FreshnessRow:
    signal: str  # S1..S6
    table: str | None
    version: int | None
    ts: datetime | None
    age_sec: int | None
    status: str  # OK | STALE | WAITING | LIVE | QUIET | UNKNOWN | INFO


@dataclass(frozen=True)
class CrossCheck:
    daily_sales_diff_days: int | None


@dataclass(frozen=True)
class Snapshot:
    status: str  # ok | waiting | error
    refreshed_ts: datetime
    duration_ms: int
    tables: dict[str, TableRead]
    kpis: Kpis | None
    date_range: DateRange | None
    revenue_by_day: tuple[RevenueByDay, ...] | None
    revenue_by_category: tuple[RevenueByGroup, ...] | None
    revenue_by_country: tuple[RevenueByGroup, ...] | None
    status_distribution: tuple[StatusCount, ...] | None
    order_flow: OrderFlow | None
    freshness: tuple[FreshnessRow, ...]
    unknown_product_rows: int | None
    unknown_customer_rows: int | None
    cross_check: CrossCheck
    # Exception class of a lake failure (F6 banner); None when every read reached the lake.
    error: str | None = None
    # Completion time of the newest refresh without a lake failure (F6: shown instead of hidden numbers).
    last_success_ts: datetime | None = None
    reloaded: tuple[str, ...] = field(default=())


# ---- JSON (probe, F9) ------------------------------------------------------------------------------------------------

def iso_utc(ts: datetime | None) -> str | None:
    """ISO-8601 UTC with microseconds and `Z` (V6), so T7-AC7 can compare to the microsecond."""
    if ts is None:
        return None
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def dec_str(value: Decimal | None) -> str | None:
    """Decimals as JSON strings: a JSON number would be parsed as a float by most readers and could lose a cent."""
    if value is None:
        return None
    return format(value, "f")


def _encode(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, Decimal):
        return dec_str(value)
    if isinstance(value, datetime):
        return iso_utc(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: _encode(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encode(v) for v in value]
    if hasattr(value, "__dataclass_fields__"):
        return {name: _encode(getattr(value, name)) for name in value.__dataclass_fields__}
    raise TypeError(f"cannot encode {type(value).__name__}")


def snapshot_to_dict(snap: Snapshot) -> dict[str, Any]:
    """Probe JSON (V6): aggregates only, never a row-level value or a credential."""
    flow = snap.order_flow
    return {
        "status": snap.status,
        "refreshed_ts": iso_utc(snap.refreshed_ts),
        "duration_ms": snap.duration_ms,
        "error": snap.error,
        "last_success_ts": iso_utc(snap.last_success_ts),
        "tables": {name: _encode(read) for name, read in snap.tables.items()},
        "kpis": _encode(snap.kpis),
        "date_range": _encode(snap.date_range),
        "revenue_by_day": _encode(snap.revenue_by_day),
        "revenue_by_category": _encode(snap.revenue_by_category),
        "revenue_by_country": _encode(snap.revenue_by_country),
        "status_distribution": _encode(snap.status_distribution),
        "order_flow": None if flow is None else {
            "flow_from": iso_utc(flow.flow_from),
            "flow_to": iso_utc(flow.flow_to),
            "minutes": _encode(flow.minutes),
        },
        "freshness": _encode(snap.freshness),
        "unknown_product_rows": snap.unknown_product_rows,
        "unknown_customer_rows": snap.unknown_customer_rows,
        "cross_check": _encode(snap.cross_check),
    }
