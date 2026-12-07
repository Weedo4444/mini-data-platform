"""In-memory Arrow fixtures and a local Delta fixture lake (written with write_deltalake; tests only)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pyarrow as pa

from dashboard.lake import V1_SCHEMAS
from dashboard.metrics import key_from_date
from dashboard.model import AGG_DAILY, DIM_CUSTOMER, DIM_DATE, DIM_PRODUCT, FACT, FLOW

UTC = timezone.utc
NOW = datetime(2026, 12, 6, 12, 0, 30, tzinfo=UTC)


def order(order_id: int, status: str = "NEW", amount: str = "10.00", customer: int = 1, product: int = 1,
          day: str = "2025-10-01", purged: bool = False, minute: int = 0) -> dict[str, Any]:
    d = date.fromisoformat(day)
    order_ts = datetime(d.year, d.month, d.day, 8, minute, tzinfo=UTC)
    cancelled = status == "CANCELLED"
    total = Decimal(amount)
    return {
        "order_id": order_id, "customer_key": customer, "product_key": product, "order_date_key": key_from_date(d),
        "order_ts": order_ts, "status_ts": order_ts + timedelta(hours=1, microseconds=order_id),
        "status": status, "is_cancelled": cancelled, "is_purged": purged, "total_amount": total,
        "revenue_amount": Decimal("0.00") if cancelled else total,
    }


def fact(rows: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=V1_SCHEMAS[FACT])


DEFAULT_ORDERS = [
    order(1, "NEW", "10.00", customer=1, product=1, day="2025-10-01"),
    order(2, "PAID", "20.50", customer=2, product=2, day="2025-10-01", minute=5),
    order(3, "CANCELLED", "5.00", customer=1, product=2, day="2025-10-03"),
    order(4, "DELIVERED", "100.25", customer=2, product=1, day="2025-10-03", minute=7),
]
# Revenue 130.75, orders 4, non-cancelled 3, avg 43.58 (43.5833...), rate 0.2500; 2025-10-02 has no order.


def dim_product(rows: list[tuple[int, str]] | None = None, extra_columns: bool = False) -> pa.Table:
    rows = rows if rows is not None else [(-1, "Unknown"), (1, "Books"), (2, "Toys")]
    data: dict[str, list[Any]] = {"product_key": [r[0] for r in rows], "category": [r[1] for r in rows]}
    schema = V1_SCHEMAS[DIM_PRODUCT]
    if extra_columns:
        data["list_price"] = [Decimal("1.00")] * len(rows)
        schema = schema.append(pa.field("list_price", pa.decimal128(10, 2)))
    return pa.Table.from_pydict(data, schema=schema)


def dim_customer(rows: list[tuple[int, str]] | None = None, extra_columns: bool = False) -> pa.Table:
    rows = rows if rows is not None else [(-1, "Unknown"), (1, "PL"), (2, "DE")]
    data: dict[str, list[Any]] = {"customer_key": [r[0] for r in rows], "country": [r[1] for r in rows]}
    schema = V1_SCHEMAS[DIM_CUSTOMER]
    if extra_columns:
        # PII-adjacent columns exist in gold but must never be loaded (V1 projection).
        data["customer_name"] = ["J. D."] * len(rows)
        data["city"] = ["Somewhere"] * len(rows)
        schema = schema.append(pa.field("customer_name", pa.string())).append(pa.field("city", pa.string()))
    return pa.Table.from_pydict(data, schema=schema)


def dim_date(first: str = "2025-09-28", last: str = "2025-10-05") -> pa.Table:
    d, end, days = date.fromisoformat(first), date.fromisoformat(last), []
    while d <= end:
        days.append(d)
        d += timedelta(days=1)
    return pa.Table.from_pydict({"date_key": [key_from_date(x) for x in days], "calendar_date": days},
                                schema=V1_SCHEMAS[DIM_DATE])


def agg_daily(fact_table: pa.Table) -> pa.Table:
    per_day: dict[int, list[Any]] = {}
    for row in fact_table.to_pylist():
        entry = per_day.setdefault(row["order_date_key"], [0, 0, Decimal("0.00")])
        entry[0] += 1
        entry[1] += int(row["is_cancelled"])
        entry[2] += row["revenue_amount"]
    keys = sorted(per_day)
    return pa.Table.from_pydict({
        "order_date_key": keys, "orders_cnt": [per_day[k][0] for k in keys],
        "cancelled_cnt": [per_day[k][1] for k in keys], "revenue_amount": [per_day[k][2] for k in keys],
    }, schema=V1_SCHEMAS[AGG_DAILY])


def flow_row(start: datetime, new: int = 1, amount: str = "10.00", paid: int = 0, events: int | None = None) -> dict:
    return {
        "window_start": start, "window_end": start + timedelta(minutes=1), "new_orders_cnt": new,
        "new_orders_amount": Decimal(amount), "to_paid_cnt": paid, "to_shipped_cnt": 0, "to_delivered_cnt": 0,
        "to_cancelled_cnt": 0, "purged_cnt": 0, "events_cnt": events if events is not None else new + paid,
        "ingest_ts": start + timedelta(minutes=3),
    }


def flow(rows: list[dict]) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=V1_SCHEMAS[FLOW])


def default_flow(now: datetime) -> pa.Table:
    base = now.replace(second=0, microsecond=0)
    # 90 min ago (outside the 60-min chart), then 10 and 8 min ago: the minute in between is a gap.
    return flow([flow_row(base - timedelta(minutes=90)), flow_row(base - timedelta(minutes=10), new=2, paid=1),
                 flow_row(base - timedelta(minutes=8), new=1)])


def write_lake(root: str, now: datetime = NOW, skip: tuple[str, ...] = (), overrides: dict[str, pa.Table] | None = None,
               ) -> dict[str, pa.Table]:
    """Write the 6 gold tables (or a subset) as local Delta tables under `root` and return what was written."""
    from deltalake import write_deltalake

    fact_table = fact(DEFAULT_ORDERS)
    tables = {
        FACT: fact_table,
        DIM_PRODUCT: dim_product(extra_columns=True),
        DIM_CUSTOMER: dim_customer(extra_columns=True),
        DIM_DATE: dim_date(),
        AGG_DAILY: agg_daily(fact_table),
        FLOW: default_flow(now),
    }
    tables.update(overrides or {})
    for name, table in tables.items():
        if name not in skip:
            write_deltalake(f"{root}/{name}", table, mode="overwrite")
    return tables


def local_env(root: str, **extra: str) -> dict[str, str]:
    env = {"DASHBOARD_GOLD_URI": root, "DASHBOARD_REFRESH_SEC": "30", "DASHBOARD_FLOW_MINUTES": "60",
           "GOLD_INTERVAL_SEC": "300", "DASHBOARD_LOG_LEVEL": "INFO"}
    env.update(extra)
    return env
