"""Metric layer M1-M11 and freshness signals S1-S6 (spec task-7 `## Data model` V2, V3, V5). Pure functions.

Inputs are the projected, schema-checked Arrow tables of one refresh (lake.py); outputs are the V6 shapes. The page,
the probe and the AppTest check all call these functions, so there is exactly one definition per KPI.

Exactness rules (ADR 0007 s. 3, DR4/DR5): amounts stay `decimal.Decimal` end to end, divisions run with 38 digits of
precision, and rounding happens in one place only: `q()` with ROUND_HALF_UP, because Spark's `round` (the T7-AC7
reference) rounds half up while Python's default is half-even.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, localcontext

import pyarrow as pa

from dashboard.model import (
    AGG_DAILY,
    DIM_CUSTOMER,
    DIM_DATE,
    DIM_PRODUCT,
    FACT,
    FLOW,
    FLOW_COUNTERS,
    STATUS_ORDER,
    DateRange,
    FlowMinute,
    FreshnessRow,
    Kpis,
    OrderFlow,
    RevenueByDay,
    RevenueByGroup,
    StatusCount,
    TableRead,
)

UNKNOWN_LABEL = "Unknown"
UNKNOWN_KEY = -1
ZERO_AMOUNT = Decimal("0.00")
# S3: 1-min window + 2-min watermark + 2 triggers (~140 s) + one page refresh (30 s) + margin (V5).
FLOW_LIVE_SEC = 300
_PREC = 38  # decimal128 maximum; no intermediate result of this layer can need more


class ContractMismatch(Exception):
    """A gold table breaks the V1 contract (missing/retyped column, duplicate key). Never repaired, only reported."""

    def __init__(self, table: str, column: str, reason: str) -> None:
        super().__init__(f"{table}.{column} ({reason})")
        self.table = table
        self.column = column
        self.reason = reason

    @property
    def problem(self) -> str:
        return f"contract mismatch: {self.table}.{self.column} ({self.reason})"


# ---- rounding (the only rounding helper) -----------------------------------------------------------------------------

def q(x: Decimal, places: int) -> Decimal:
    """Round HALF_UP to `places` decimals (Spark `round` semantics). The one rounding step of every displayed value."""
    with localcontext() as ctx:
        ctx.prec = _PREC
        return x.quantize(Decimal(10) ** -places, rounding=ROUND_HALF_UP)


def _div(numerator: Decimal | int, denominator: int) -> Decimal:
    with localcontext() as ctx:
        ctx.prec = _PREC
        return Decimal(numerator) / Decimal(denominator)


def _sum(values: Iterable[Decimal]) -> Decimal:
    with localcontext() as ctx:
        ctx.prec = _PREC
        return sum(values, ZERO_AMOUNT)


def _col(table: pa.Table, name: str) -> list:
    return table.column(name).to_pylist()


def _utc(ts: datetime) -> datetime:
    return ts.astimezone(timezone.utc)


def date_from_key(key: int) -> date:
    """`yyyymmdd` integer (gold `_date_key`) to a calendar date."""
    return date(key // 10000, key // 100 % 100, key % 100)


def key_from_date(d: date) -> int:
    return d.year * 10000 + d.month * 100 + d.day


# ---- M1-M4 tiles -----------------------------------------------------------------------------------------------------

def kpis(fact: pa.Table) -> Kpis:
    revenue = _sum(_col(fact, "revenue_amount"))
    cancelled = _col(fact, "is_cancelled")
    n_all = len(cancelled)
    n_canc = sum(1 for c in cancelled if c)
    n_ok = n_all - n_canc
    return Kpis(
        revenue=q(revenue, 2),
        orders=n_all,
        non_cancelled_orders=n_ok,
        cancelled_orders=n_canc,
        # null, not 0, on an empty denominator: 0.00 would claim a real average / a perfect rate (V3).
        avg_order_value=q(_div(revenue, n_ok), 2) if n_ok else None,
        cancellation_rate=q(_div(n_canc, n_all), 4) if n_all else None,
    )


# ---- M11 data date range ---------------------------------------------------------------------------------------------

def date_range(fact: pa.Table) -> DateRange:
    if fact.num_rows == 0:
        return DateRange(from_ts=None, to_ts=None, data_time=None, order_days=0)
    order_ts = _col(fact, "order_ts")
    return DateRange(
        from_ts=_utc(min(order_ts)),
        to_ts=_utc(max(order_ts)),
        data_time=_utc(max(_col(fact, "status_ts"))),
        order_days=len(set(_col(fact, "order_date_key"))),
    )


# ---- M5 revenue over time --------------------------------------------------------------------------------------------

def revenue_by_day(fact: pa.Table, dim_date: pa.Table | None) -> tuple[RevenueByDay, ...]:
    """One point per UTC order day between the first and the last order day; days without orders are 0.00.

    The axis comes from dim_date (V3); if dim_date is not readable, or misses a day the fact has, the day is generated
    from the key, so no revenue is ever dropped and the sum always equals M1.
    """
    if fact.num_rows == 0:
        return ()
    revenue: dict[int, list[Decimal]] = {}
    for key, amount in zip(_col(fact, "order_date_key"), _col(fact, "revenue_amount")):
        revenue.setdefault(key, []).append(amount)
    lo, hi = min(revenue), max(revenue)

    axis: dict[int, date] = {}
    if dim_date is not None:
        for key, cal in zip(_col(dim_date, "date_key"), _col(dim_date, "calendar_date")):
            if lo <= key <= hi:
                axis[key] = cal
    else:
        day, last = date_from_key(lo), date_from_key(hi)
        while day <= last:
            axis[key_from_date(day)] = day
            day += timedelta(days=1)
    for key in revenue:
        axis.setdefault(key, date_from_key(key))

    return tuple(
        RevenueByDay(
            calendar_date=axis[key],
            date_key=key,
            revenue=q(_sum(revenue.get(key, ())), 2),
            orders=len(revenue.get(key, ())),
        )
        for key in sorted(axis)
    )


# ---- M6/M7 revenue by dimension attribute ----------------------------------------------------------------------------

def _lookup(dim: pa.Table, table: str, key_col: str, attr_col: str) -> dict[int, str | None]:
    lookup: dict[int, str | None] = {}
    for key, attr in zip(_col(dim, key_col), _col(dim, attr_col)):
        if key in lookup:
            # V2.4 join cardinality guard: a duplicate dim key would multiply revenue in a join.
            raise ContractMismatch(table, key_col, "duplicate_key")
        lookup[key] = attr
    return lookup


def revenue_by_group(
    fact: pa.Table, dim: pa.Table, table: str, fact_key: str, key_col: str, attr_col: str
) -> tuple[RevenueByGroup, ...]:
    """Left join F -> dim; key -1 and keys absent from this dim version both land in `Unknown` (V2.3)."""
    lookup = _lookup(dim, table, key_col, attr_col)
    groups: dict[str, list[Decimal]] = {}
    for key, amount in zip(_col(fact, fact_key), _col(fact, "revenue_amount")):
        label = lookup.get(key) or UNKNOWN_LABEL
        groups.setdefault(label, []).append(amount)
    rows = [RevenueByGroup(label=label, revenue=q(_sum(amounts), 2), orders=len(amounts))
            for label, amounts in groups.items()]
    # Revenue desc, then label asc, Unknown always last (V3 M6) – a data problem must not look like a top seller.
    rows.sort(key=lambda r: (r.label == UNKNOWN_LABEL, -r.revenue, r.label))
    return tuple(rows)


def unknown_rows(fact: pa.Table, dim: pa.Table, fact_key: str, key_col: str) -> int:
    """Fact rows that map to `Unknown`: key -1 or key missing in the dim version read (V7 'Unknown rows')."""
    known = set(_col(dim, key_col))
    return sum(1 for key in _col(fact, fact_key) if key == UNKNOWN_KEY or key not in known)


# ---- M10 status distribution -----------------------------------------------------------------------------------------

def status_distribution(fact: pa.Table) -> tuple[tuple[StatusCount, ...], list[str]]:
    """Five bars in lifecycle order; an unexpected value gets an extra bar (so the sum stays M2) and is returned
    separately so the caller can log the contract WARNING."""
    counts = Counter(_col(fact, "status"))
    n_all = fact.num_rows
    unexpected = sorted(s for s in counts if s not in STATUS_ORDER)
    rows = tuple(
        StatusCount(status=s, orders=counts.get(s, 0), share=q(_div(counts.get(s, 0), n_all), 4) if n_all else None)
        for s in (*STATUS_ORDER, *unexpected)
    )
    return rows, unexpected


# ---- M9 order flow ---------------------------------------------------------------------------------------------------

def floor_minute(ts: datetime) -> datetime:
    return _utc(ts).replace(second=0, microsecond=0)


def order_flow(flow: pa.Table | None, now: datetime, minutes: int) -> OrderFlow:
    """M9 window bounds (V3): [flow_from, flow_to] with flow_to = newest closed window; gaps inside are 0.

    Minutes after flow_to are not final yet (2-min watermark), so they are never drawn as 0 (DR3).
    """
    flow_from = floor_minute(now) - timedelta(minutes=minutes)
    if flow is None or flow.num_rows == 0:
        return OrderFlow(flow_from=flow_from, flow_to=None, minutes=())
    columns = {name: _col(flow, name) for name in ("window_start", "window_end", *FLOW_COUNTERS, "new_orders_amount")}
    stored: dict[datetime, FlowMinute] = {}
    for i, start in enumerate(columns["window_start"]):
        start = _utc(start)
        if start < flow_from:
            continue
        if start in stored:
            raise ContractMismatch(FLOW, "window_start", "duplicate_key")
        stored[start] = FlowMinute(
            window_start=start,
            window_end=_utc(columns["window_end"][i]),
            **{c: int(columns[c][i]) for c in FLOW_COUNTERS},
            new_orders_amount=q(columns["new_orders_amount"][i], 2),
            filled=False,
        )
    if not stored:
        return OrderFlow(flow_from=flow_from, flow_to=None, minutes=())
    flow_to = max(stored)
    result = dict(stored)
    minute = flow_from
    while minute <= flow_to:
        if minute not in result:
            result[minute] = FlowMinute(
                window_start=minute, window_end=minute + timedelta(minutes=1),
                **{c: 0 for c in FLOW_COUNTERS}, new_orders_amount=ZERO_AMOUNT, filled=True,
            )
        minute += timedelta(minutes=1)
    return OrderFlow(flow_from=flow_from, flow_to=flow_to, minutes=tuple(result[k] for k in sorted(result)))


# ---- cross-check (probe only) ----------------------------------------------------------------------------------------

def daily_sales_diff_days(fact: pa.Table, agg: pa.Table) -> int:
    """Days where fact day revenue != agg_daily_sales.revenue_amount, incl. days on one side only (V7, full outer)."""
    fact_days: dict[int, Decimal] = {}
    for key, amount in zip(_col(fact, "order_date_key"), _col(fact, "revenue_amount")):
        fact_days[key] = _sum((fact_days.get(key, ZERO_AMOUNT), amount))
    agg_days = dict(zip(_col(agg, "order_date_key"), _col(agg, "revenue_amount")))
    return sum(1 for key in set(fact_days) | set(agg_days)
               if key not in fact_days or key not in agg_days or fact_days[key] != agg_days[key])


# ---- S1-S6 freshness -------------------------------------------------------------------------------------------------

def age_sec(now: datetime, ts: datetime | None) -> int | None:
    """Whole seconds; a negative age (clock skew between containers) is shown as 0 (V5)."""
    if ts is None:
        return None
    return max(0, int((now - ts).total_seconds()))


def _gold_row(signal: str, read: TableRead | None, table: str, now: datetime, threshold: int) -> FreshnessRow:
    if read is None or read.status == "missing":
        return FreshnessRow(signal, table, None, None, None, "WAITING")
    if read.last_write_ts is None:
        # No WRITE within the history bound, or the table could not be read in this refresh.
        return FreshnessRow(signal, table, read.version, None, None, "UNKNOWN")
    age = age_sec(now, read.last_write_ts)
    return FreshnessRow(signal, table, read.version, read.last_write_ts, age,
                        "OK" if age is not None and age <= threshold else "STALE")


def freshness(
    tables: Mapping[str, TableRead],
    fact: pa.Table | None,
    flow: pa.Table | None,
    now: datetime,
    refreshed_ts: datetime,
    gold_threshold_sec: int,
) -> tuple[FreshnessRow, ...]:
    rows = [_gold_row("S1", tables.get(FACT), FACT, now, gold_threshold_sec)]
    rows += [_gold_row("S2", tables.get(t), t, now, gold_threshold_sec) for t in (DIM_PRODUCT, DIM_CUSTOMER, DIM_DATE,
                                                                                    AGG_DAILY)]
    flow_read = tables.get(FLOW)
    flow_version = flow_read.version if flow_read else None
    if flow is None or flow.num_rows == 0:
        # Neutral, never STALE (Task 6 D2): no closed window yet is not a fault.
        rows.append(FreshnessRow("S3", FLOW, flow_version, None, None, "WAITING"))
        rows.append(FreshnessRow("S4", FLOW, flow_version, None, None, "WAITING"))
    else:
        newest_end = _utc(max(_col(flow, "window_end")))
        end_age = age_sec(now, newest_end)
        rows.append(FreshnessRow("S3", FLOW, flow_version, newest_end, end_age,
                                 "LIVE" if end_age is not None and end_age <= FLOW_LIVE_SEC else "QUIET"))
        newest_ingest = _utc(max(_col(flow, "ingest_ts")))
        rows.append(FreshnessRow("S4", FLOW, flow_version, newest_ingest, age_sec(now, newest_ingest), "INFO"))
    if fact is None or fact.num_rows == 0:
        rows.append(FreshnessRow("S5", FACT, tables[FACT].version if FACT in tables else None, None, None, "WAITING"))
    else:
        data_time = _utc(max(_col(fact, "status_ts")))
        rows.append(FreshnessRow("S5", FACT, tables[FACT].version, data_time, age_sec(now, data_time), "INFO"))
    rows.append(FreshnessRow("S6", None, None, refreshed_ts, None, "INFO"))
    return tuple(rows)


# ---- display (shared by the page and the AppTest check, so both compare the same text) -------------------------------

DASH = "–"  # shown for a null metric (empty denominator)


def fmt_amount(value: Decimal) -> str:
    return f"{q(value, 2):,.2f}"


def fmt_count(value: int) -> str:
    return f"{value:,}"


def fmt_share(value: Decimal | None) -> str:
    """A 4-dp fraction shown as a percentage with 2 dp: 0.1250 -> 12.50 % (exact, no second rounding step)."""
    if value is None:
        return DASH
    return f"{value * 100:,.2f} %"


def fmt_ts_minute(ts: datetime | None) -> str:
    return DASH if ts is None else _utc(ts).strftime("%Y-%m-%d %H:%M UTC")


def fmt_ts_second(ts: datetime | None) -> str:
    return DASH if ts is None else _utc(ts).strftime("%Y-%m-%d %H:%M:%S UTC")


def fmt_age(seconds: int | None) -> str:
    if seconds is None:
        return DASH
    if seconds < 60:
        return f"{seconds} s"
    if seconds < 3600:
        major, minor = f"{seconds // 60} min", seconds % 60 and f"{seconds % 60} s"
    elif seconds < 86400:
        major, minor = f"{seconds // 3600} h", seconds % 3600 // 60 and f"{seconds % 3600 // 60} min"
    else:
        major, minor = f"{seconds // 86400} d", seconds % 86400 // 3600 and f"{seconds % 86400 // 3600} h"
    return f"{major} {minor}" if minor else major


TILE_LABELS: tuple[str, ...] = ("Revenue", "Orders", "Avg order value", "Cancellation rate")


def tile_values(k: Kpis) -> dict[str, str]:
    return {
        "Revenue": fmt_amount(k.revenue),
        "Orders": fmt_count(k.orders),
        "Avg order value": DASH if k.avg_order_value is None else fmt_amount(k.avg_order_value),
        "Cancellation rate": fmt_share(k.cancellation_rate),
    }


NO_ORDERS_CAPTION = "Data range: no orders yet"


def date_range_caption(dr: DateRange | None) -> str:
    """M11 / F14 caption above the tiles."""
    if dr is None or dr.from_ts is None:
        return NO_ORDERS_CAPTION
    days = "order day" if dr.order_days == 1 else "order days"
    return (
        f"Data from {fmt_ts_minute(dr.from_ts).removesuffix(' UTC')} to {fmt_ts_minute(dr.to_ts)} "
        f"(since the last clean start) · data time up to {fmt_ts_minute(dr.data_time)} · "
        f"{fmt_count(dr.order_days)} {days}"
    )


def waiting_gold_text(gold_interval_sec: int) -> str:
    return f"Waiting for the first gold run – gold is rebuilt every ~{fmt_age(gold_interval_sec)}"


SIGNAL_LABELS = {
    "S1": "Gold batch",
    "S2": "Gold batch",
    "S3": "Order flow – newest closed minute",
    "S4": "Order flow – last write",
    "S5": "Data time",
    "S6": "Last refreshed",
}


def freshness_text(row: FreshnessRow, gold_interval_sec: int) -> str:
    """V5 wording. A quiet source is worded neutrally, never as an error (Q5)."""
    every = fmt_age(gold_interval_sec)
    if row.signal in ("S1", "S2"):
        if row.status == "WAITING":
            return "Waiting for the first gold run"
        if row.status == "UNKNOWN":
            return "no data write found in the recent table history"
        if row.status == "STALE":
            return f"gold not updated for {fmt_age(row.age_sec)} – check `make status` / gold service"
        return f"gold updated {fmt_age(row.age_sec)} ago (every ~{every})"
    if row.signal == "S3":
        if row.status == "WAITING":
            return "No closed order-flow window yet"
        if row.status == "LIVE":
            return f"latest closed minute {fmt_ts_minute(row.ts)} (≈ 3 min behind by design)"
        return f"no new order events since {fmt_ts_minute(row.ts)}"
    if row.signal == "S4":
        if row.status == "WAITING":
            return "No closed order-flow window yet"
        return f"order-flow table last written {fmt_age(row.age_sec)} ago"
    if row.signal == "S5":
        if row.status == "WAITING":
            return "no orders yet"
        return f"newest order change in gold: {fmt_ts_second(row.ts)}"
    return f"page refreshed {fmt_ts_second(row.ts)}"

