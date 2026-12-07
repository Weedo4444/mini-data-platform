"""Read path from gold Delta tables to the V6 snapshot (ADR 0007 sections 2 and 3).

Only these delta-rs calls are used: `DeltaTable(uri, storage_options=...)`, `.version()`, `.history(limit)`,
`.schema()` and `QueryBuilder().register(name, dt).execute(sql)`. The pyarrow conversion methods of `DeltaTable`
abort the interpreter at exit (ADR 0005 D13, ADR 0007 probe P5), and nothing here may write to the lake; a unit test
greps this package for the forbidden names.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
from deltalake import DeltaTable, QueryBuilder
from deltalake.exceptions import TableNotFoundError

from dashboard import metrics
from dashboard.config import LOGGER_NAME, Config
from dashboard.model import (
    AGG_DAILY,
    DIM_CUSTOMER,
    DIM_DATE,
    DIM_PRODUCT,
    FACT,
    FLOW,
    TABLES,
    CrossCheck,
    FreshnessRow,
    Snapshot,
    TableRead,
)

log = logging.getLogger(LOGGER_NAME)

_TS = pa.timestamp("us", tz="UTC")
_STRING_TYPES = (pa.string(), pa.large_string(), pa.string_view())

# V1 read set: column projection is part of the contract (dim_customer.customer_name / city are never loaded).
V1_SCHEMAS: dict[str, pa.Schema] = {
    FACT: pa.schema([
        ("order_id", pa.int32()), ("customer_key", pa.int32()), ("product_key", pa.int32()),
        ("order_date_key", pa.int32()), ("order_ts", _TS), ("status_ts", _TS), ("status", pa.string()),
        ("is_cancelled", pa.bool_()), ("is_purged", pa.bool_()), ("total_amount", pa.decimal128(10, 2)),
        ("revenue_amount", pa.decimal128(10, 2)),
    ]),
    DIM_PRODUCT: pa.schema([("product_key", pa.int32()), ("category", pa.string())]),
    DIM_CUSTOMER: pa.schema([("customer_key", pa.int32()), ("country", pa.string())]),
    DIM_DATE: pa.schema([("date_key", pa.int32()), ("calendar_date", pa.date32())]),
    AGG_DAILY: pa.schema([
        ("order_date_key", pa.int32()), ("orders_cnt", pa.int64()), ("cancelled_cnt", pa.int64()),
        ("revenue_amount", pa.decimal128(20, 2)),
    ]),
    FLOW: pa.schema([
        ("window_start", _TS), ("window_end", _TS), ("new_orders_cnt", pa.int64()),
        ("new_orders_amount", pa.decimal128(20, 2)), ("to_paid_cnt", pa.int64()), ("to_shipped_cnt", pa.int64()),
        ("to_delivered_cnt", pa.int64()), ("to_cancelled_cnt", pa.int64()), ("purged_cnt", pa.int64()),
        ("events_cnt", pa.int64()), ("ingest_ts", _TS),
    ]),
}

# V5: the newest *data* commit, so maintenance commits (VACUUM/OPTIMIZE) can never make a dead job look fresh.
# Gold batch tables only ever have WRITE; the streaming aggregate's data commits are STREAMING UPDATE (the same
# "data commit" rule as infra/status/lake_probe.sh, Task 6 D2.3).
DATA_OPERATIONS = frozenset({"WRITE", "STREAMING UPDATE"})
HISTORY_LIMIT = 20
# ADR 0007 s. 3: a fragment tick that arrives slightly early must not be skipped and wait a whole extra interval.
REFRESH_SLACK_SEC = 2


def newest_write_ts(history: list[dict[str, Any]]) -> datetime | None:
    """Commit time of the newest data commit within the bounded history; None = UNKNOWN (V5)."""
    for commit in sorted(history, key=lambda c: c.get("version", -1), reverse=True):
        if commit.get("operation") in DATA_OPERATIONS and commit.get("timestamp") is not None:
            return datetime.fromtimestamp(int(commit["timestamp"]) / 1000, tz=timezone.utc)
    return None


def _same_type(actual: pa.DataType, expected: pa.DataType) -> bool:
    if expected == pa.string():
        return actual in _STRING_TYPES
    if pa.types.is_timestamp(expected):
        # delta-rs reports Delta `timestamp` as UTC; accept the equivalent spellings of the zone, not other units.
        return (pa.types.is_timestamp(actual) and actual.unit == "us"
                and (actual.tz or "").upper() in ("UTC", "+00:00", "ETC/UTC", "Z"))
    return actual == expected


def check_and_cast(table: str, result: pa.Table) -> pa.Table:
    """V1 contract check + normalisation in one step (ADR 0007 s. 2). A break is reported, never cast around."""
    expected = V1_SCHEMAS[table]
    for fld in expected:
        idx = result.schema.get_field_index(fld.name)
        if idx < 0:
            raise metrics.ContractMismatch(table, fld.name, "missing")
        if not _same_type(result.schema.field(idx).type, fld.type):
            raise metrics.ContractMismatch(table, fld.name, "type")
    # `string_view` -> `string` (DataFusion keeps view types even with arrow_cast, probe P6). Nullable target fields:
    # nullability is not part of the type check and must not make the cast fail.
    target = pa.schema([pa.field(f.name, f.type, nullable=True) for f in expected])
    return result.select(target.names).cast(target)


def _projection_sql(table: str) -> str:
    cols = ", ".join(f'"{name}"' for name in V1_SCHEMAS[table].names)
    return f'SELECT {cols} FROM "t"'


@dataclass(frozen=True)
class _Entry:
    """Per-table cache entry: what was read at `version` (re-read only when the version changes, F7)."""

    version: int
    data: pa.Table | None
    last_write_ts: datetime | None
    status: str  # ok | empty | error (contract mismatch)
    problem: str | None
    mismatch: metrics.ContractMismatch | None


class LakeFailure(Exception):
    """A read that did not reach the lake or was denied; carries the exception class name only (V6 ERROR line)."""

    def __init__(self, table: str, cls: str) -> None:
        super().__init__(cls)
        self.table = table
        self.cls = cls


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class LakeCache:
    """One per server process (via `st.cache_resource`), shared by every browser session (ADR 0007 s. 3, R2)."""

    def __init__(self, cfg: Config, clock: Callable[[], datetime] = _utcnow) -> None:
        self._cfg = cfg
        self._clock = clock
        self._lock = threading.Lock()
        self._entries: dict[str, _Entry] = {}
        self._snapshot: Snapshot | None = None
        self._last_start: float | None = None
        self._last_success_ts: datetime | None = None

    @property
    def config(self) -> Config:
        return self._cfg

    def snapshot(self, force: bool = False) -> Snapshot:
        """The current snapshot; refreshes at most once per DASHBOARD_REFRESH_SEC for all sessions together.

        A session arriving during a refresh waits on the lock and gets the same result instead of a second read.
        """
        with self._lock:
            fresh_enough = (
                self._snapshot is not None and self._last_start is not None
                and time.monotonic() - self._last_start < self._cfg.refresh_sec - REFRESH_SLACK_SEC
            )
            if force or not fresh_enough:
                self._last_start = time.monotonic()
                self._snapshot = self._refresh()
            assert self._snapshot is not None
            return self._snapshot

    # ---- reading -----------------------------------------------------------------------------------------------------

    def _open(self, table: str) -> DeltaTable:
        return DeltaTable(self._cfg.table_uri(table), storage_options=self._cfg.storage_options())

    def _load(self, table: str, dt: DeltaTable, version: int) -> _Entry:
        last_write = newest_write_ts(dt.history(limit=HISTORY_LIMIT))
        try:
            present = {f.name for f in dt.schema().fields}
            for name in V1_SCHEMAS[table].names:
                if name not in present:
                    # Checked before the query so the panel can name the column (DataFusion would only say "error").
                    raise metrics.ContractMismatch(table, name, "missing")
            reader = QueryBuilder().register("t", dt).execute(_projection_sql(table))
            data = check_and_cast(table, pa.table(reader))
        except metrics.ContractMismatch as exc:
            return _Entry(version, None, last_write, "error", exc.problem, exc)
        status = "ok" if data.num_rows else "empty"
        return _Entry(version, data, last_write, status, None, None)

    def _read_all(self) -> tuple[dict[str, TableRead], list[str]]:
        reads: dict[str, TableRead] = {}
        reloaded: list[str] = []
        for table in TABLES:
            try:
                try:
                    dt = self._open(table)
                except TableNotFoundError:
                    # Clean start or after `make spark-reset`: forget the cached version so a re-created table with
                    # a low version number is read again.
                    self._entries.pop(table, None)
                    reads[table] = TableRead(table, "missing", None, None, 0)
                    continue
                version = dt.version()
                entry = self._entries.get(table)
                if entry is None or entry.version != version:
                    entry = self._load(table, dt, version)
                    self._entries[table] = entry
                    reloaded.append(table)
            except Exception as exc:  # noqa: BLE001 - every other failure is "lake not reachable / denied" (F6)
                # Class name only: delta-rs messages can contain the endpoint, the path or the key ID.
                raise LakeFailure(table, type(exc).__name__) from None
            rows = entry.data.num_rows if entry.data is not None else 0
            reads[table] = TableRead(table, entry.status, entry.version, entry.last_write_ts, rows, entry.problem)
        return reads, reloaded

    # ---- one refresh -------------------------------------------------------------------------------------------------

    def _refresh(self) -> Snapshot:
        started = time.monotonic()
        now = self._clock()
        try:
            reads, reloaded = self._read_all()
        except LakeFailure as exc:
            duration = int((time.monotonic() - started) * 1000)
            log.error("dashboard refresh status=failed error=%s", exc.cls)
            # F6: the old numbers are not shown as current; only the time of the last good refresh is kept.
            return Snapshot(
                status="error", refreshed_ts=self._clock(), duration_ms=duration,
                tables={exc.table: TableRead(exc.table, "error", None, None, 0, exc.cls)},
                kpis=None, date_range=None, revenue_by_day=None, revenue_by_category=None, revenue_by_country=None,
                status_distribution=None, order_flow=None,
                freshness=(FreshnessRow("S6", None, None, self._last_success_ts, None, "INFO"),),
                unknown_product_rows=None, unknown_customer_rows=None, cross_check=CrossCheck(None),
                error=exc.cls, last_success_ts=self._last_success_ts,
            )
        snap = self._compute(reads, reloaded, now, started)
        self._last_success_ts = snap.refreshed_ts
        return snap

    def _usable(self, reads: dict[str, TableRead], table: str) -> pa.Table | None:
        """Table data for the metric layer: ok or empty tables only (missing/mismatch -> the panel says why)."""
        if reads[table].status not in ("ok", "empty"):
            return None
        return self._entries[table].data

    def _compute(self, reads: dict[str, TableRead], reloaded: list[str], now: datetime, started: float) -> Snapshot:
        cfg = self._cfg
        for table, read in reads.items():
            if read.status in ("missing", "empty"):
                log.warning("dashboard table %s table=gold/%s", read.status, table)
            elif read.status == "error":
                mm = self._entries[table].mismatch
                if mm is not None:
                    log.warning("dashboard contract mismatch table=gold/%s column=%s reason=%s",
                                mm.table, mm.column, mm.reason)

        def mismatch(exc: metrics.ContractMismatch) -> None:
            """A guard in the metric layer found a break: mark that table, so its panel shows it (V1/V2.4)."""
            old = reads[exc.table]
            reads[exc.table] = TableRead(old.table, "error", old.version, old.last_write_ts, old.rows, exc.problem)
            log.warning("dashboard contract mismatch table=gold/%s column=%s reason=%s",
                        exc.table, exc.column, exc.reason)

        fact = self._usable(reads, FACT)
        kpis = date_range = by_day = by_category = by_country = distribution = None
        unknown_product = unknown_customer = None
        if fact is not None:
            kpis = metrics.kpis(fact)
            date_range = metrics.date_range(fact)
            dim_date = self._usable(reads, DIM_DATE)
            by_day = metrics.revenue_by_day(fact, dim_date if dim_date is not None and dim_date.num_rows else None)
            distribution, unexpected = metrics.status_distribution(fact)
            for value in unexpected:
                # The value itself is a status code, not personal data; logging it helps find the writer bug.
                log.warning("dashboard contract mismatch table=gold/%s column=status reason=unexpected_status "
                            "value=%s", FACT, value)
            dim_product = self._usable(reads, DIM_PRODUCT)
            if dim_product is not None:
                try:
                    by_category = metrics.revenue_by_group(fact, dim_product, DIM_PRODUCT, "product_key",
                                                           "product_key", "category")
                    unknown_product = metrics.unknown_rows(fact, dim_product, "product_key", "product_key")
                except metrics.ContractMismatch as exc:
                    mismatch(exc)
            dim_customer = self._usable(reads, DIM_CUSTOMER)
            if dim_customer is not None:
                try:
                    by_country = metrics.revenue_by_group(fact, dim_customer, DIM_CUSTOMER, "customer_key",
                                                          "customer_key", "country")
                    unknown_customer = metrics.unknown_rows(fact, dim_customer, "customer_key", "customer_key")
                except metrics.ContractMismatch as exc:
                    mismatch(exc)

        flow_data = self._usable(reads, FLOW)
        order_flow = None
        if reads[FLOW].status != "error":
            try:
                order_flow = metrics.order_flow(flow_data, now, cfg.flow_minutes)
            except metrics.ContractMismatch as exc:
                mismatch(exc)
                flow_data = None

        agg = self._usable(reads, AGG_DAILY)
        diff = metrics.daily_sales_diff_days(fact, agg) if fact is not None and agg is not None else None

        refreshed = self._clock()
        freshness = metrics.freshness(reads, fact, flow_data, now, refreshed, cfg.gold_threshold_sec)
        duration = int((time.monotonic() - started) * 1000)

        if any(r.status == "error" for r in reads.values()):
            status = "error"
        elif any(r.status == "missing" for r in reads.values()) or reads[FACT].status == "empty":
            status = "waiting"
        else:
            status = "ok"
        versions = ",".join(
            f"{t}:{reads[t].version if reads[t].version is not None else reads[t].status}" for t in TABLES
        )
        log.info("dashboard refresh status=%s versions=%s reloaded=%s duration_ms=%d",
                 status, versions, ",".join(reloaded) or "none", duration)
        return Snapshot(
            status=status, refreshed_ts=refreshed, duration_ms=duration, tables=reads, kpis=kpis,
            date_range=date_range, revenue_by_day=by_day, revenue_by_category=by_category,
            revenue_by_country=by_country, status_distribution=distribution, order_flow=order_flow,
            freshness=freshness, unknown_product_rows=unknown_product, unknown_customer_rows=unknown_customer,
            cross_check=CrossCheck(diff), error=None, last_success_ts=refreshed, reloaded=tuple(reloaded),
        )
