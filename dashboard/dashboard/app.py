"""Streamlit page (F5, F6, F7, F14; ADR 0007 sections 3 and 6). Run by `python -m dashboard` via `streamlit run`.

Layout (F5): data date range caption -> 4 tiles -> revenue over time -> category | country -> order flow ->
status distribution -> data freshness. The page only renders shapes from the shared snapshot; every number comes
from dashboard.metrics, so the probe and the page cannot disagree.
"""

from __future__ import annotations

import sys
from pathlib import Path

# Streamlit runs this file as a script with its own directory on sys.path, not /app; the package must be importable
# the same way under `streamlit run`, AppTest and the unit tests.
_ROOT = str(Path(__file__).resolve().parent.parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import altair as alt  # noqa: E402
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from dashboard import metrics  # noqa: E402
from dashboard.config import Config, ConfigError, load_config, setup_logging  # noqa: E402
from dashboard.lake import LakeCache  # noqa: E402
from dashboard.model import (  # noqa: E402
    DIM_CUSTOMER,
    DIM_PRODUCT,
    FACT,
    FLOW,
    PANEL_TITLES,
    SNAPSHOT_KEY,
    STATUS_ORDER,
    RevenueByGroup,
    Snapshot,
)

(T_OVER_TIME, T_CATEGORY, T_COUNTRY, T_FLOW, T_STATUS, T_FRESHNESS) = PANEL_TITLES

TILE_DEFINITIONS = {
    "Revenue": "Sum of order totals of non-cancelled orders, incl. unpaid NEW",
    "Orders": "All orders, incl. cancelled and purged",
    "Avg order value": "Revenue / non-cancelled orders",
    "Cancellation rate": "Cancelled orders / all orders (purged included)",
}
FLOW_SERIES = {
    "new_orders_cnt": "new orders",
    "to_paid_cnt": "to PAID",
    "to_shipped_cnt": "to SHIPPED",
    "to_delivered_cnt": "to DELIVERED",
    "to_cancelled_cnt": "to CANCELLED",
}
_UTC_SCALE = alt.Scale(type="utc")  # the axis shows UTC, whatever the browser's time zone is (F5: all times UTC)


@st.cache_resource(show_spinner=False)
def _shared_cache(key: str, _cfg: Config) -> LakeCache:
    """One LakeCache per server process and configuration, shared by all sessions (R2). `_cfg` is not hashed (it
    holds the secret); `key` carries every non-secret value that identifies it."""
    return LakeCache(_cfg)


# ---- helpers ---------------------------------------------------------------------------------------------------------

def _gate(snap: Snapshot, tables: tuple[str, ...], cfg: Config) -> bool:
    """F6: a panel renders only when its tables are readable; otherwise it says why and the other panels go on."""
    for table in tables:
        read = snap.tables[table]
        if read.status == "missing":
            if table == FLOW:
                st.info("No closed order-flow window yet")
            else:
                st.info(metrics.waiting_gold_text(cfg.gold_interval_sec))
            return False
        if read.status == "error":
            st.warning(f"gold {read.problem}" if read.problem else f"gold table {table} not readable")
            return False
    return True


def _group_chart(rows: tuple[RevenueByGroup, ...], axis_title: str) -> alt.Chart:
    # float only for the plotted bar length (ADR 0007 s. 3); every text shown uses the exact Decimal.
    frame = pd.DataFrame({
        "label": [r.label for r in rows],
        "revenue": [float(r.revenue) for r in rows],
        "revenue_text": [metrics.fmt_amount(r.revenue) for r in rows],
        "orders": [r.orders for r in rows],
    })
    return alt.Chart(frame).mark_bar().encode(
        y=alt.Y("label:N", title=axis_title, sort=[r.label for r in rows]),
        x=alt.X("revenue:Q", title="Revenue"),
        tooltip=[alt.Tooltip("label:N", title=axis_title), alt.Tooltip("revenue_text:N", title="Revenue"),
                 alt.Tooltip("orders:Q", title="Orders", format=",")],
    )


# ---- panels ----------------------------------------------------------------------------------------------------------

def _tiles(snap: Snapshot, cfg: Config) -> None:
    if not _gate(snap, (FACT,), cfg):
        return
    assert snap.kpis is not None
    values = metrics.tile_values(snap.kpis)
    for column, label in zip(st.columns(4), metrics.TILE_LABELS):
        column.metric(label, values[label])
        column.caption(TILE_DEFINITIONS[label])


def _revenue_over_time(snap: Snapshot, cfg: Config) -> None:
    st.subheader(T_OVER_TIME)
    st.caption("Revenue per UTC order day (order date, not payment date); days without orders count as 0.00.")
    if not _gate(snap, (FACT,), cfg):
        return
    if not snap.revenue_by_day:
        st.info("No orders yet")
        return
    days = snap.revenue_by_day
    frame = pd.DataFrame({
        "day": [d.calendar_date.isoformat() for d in days],
        "revenue": [float(d.revenue) for d in days],
        "revenue_text": [metrics.fmt_amount(d.revenue) for d in days],
        "orders": [d.orders for d in days],
    })
    chart = alt.Chart(frame).mark_line(point=len(days) <= 62).encode(
        x=alt.X("day:T", title="Order day (UTC)", scale=_UTC_SCALE),
        y=alt.Y("revenue:Q", title="Revenue"),
        tooltip=[alt.Tooltip("day:N", title="Day"), alt.Tooltip("revenue_text:N", title="Revenue"),
                 alt.Tooltip("orders:Q", title="Orders", format=",")],
    )
    st.altair_chart(chart)


def _breakdown(snap: Snapshot, cfg: Config, title: str, dim: str, rows: tuple[RevenueByGroup, ...] | None,
               axis_title: str, unknown: int | None) -> None:
    st.subheader(title)
    attribute = "category" if dim == DIM_PRODUCT else "country"
    st.caption(f"Revenue by current {attribute}; orders with an unknown {attribute} are shown as Unknown.")
    if not _gate(snap, (FACT, dim), cfg):
        return
    if not rows:
        st.info("No orders yet")
        return
    st.altair_chart(_group_chart(rows, axis_title))
    if unknown:
        st.caption(f"{metrics.fmt_count(unknown)} orders map to Unknown (key -1 or not yet in the dimension; "
                   "transient during a gold run).")


def _order_flow(snap: Snapshot, cfg: Config) -> None:
    st.subheader(T_FLOW)
    st.caption(f"Closed 1-minute windows of the last {cfg.flow_minutes} min (commit time): new orders and status "
               "changes per minute; minutes without events are 0.")
    if not _gate(snap, (FLOW,), cfg):
        return
    flow = snap.order_flow
    if flow is None or flow.flow_to is None:
        st.info(f"No closed order-flow window in the last {cfg.flow_minutes} min")
        return
    st.caption(f"Latest closed minute: {metrics.fmt_ts_minute(flow.flow_to)} (≈ 3 min behind real time); with no "
               "new orders the last minute stays open until the next order.")
    records = []
    for minute in flow.minutes:
        start = minute.window_start.strftime("%Y-%m-%dT%H:%M:%SZ")
        for column, series in FLOW_SERIES.items():
            records.append({"minute": start, "series": series, "count": getattr(minute, column)})
    frame = pd.DataFrame.from_records(records)
    chart = alt.Chart(frame).mark_line(point=True).encode(
        x=alt.X("minute:T", title="Minute (UTC)", scale=_UTC_SCALE, axis=alt.Axis(format="%H:%M")),
        y=alt.Y("count:Q", title="Events per minute"),
        color=alt.Color("series:N", title="Series", sort=list(FLOW_SERIES.values())),
        tooltip=[alt.Tooltip("minute:N", title="Minute (UTC)"), alt.Tooltip("series:N", title="Series"),
                 alt.Tooltip("count:Q", title="Count")],
    )
    st.altair_chart(chart)


def _status_distribution(snap: Snapshot, cfg: Config) -> None:
    st.subheader(T_STATUS)
    st.caption("Current status of every order (not transitions), with its share of all orders.")
    if not _gate(snap, (FACT,), cfg):
        return
    rows = snap.status_distribution or ()
    if not snap.kpis or snap.kpis.orders == 0:
        st.info("No orders yet")
        return
    frame = pd.DataFrame({
        "status": [r.status for r in rows],
        "orders": [r.orders for r in rows],
        "share_text": [metrics.fmt_share(r.share) for r in rows],
    })
    order = [r.status for r in rows]  # lifecycle order, unexpected values after CANCELLED
    chart = alt.Chart(frame).mark_bar().encode(
        x=alt.X("status:N", title="Status", sort=order),
        y=alt.Y("orders:Q", title="Orders"),
        tooltip=[alt.Tooltip("status:N", title="Status"), alt.Tooltip("orders:Q", title="Orders", format=","),
                 alt.Tooltip("share_text:N", title="Share")],
    )
    st.altair_chart(chart)
    unexpected = [r.status for r in rows if r.status not in STATUS_ORDER]
    if unexpected:
        st.warning(f"gold contract mismatch: {FACT}.status has unexpected values ({', '.join(unexpected)})")


def _freshness(snap: Snapshot, cfg: Config) -> None:
    st.subheader(T_FRESHNESS)
    st.caption(f"Gold is STALE after {metrics.fmt_age(cfg.gold_threshold_sec)} without a data write. A quiet order "
               "flow means no new order events, not a fault.")
    frame = pd.DataFrame({
        "Signal": [metrics.SIGNAL_LABELS[r.signal] for r in snap.freshness],
        "Table": [r.table or "" for r in snap.freshness],
        "Version": [str(r.version) if r.version is not None else "" for r in snap.freshness],
        "Status": [r.status for r in snap.freshness],
        "Time (UTC)": [metrics.fmt_ts_second(r.ts).removesuffix(" UTC") for r in snap.freshness],
        "Age": [metrics.fmt_age(r.age_sec) for r in snap.freshness],
        "Detail": [metrics.freshness_text(r, cfg.gold_interval_sec) for r in snap.freshness],
    })
    st.dataframe(frame, hide_index=True)


def render(snap: Snapshot, cfg: Config) -> None:
    if snap.error is not None:
        # F6: one banner, numbers hidden (never shown as current), class name only.
        st.error(f"Lake not reachable / access denied ({snap.error}). Numbers are hidden until the next "
                 "successful refresh.")
        st.subheader(T_FRESHNESS)
        st.markdown(f"Last successful refresh: {metrics.fmt_ts_second(snap.last_success_ts)} · "
                    f"next attempt in ≤ {cfg.refresh_sec} s")
        return
    st.caption(metrics.date_range_caption(snap.date_range))  # M11 / F14: must stay the first caption
    _tiles(snap, cfg)
    _revenue_over_time(snap, cfg)
    left, right = st.columns(2)
    with left:
        _breakdown(snap, cfg, T_CATEGORY, DIM_PRODUCT, snap.revenue_by_category, "Category", snap.unknown_product_rows)
    with right:
        _breakdown(snap, cfg, T_COUNTRY, DIM_CUSTOMER, snap.revenue_by_country, "Country",
                   snap.unknown_customer_rows)
    _order_flow(snap, cfg)
    _status_distribution(snap, cfg)
    _freshness(snap, cfg)
    st.caption(f"Page refreshed {metrics.fmt_ts_second(snap.refreshed_ts)} in {snap.duration_ms} ms · auto-refresh "
               f"every {cfg.refresh_sec} s while this page is open · gold only, read-only")


# ---- script ----------------------------------------------------------------------------------------------------------

st.set_page_config(page_title="Shop dashboard", layout="wide")
st.title("Shop dashboard")
st.markdown("Gold layer of the mini data platform · all time = since the last clean start · amounts without "
            "currency symbol · all times UTC")

try:
    CFG = load_config()
except ConfigError as exc:
    st.error(f"Configuration error: {exc.variable}")
    st.stop()
setup_logging(CFG.log_level)


@st.fragment(run_every=CFG.refresh_sec)
def _body() -> None:
    # The fragment reruns only this function every DASHBOARD_REFRESH_SEC (timer in the browser, probe P7): scroll
    # position stays, no rerun loop, no background thread.
    snap = _shared_cache(CFG.cache_key(), CFG).snapshot()
    st.session_state[SNAPSHOT_KEY] = snap
    render(snap, CFG)


_body()
