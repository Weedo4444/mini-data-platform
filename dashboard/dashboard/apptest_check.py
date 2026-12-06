"""Headless page check `python -m dashboard.apptest_check` (T7-AC8/AC9, ADR 0007 s. 9).

Runs the real page with Streamlit's AppTest in this process and checks: no exception element; the data date range
caption is the first caption and comes before the 4 tiles (Revenue / Orders / Avg order value / Cancellation rate);
the 6 panel titles exist; "funnel" appears in no element; every tile value and the date range equal the snapshot the
page rendered (and its probe JSON). On a lake without fact_orders it checks the waiting texts instead.
Prints one summary line. Exit 0 = pass, 1 = fail, 2 = configuration error.
"""

from __future__ import annotations

import os
import sys
import time
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from dashboard import metrics
from dashboard.config import ConfigError, load_config
from dashboard.model import FACT, PANEL_TITLES, SNAPSHOT_KEY, Snapshot, snapshot_to_dict

APP_PATH = str(Path(__file__).resolve().with_name("app.py"))  # /app/dashboard/app.py in the image


def _flatten(node: Any) -> list[Any]:
    """Every element of the rendered page in document order (main area, incl. columns and the fragment)."""
    out = [node]
    children = getattr(node, "children", None)
    if children:
        for key in sorted(children):
            out.extend(_flatten(children[key]))
    return out


def _tiles_from_probe(probe: dict[str, Any]) -> dict[str, str]:
    """Tile texts rebuilt from the probe JSON (decimal strings), independent of the Kpis objects."""
    k = probe["kpis"]
    return {
        "Revenue": metrics.fmt_amount(Decimal(k["revenue"])),
        "Orders": metrics.fmt_count(k["orders"]),
        "Avg order value": (metrics.DASH if k["avg_order_value"] is None
                            else metrics.fmt_amount(Decimal(k["avg_order_value"]))),
        "Cancellation rate": (metrics.DASH if k["cancellation_rate"] is None
                              else metrics.fmt_share(Decimal(k["cancellation_rate"]))),
    }


def run_check(timeout: float = 60) -> tuple[bool, str]:
    from streamlit.testing.v1 import AppTest

    started = time.monotonic()
    at = AppTest.from_file(APP_PATH, default_timeout=timeout).run()
    problems: list[str] = []
    if len(at.exception):
        problems.append(f"exceptions={len(at.exception)}")

    snap: Snapshot | None = at.session_state[SNAPSHOT_KEY] if SNAPSHOT_KEY in at.session_state else None
    if snap is None:
        return False, "apptest failed reason=no_snapshot " + " ".join(problems)
    if snap.error is not None:
        return False, f"apptest failed status=error error={snap.error}"

    elements = _flatten(at._tree.children[0])  # 0 = main area
    kinds = [getattr(e, "type", None) for e in elements]
    funnel = sum(1 for e in elements if "funnel" in str(getattr(e, "proto", "")).lower())
    if funnel:
        problems.append(f"funnel={funnel}")

    subheaders = [s.value for s in at.subheader]
    missing_titles = [t for t in PANEL_TITLES if t not in subheaders]
    if missing_titles:
        problems.append("missing_titles=" + "|".join(missing_titles))

    captions = [e for e in elements if getattr(e, "type", None) == "caption"]
    expected_caption = metrics.date_range_caption(snap.date_range)
    if not captions or captions[0].value != expected_caption:
        problems.append("date_range_caption")

    metric_labels = [m.label for m in at.metric]
    fact_status = snap.tables[FACT].status
    if fact_status in ("ok", "empty"):
        if metric_labels != list(metrics.TILE_LABELS):
            problems.append("tile_labels=" + "|".join(metric_labels))
        else:
            first_caption = kinds.index("caption") if "caption" in kinds else len(kinds)
            if first_caption > kinds.index("metric"):
                problems.append("caption_not_above_tiles")
            shown = {m.label: m.value for m in at.metric}
            assert snap.kpis is not None
            if shown != metrics.tile_values(snap.kpis):
                problems.append("tiles_differ_from_snapshot")
            probe = snapshot_to_dict(snap)
            if shown != _tiles_from_probe(probe):
                problems.append("tiles_differ_from_probe")
            dr = probe["date_range"]
            if dr is not None and dr["from_ts"] is not None and captions:
                for key in ("from_ts", "to_ts", "data_time"):
                    text = metrics.fmt_ts_minute(datetime.fromisoformat(dr[key])).removesuffix(" UTC")
                    if text not in captions[0].value:
                        problems.append(f"date_range_{key}")
    elif fact_status == "missing":
        # T7-AC9: an empty lake shows the waiting texts, no tiles, "no orders yet".
        if metric_labels:
            problems.append("tiles_on_empty_lake")
        waiting = metrics.waiting_gold_text(load_config().gold_interval_sec)
        if waiting not in [i.value for i in at.info]:
            problems.append("waiting_text")
        if expected_caption != metrics.NO_ORDERS_CAPTION:
            problems.append("no_orders_caption")
    else:
        problems.append(f"fact_orders_status={fact_status}")

    elapsed = int((time.monotonic() - started) * 1000)
    if problems:
        return False, f"apptest failed status={snap.status} problems={','.join(problems)} elapsed_ms={elapsed}"
    return True, (f"apptest ok status={snap.status} fact_orders={fact_status} tiles={len(metric_labels)} "
                  f"panels={len(PANEL_TITLES)} funnel=0 elapsed_ms={elapsed}")


def main() -> int:
    try:
        load_config()
    except ConfigError as exc:
        print(f"dashboard config error: {exc}", file=sys.stderr)
        return 2
    try:
        ok, line = run_check()
    except Exception as exc:  # noqa: BLE001 - one summary line and a defined exit code, never a traceback with env
        ok, line = False, f"apptest failed error={type(exc).__name__}"
    print(line)
    return 0 if ok else 1


if __name__ == "__main__":
    rc = main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(rc)  # R1: a native teardown problem must never change the exit code (ADR 0007 s. 4)
