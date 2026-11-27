"""Heartbeats and the order-flow progress lines, driven by a StreamingQueryListener (ADR 0004 section 6).

The listener runs on the py4j callback thread. Each query touches `<HEALTH_DIR>/<query name>` on progress AND idle
events, so a query without new data still proves it is alive (idle events come every
`spark.sql.streaming.noDataProgressEventInterval`). Idle events carry no query name, only the id, hence the id map.

Progress lines for `changes_*` are logged by the batch handler (it knows written/quarantined/tombstones); the
order-flow lines are logged here because `input=` must be the change rows the query READ (S10 addendum), which only
the progress event knows. The handler stores the number of windows per batch for this.
"""

from __future__ import annotations

import logging
import os
import threading
from pathlib import Path

from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.streaming.listener import (
    QueryIdleEvent,
    QueryProgressEvent,
    QueryStartedEvent,
    QueryTerminatedEvent,
)

from .healthcheck import EXPECTED_FILE, HEALTH_DIR, STARTING_FILE

log = logging.getLogger("spark_job.progress")


class Heartbeats:
    def __init__(self, health_dir: str = HEALTH_DIR) -> None:
        self.dir = Path(health_dir)

    def reset(self) -> None:
        # /tmp survives a container restart: stale files of the previous run must not count as fresh or as expected.
        self.dir.mkdir(parents=True, exist_ok=True)
        for entry in self.dir.iterdir():
            if entry.is_file():
                entry.unlink()

    def touch(self, name: str) -> None:
        try:
            path = self.dir / name
            path.touch(exist_ok=True)
            os.utime(path, None)
        except OSError as exc:  # a heartbeat must never break a batch
            log.warning("heartbeat %s not written (%s)", name, type(exc).__name__)

    def starting(self) -> None:
        self.touch(STARTING_FILE)

    def expect(self, names: list[str]) -> None:
        (self.dir / EXPECTED_FILE).write_text("".join(f"{n}\n" for n in names), encoding="utf-8")


class WindowCounts:
    """batch handler -> listener hand-off of `windows=` per (query, batch). Progress is posted after the batch's
    sink (our handler) finished, so the entry is always there when the event arrives."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._data: dict[tuple[str, int], int] = {}

    def put(self, query: str, batch_id: int, windows: int) -> None:
        with self._lock:
            self._data[(query, batch_id)] = windows

    def pop(self, query: str, batch_id: int) -> int:
        with self._lock:
            # Drop older keys of this query as well, so the map cannot grow when an event is missed.
            for key in [k for k in self._data if k[0] == query and k[1] < batch_id]:
                del self._data[key]
            return self._data.pop((query, batch_id), 0)


class HealthListener(StreamingQueryListener):
    def __init__(self, heartbeats: Heartbeats, windows: WindowCounts, flow_queries: frozenset[str]) -> None:
        self._hb = heartbeats
        self._windows = windows
        self._flow = flow_queries
        self._names: dict[str, str] = {}

    def onQueryStarted(self, event: QueryStartedEvent) -> None:  # noqa: N802 (PySpark API names)
        if event.name:
            self._names[str(event.id)] = event.name
            self._hb.touch(event.name)

    def onQueryProgress(self, event: QueryProgressEvent) -> None:  # noqa: N802
        progress = event.progress
        name = progress.name
        if not name:
            return
        self._names[str(progress.id)] = name
        self._hb.touch(name)
        if name in self._flow:
            windows = self._windows.pop(name, progress.batchId)
            if progress.numInputRows > 0 or windows > 0:
                watermark = (progress.eventTime or {}).get("watermark", "none")
                duration = (progress.durationMs or {}).get("triggerExecution", -1)
                log.info(
                    "progress query=%s batch=%d input=%d windows=%d watermark=%s duration_ms=%d",
                    name,
                    progress.batchId,
                    progress.numInputRows,
                    windows,
                    watermark,
                    duration,
                )

    def onQueryIdle(self, event: QueryIdleEvent) -> None:  # noqa: N802
        name = self._names.get(str(event.id))
        if name:
            self._hb.touch(name)

    def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:  # noqa: N802
        pass
