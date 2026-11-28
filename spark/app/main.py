"""Process lifecycle: config, Schema Registry start-up wait, queries, signals, exit codes (ADR 0004 section 6).

Exit codes: 0 = graceful stop (SIGTERM/SIGINT) or all queries finished in availableNow mode; 1 = any query failed,
new schema version, SR outage beyond the runtime retries, start-up type-map mismatch, JVM gone; 2 = configuration.
Docker's `unless-stopped` policy restarts after 1 and 2; the job resumes from its checkpoints.
"""

from __future__ import annotations

import logging
import os
import re
import signal
import sys
import threading
import time
from types import FrameType

import pyspark

from .config import Config, ConfigError, load_config
from .decode import DecodePlan, StartupError, make_plan
from .job import FLOW_QUERIES, Job
from .listener import HealthListener, Heartbeats, WindowCounts
from .registry import RegistryUnavailable, SchemaRegistryClient, StopRequested
from .session import build_session
from .writer import LakeWriter

log = logging.getLogger("spark_job")

# One budget for draining ALL queries (not per query), and a hard watchdog below compose's stop_grace_period (60 s):
# a graceful stop must end before Docker sends SIGKILL (AC11), even if a stop() hangs up to stopTimeout.
DRAIN_BUDGET_SEC = 30.0
SHUTDOWN_WATCHDOG_SEC = 50.0
POLL_SEC = 2


class _UtcFormatter(logging.Formatter):
    """`<ISO time> <LEVEL> <message>` with a UTC timestamp, like the consumer (Task 3 K7)."""

    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:  # noqa: N802 (stdlib name)
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z"


def setup_logging(level: str = "INFO") -> None:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8", line_buffering=True)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(_UtcFormatter("%(asctime)s %(levelname)s %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    # py4j logs every callback-server connection at INFO; it would drown the progress lines.
    logging.getLogger("py4j").setLevel(logging.WARNING)


class StopFlag:
    def __init__(self) -> None:
        self._event = threading.Event()
        self.signal_name = ""

    def install(self) -> None:
        # Installed again after the SparkSession exists: PySpark replaces the SIGINT handler when it starts.
        signal.signal(signal.SIGTERM, self._handle)
        signal.signal(signal.SIGINT, self._handle)

    def _handle(self, signum: int, _frame: FrameType | None) -> None:
        self.signal_name = signal.Signals(signum).name
        if not self._event.is_set():
            watchdog = threading.Timer(SHUTDOWN_WATCHDOG_SEC, _force_exit, args=(self.signal_name,))
            watchdog.daemon = True
            watchdog.start()
        self._event.set()

    def is_set(self) -> bool:
        return self._event.is_set()


def _force_exit(signal_name: str) -> None:
    """Last resort: the drain or a query stop hung. Exit before Docker's SIGKILL so the log says why; the checkpoints
    stay consistent (an interrupted batch is re-run on the next start and its Delta writes are skipped by their txn
    ids, ADR 0005 5.2)."""
    log.error("graceful stop after %s exceeded %.0f s, forcing exit", signal_name, SHUTDOWN_WATCHDOG_SEC)
    for handler in logging.getLogger().handlers:
        handler.flush()
    os._exit(1)


def _failure_summary(exc: BaseException | None) -> str:
    """Exception class + first line, never a row value: our own exceptions carry ids/subjects only, and with ANSI
    off Spark does not put values into cast errors. Cut to 300 chars as a second guard."""
    if exc is None:
        return "terminated without exception"
    text = str(getattr(exc, "desc", None) or exc)
    classes = re.findall(r"\b([A-Za-z_][A-Za-z0-9_]*(?:Exception|Error|SchemaVersion))\b", text)
    cls = classes[-1] if classes else type(exc).__name__
    first = text.strip().splitlines()[0] if text.strip() else ""
    return f"{cls}: {first[:300]}"


def _load_decode_plans(cfg: Config, registry: SchemaRegistryClient) -> dict[str, DecodePlan]:
    plans = {}
    for topic in cfg.topics:
        versions = registry.wait_for_versions(f"{topic}-value")
        plans[topic] = make_plan(topic, versions)
        log.info(
            "schemas topic=%s subject=%s known_ids=%s target_version=%d target_id=%d",
            topic,
            plans[topic].subject,
            ",".join(str(i) for i in sorted(plans[topic].known_ids)),
            plans[topic].target.version,
            plans[topic].target.schema_id,
        )
    return plans


def _stop_queries(queries: list, drain: bool) -> None:
    """Order-flow queries first (they read bronze/orders), then changes_*. With drain=True each query is
    stopped between triggers, so a graceful stop never leaves a half-written batch. The drain budget is shared by all
    queries: once it is used up, the remaining queries are stopped at once (stop() interrupts a running batch)."""
    ordered = [q for q in queries if q.name in FLOW_QUERIES] + [q for q in queries if q.name not in FLOW_QUERIES]
    deadline = time.monotonic() + DRAIN_BUDGET_SEC
    for q in ordered:
        try:
            if drain:
                while q.isActive and q.status.get("isTriggerActive") and time.monotonic() < deadline:
                    time.sleep(0.1)
            q.stop()
        except Exception as exc:  # a failing stop must not prevent stopping the others
            log.warning("stopping query %s failed (%s)", q.name, type(exc).__name__)


def _first_failed(queries: list) -> tuple[str, BaseException | None] | None:
    for q in queries:
        if not q.isActive:
            return q.name, q.exception()
    return None


def _run_continuous(job: Job, stop: StopFlag, heartbeats: Heartbeats) -> int:
    names = job.changes_query_names() + job.flow_query_names(include_console=True)
    heartbeats.expect(names)
    heartbeats.starting()  # covers the time until the first listener event
    queries = job.start_changes() + job.start_order_flow(include_console=True)
    log.info("queries started: %s", ",".join(q.name for q in queries))
    while True:
        if stop.is_set():
            log.info("stop requested (%s), draining %d queries", stop.signal_name, len(queries))
            _stop_queries(queries, drain=True)
            return 0
        failed = _first_failed(queries)
        if failed is not None:
            name, exc = failed
            log.error("query %s failed: %s", name, _failure_summary(exc))
            _stop_queries([q for q in queries if q.name != name], drain=False)
            return 1
        try:
            job.spark.streams.awaitAnyTermination(POLL_SEC)
        except Exception:  # noqa: S110 – the failed query is reported by _first_failed on the next pass
            pass


def _await_all(queries: list, stop: StopFlag) -> int | None:
    """availableNow: wait until every query finished; returns an exit code on stop/failure, None on success."""
    for q in queries:
        while q.isActive:
            if stop.is_set():
                log.info("stop requested (%s) during availableNow run", stop.signal_name)
                _stop_queries(queries, drain=True)
                return 0
            try:
                q.awaitTermination(POLL_SEC)
            except Exception:  # noqa: S110 – checked below
                pass
        exc = q.exception()
        if exc is not None:
            log.error("query %s failed: %s", q.name, _failure_summary(exc))
            _stop_queries(queries, drain=False)
            return 1
    return None


def _run_available_now(job: Job, stop: StopFlag, heartbeats: Heartbeats) -> int:
    # The order flow reads bronze/orders, so it runs after the changes queries finished; the update-mode console
    # query is pointless in a one-shot run (ADR 0004 section 6).
    heartbeats.expect(job.changes_query_names() + job.flow_query_names(include_console=False))
    heartbeats.starting()
    rc = _await_all(job.start_changes(), stop)
    if rc is not None:
        return rc
    rc = _await_all(job.start_order_flow(include_console=False), stop)
    if rc is not None:
        return rc
    # Listener events are asynchronous; give the last progress line a moment to reach the log.
    time.sleep(2)
    log.info("availableNow run finished, all queries terminated")
    return 0


def main() -> int:
    setup_logging()
    try:
        cfg = load_config(os.environ)
    except ConfigError as exc:
        log.error("config error: %s", exc)
        return 2
    logging.getLogger().setLevel(cfg.log_level)

    stop = StopFlag()
    stop.install()
    heartbeats = Heartbeats()
    heartbeats.reset()
    heartbeats.starting()
    log.info(cfg.summary(pyspark.__version__))

    registry = SchemaRegistryClient(cfg.schema_registry_url, should_stop=stop.is_set, on_wait=heartbeats.starting)
    try:
        decode_plans = _load_decode_plans(cfg, registry)
    except StopRequested:
        log.info("stop requested (%s) while waiting for schema registry", stop.signal_name)
        return 0
    except (StartupError, RegistryUnavailable) as exc:
        log.error("start-up failed: %s", exc)
        return 1

    spark = None
    try:
        spark = build_session(cfg.master)
        stop.install()
        windows = WindowCounts()
        job = Job(spark, cfg, registry, LakeWriter(cfg.lake_root, cfg.output_format), windows)
        job.build(decode_plans)
        # Before any query starts (ADR 0005 5.1): the order-flow Delta source needs bronze/orders to exist.
        job.create_tables()
        spark.streams.addListener(HealthListener(heartbeats, windows, FLOW_QUERIES))
        if stop.is_set():
            return 0
        rc = _run_available_now(job, stop, heartbeats) if cfg.available_now else _run_continuous(job, stop, heartbeats)
        if rc == 0:
            log.info("stopped cleanly")
        return rc
    except StartupError as exc:
        log.error("start-up failed: %s", exc)
        return 1
    except Exception as exc:  # JVM gone (OOM exit), py4j errors, anything unexpected: restart via the policy
        log.error("job failed: %s", _failure_summary(exc))
        return 1
    finally:
        if spark is not None:
            try:
                spark.stop()
            except Exception:  # noqa: S110 – the JVM may already be gone
                pass
