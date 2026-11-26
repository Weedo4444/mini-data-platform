"""Kafka plumbing: client config, group / on-demand modes, poll loop, stop conditions, lifecycle (ADR 0003 s. 3, 5).

Exit codes: 0 = normal stop (stop condition, end offsets, SIGTERM/SIGINT, closed stdout pipe), 1 = decode error
with CONSUMER_ON_ERROR=fail or a fatal client error (the restart policy takes over), 2 = configuration error.

Delivery (N4, at-least-once): `enable.auto.offset.store=false`; an offset is stored only after its record was
written to stdout (or after a skipped decode error), and the background auto-commit only ever commits stored
offsets. A crash can therefore re-print a few records, never skip one. The on-demand mode never stores or commits.
"""

from __future__ import annotations

import importlib.metadata
import logging
import os
import re
import signal
import sys
import time
from pathlib import Path
from types import FrameType
from typing import Any, Callable

import fastavro
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, KafkaException, Message, TopicPartition
from confluent_kafka import libversion as kafka_libversion

from .config import Config, ConfigError, load_config
from .processor import MessageProcessor
from .registry import SchemaRegistryClient, StopRequested

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_CONFIG = 2

POLL_TIMEOUT_SEC = 1.0  # also bounds the reaction time to SIGTERM (AC13 needs < 10 s)
METADATA_TIMEOUT_SEC = 10.0
CLIENT_ID = "cdc-consumer"

# Fixed path: the compose / image healthcheck reads exactly this file (ADR 0003 section 6 contract).
HEARTBEAT_PATH = Path("/tmp/heartbeat")
HEARTBEAT_MIN_INTERVAL_SEC = 1.0  # rate limit: a from-beginning read polls thousands of messages per second

log = logging.getLogger("consumer")


class Runtime:
    """Stop flag (SIGTERM/SIGINT), fatal-client-error flag and heartbeat file."""

    def __init__(self, heartbeat_path: Path = HEARTBEAT_PATH) -> None:
        self.stop_requested = False
        self.fatal_error: str | None = None
        self.heartbeat_path = heartbeat_path
        self._last_beat = 0.0

    def install_signal_handlers(self) -> None:
        # Python as PID 1 would otherwise ignore SIGTERM, and `docker compose stop` would SIGKILL after the grace
        # period without committing or leaving the group.
        signal.signal(signal.SIGTERM, self._on_signal)
        signal.signal(signal.SIGINT, self._on_signal)

    def _on_signal(self, signum: int, _frame: FrameType | None) -> None:
        if not self.stop_requested:
            log.info("received %s, stopping", signal.Signals(signum).name)
        self.stop_requested = True

    def should_stop(self) -> bool:
        return self.stop_requested or self.fatal_error is not None

    def heartbeat(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self._last_beat < HEARTBEAT_MIN_INTERVAL_SEC:
            return
        try:
            self.heartbeat_path.touch()
        except OSError as exc:  # a broken heartbeat must not stop the printer; the healthcheck will report it
            log.warning("cannot touch heartbeat file %s: %s", self.heartbeat_path, exc)
        self._last_beat = now


class _UtcFormatter(logging.Formatter):
    """K7: `<ISO time> <LEVEL> <message>` with a UTC timestamp like 2026-11-26T10:02:10.700Z."""

    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:  # noqa: N802 (stdlib name)
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z"


def setup_streams_and_logging() -> None:
    # KA4: UTF-8 and line flushing regardless of the host locale (native runs), so `Kraków` never raises and every
    # record reaches a pipe at once (latency AC11). Records go to stdout, everything else to stderr (F5).
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8", line_buffering=True)
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(_UtcFormatter("%(asctime)s %(levelname)s %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)


class RepeatLimiter:
    """At most one WARNING per key per window; the next one reports how many were suppressed.

    librdkafka retries a dead broker several times per second and reports every attempt (~15 errors/s per error
    code). Without a limit, a broker restart (AC22) would flood the service log and bury the decoded events.
    """

    def __init__(self, window_sec: float = 60.0, clock: Callable[[], float] = time.monotonic) -> None:
        self._window = window_sec
        self._clock = clock
        self._last: dict[Any, float] = {}
        self._suppressed: dict[Any, int] = {}

    def warn(self, key: Any, text: str) -> None:
        now = self._clock()
        last = self._last.get(key)
        if last is not None and now - last < self._window:
            self._suppressed[key] = self._suppressed.get(key, 0) + 1
            return
        self._last[key] = now
        repeats = self._suppressed.pop(key, 0)
        suffix = f" ({repeats} similar suppressed in the last {self._window:g} s)" if repeats else ""
        log.warning("%s%s", text, suffix)


class LibrdkafkaLog:
    """Target of the client's `logger` property: librdkafka's own log lines go to DEBUG only.

    Every error condition librdkafka logs (e.g. `FAIL` = connection refused, sent at syslog level 3) is ALSO
    delivered to `error_cb`. Logging both would print each failure twice, once as ERROR, so `error_cb` is the single,
    rate-limited WARNING path, and the raw lines stay available with LOG_LEVEL=DEBUG. A plain object with `log()`
    is enough for confluent-kafka (it calls `logger.log(level, "%s [%s] %s", facility, name, message)`).
    """

    def __init__(self) -> None:
        self._log = logging.getLogger("librdkafka")

    def log(self, level: int, msg: str, *args: Any) -> None:
        self._log.debug(msg, *args)


def make_error_cb(runtime: Runtime, limiter: RepeatLimiter) -> Callable[[KafkaError], None]:
    def on_error(err: KafkaError) -> None:
        # Broker restarts (AC22) surface here as transient errors; librdkafka reconnects by itself, so they are
        # WARNING, never ERROR. A fatal error ends the process (logged once as ERROR by the run loop), and the
        # restart policy creates a fresh client.
        if err.fatal():
            runtime.fatal_error = err.str()
            return
        limiter.warn(("client", err.code()), f"kafka client error: {err.str()}")

    return on_error


def client_config(cfg: Config, runtime: Runtime, limiter: RepeatLimiter | None = None) -> dict[str, Any]:
    return {
        "bootstrap.servers": cfg.bootstrap_servers,
        "group.id": cfg.effective_group_id,
        # Explicit: librdkafka announces a future default change, and Kafka 3.7 has no GA KIP-848 protocol.
        "group.protocol": "classic",
        "client.id": CLIENT_ID,
        "auto.offset.reset": cfg.auto_offset_reset,
        "enable.auto.commit": not cfg.from_beginning,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
        # A regex subscription is re-evaluated on every metadata refresh; the 300 s default would delay a new CDC
        # topic (clean start, AC18) by up to 5 minutes.
        "topic.metadata.refresh.interval.ms": 15000,
        # Caps the prefetch buffer (default 64 MB) so a from-beginning read stays far below mem_limit 256m.
        "queued.max.messages.kbytes": 16384,
        "error_cb": make_error_cb(runtime, limiter or RepeatLimiter()),
        "logger": LibrdkafkaLog(),
    }


def _tp_name(tp: TopicPartition) -> str:
    return f"{tp.topic}[{tp.partition}]"


class EndTracker:
    """CONSUMER_EXIT_AT_END: end offset per partition = high watermark taken at start (on-demand) or at assignment
    (group mode). A partition is done when the next offset to read is >= its end; an empty one is done at once."""

    def __init__(self, cfg: Config) -> None:
        self._cfg = cfg
        self._ends: dict[tuple[str, int], int] = {}
        self._done: set[tuple[str, int]] = set()
        self._pending: dict[tuple[str, int], TopicPartition] = {}

    def add(self, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            self._pending[(tp.topic, tp.partition)] = TopicPartition(tp.topic, tp.partition)

    def remove(self, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            key = (tp.topic, tp.partition)
            self._pending.pop(key, None)
            self._ends.pop(key, None)
            self._done.discard(key)

    def resolve(self, consumer: Consumer) -> None:
        """Fetch the end offsets of newly added partitions. Runs in the main loop, not in the rebalance callback,
        so a slow broker call never blocks the group protocol."""
        for key, tp in list(self._pending.items()):
            try:
                low, high = consumer.get_watermark_offsets(tp, timeout=METADATA_TIMEOUT_SEC)
                start = low
                if not self._cfg.from_beginning:
                    committed = consumer.committed([tp], timeout=METADATA_TIMEOUT_SEC)[0].offset
                    if committed >= 0:
                        start = committed
                    elif self._cfg.auto_offset_reset == "latest":
                        start = high
            except KafkaException as exc:
                log.warning("cannot read end offset of %s yet (%s), retrying", _tp_name(tp), exc)
                continue
            del self._pending[key]
            self._ends[key] = high
            if start >= high:
                self._done.add(key)
            log.info("exit at end: %s end offset %d (start %d)", _tp_name(tp), high, start)

    def consumed(self, topic: str, partition: int, offset: int) -> None:
        key = (topic, partition)
        end = self._ends.get(key)
        if end is not None and offset + 1 >= end:
            self._done.add(key)

    def refresh_positions(self, consumer: Consumer) -> None:
        # position() is local (no broker call). It also covers offsets that never arrive as messages (control
        # records of transactional producers), which `consumed()` alone would wait for forever.
        open_keys = [k for k in self._ends if k not in self._done]
        if not open_keys:
            return
        for tp in consumer.position([TopicPartition(t, p) for t, p in open_keys]):
            if tp.offset >= 0 and tp.offset >= self._ends[(tp.topic, tp.partition)]:
                self._done.add((tp.topic, tp.partition))

    def all_done(self) -> bool:
        return bool(self._ends) and not self._pending and len(self._done) == len(self._ends)


class Runner:
    def __init__(
        self,
        cfg: Config,
        consumer: Consumer,
        processor: MessageProcessor,
        runtime: Runtime,
        limiter: RepeatLimiter | None = None,
    ) -> None:
        self.cfg = cfg
        self.consumer = consumer
        self.processor = processor
        self.runtime = runtime
        self.ends = EndTracker(cfg) if cfg.exit_at_end else None
        self.group_mode = not cfg.from_beginning
        self.limiter = limiter or RepeatLimiter()

    # ---- subscription ----------------------------------------------------------------------------------------
    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        log.info("assigned: %s", ", ".join(_tp_name(tp) for tp in partitions) or "(none)")
        if self.ends is not None:
            self.ends.add(partitions)

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # The pattern subscription rebalances whenever a new CDC topic appears: commit what was printed so the
        # next owner (usually this process again) resumes exactly there.
        log.info("revoked: %s", ", ".join(_tp_name(tp) for tp in partitions) or "(none)")
        self._commit_stored()
        if self.ends is not None:
            self.ends.remove(partitions)

    def _commit_stored(self) -> None:
        try:
            self.consumer.commit(asynchronous=False)
        except KafkaException as exc:
            if exc.args and exc.args[0].code() == KafkaError._NO_OFFSET:
                return  # nothing printed since the last commit
            log.warning("offset commit failed: %s", exc)

    def _start(self) -> bool:
        """Subscribe (group) or assign (on-demand). False = nothing to read, exit normally."""
        if self.group_mode:
            self.consumer.subscribe([self.cfg.topic_pattern], on_assign=self._on_assign, on_revoke=self._on_revoke)
            log.info("subscribed to pattern %s as group %s", self.cfg.topic_pattern, self.cfg.group_id)
            return True
        pattern = re.compile(self.cfg.topic_pattern)
        metadata = self.consumer.list_topics(timeout=METADATA_TIMEOUT_SEC)
        partitions = [
            TopicPartition(name, pid, OFFSET_BEGINNING)
            for name in sorted(metadata.topics)
            if pattern.search(name) and metadata.topics[name].error is None
            for pid in sorted(metadata.topics[name].partitions)
        ]
        if not partitions:
            log.warning("no topic matches %s", self.cfg.topic_pattern)
            return False
        # assign(), not subscribe(): no group join, no committed offsets read or written (ADR 0003 O4).
        self.consumer.assign(partitions)
        log.info("on-demand read from the beginning: %s", ", ".join(_tp_name(tp) for tp in partitions))
        if self.ends is not None:
            self.ends.add(partitions)
        return True

    # ---- main loop ---------------------------------------------------------------------------------------------
    def run(self) -> int:
        try:
            if not self._start():
                return self._shutdown(EXIT_OK)
        except KafkaException as exc:
            log.error("cannot start the consumer: %s", exc)
            return self._shutdown(EXIT_FAIL)

        started = time.monotonic()
        stats = self.processor.stats
        while True:
            if self.runtime.fatal_error is not None:
                log.error("fatal kafka client error: %s", self.runtime.fatal_error)
                return self._shutdown(EXIT_FAIL)
            if self.runtime.stop_requested:
                return self._shutdown(EXIT_OK)
            timeout = POLL_TIMEOUT_SEC
            if self.cfg.max_seconds:
                remaining = self.cfg.max_seconds - (time.monotonic() - started)
                if remaining <= 0:
                    log.info("stopping: CONSUMER_MAX_SECONDS=%d reached", self.cfg.max_seconds)
                    return self._shutdown(EXIT_OK)
                timeout = min(timeout, remaining)
            if self.ends is not None:
                self.ends.resolve(self.consumer)
                if self.ends.all_done():
                    log.info("stopping: end offsets reached")
                    return self._shutdown(EXIT_OK)

            msg = self.consumer.poll(timeout)
            self.runtime.heartbeat()
            if msg is None:
                if self.ends is not None:
                    self.ends.refresh_positions(self.consumer)
                continue
            if msg.error():
                # Per-partition errors (e.g. a topic deleted under the subscription) are informational for a printer.
                err = msg.error()
                self.limiter.warn(("message", err.code(), msg.topic()), f"kafka message error: {err.str()}")
                continue

            code = self._handle(msg)
            if code is not None:
                return self._shutdown(code)
            if self.cfg.max_messages and stats.consumed >= self.cfg.max_messages:
                log.info("stopping: CONSUMER_MAX_MESSAGES=%d reached", self.cfg.max_messages)
                return self._shutdown(EXIT_OK)

    def _handle(self, msg: Message) -> int | None:
        """Process one message. Returns an exit code to stop, or None to continue."""
        stats = self.processor.stats
        topic = msg.topic() or ""
        try:
            outcome = self.processor.process(msg)
        except StopRequested:
            # Stop during a Schema Registry outage: the message is neither printed nor stored, so it is re-read.
            if self.runtime.fatal_error is not None:
                log.error("fatal kafka client error: %s", self.runtime.fatal_error)
                return EXIT_FAIL
            return EXIT_OK
        stats.consumed += 1
        stats.per_topic[topic] += 1

        if outcome.error is not None:
            stats.errors += 1
            if self.cfg.on_error == "fail":
                log.error("stopping: CONSUMER_ON_ERROR=fail")
                return EXIT_FAIL
        else:
            assert outcome.line is not None
            try:
                sys.stdout.write(outcome.line + "\n")
            except BrokenPipeError:
                # `... | head`: the reader is gone. Do not store the unwritten record, and silence the final flush.
                _silence_stdout()
                stats.consumed -= 1
                stats.per_topic[topic] -= 1
                log.info("stopping: stdout closed")
                return EXIT_OK
            stats.printed += 1
            if outcome.tombstone:
                stats.tombstones += 1

        if self.group_mode:
            try:
                self.consumer.store_offsets(message=msg)
            except KafkaException as exc:  # partition revoked meanwhile: the next owner re-reads it (at-least-once)
                log.debug("store_offsets failed for %s: %s", topic, exc)
        if self.ends is not None:
            self.ends.consumed(topic, msg.partition() or 0, msg.offset() or 0)
        return None

    def _shutdown(self, code: int) -> int:
        if self.group_mode and code == EXIT_OK:
            self._commit_stored()
        try:
            # Group mode: leaves the group at once (no 45 s session timeout for the next start).
            # CONSUMER_ON_ERROR=fail (exit 1): close() auto-commits the offsets of the records already PRINTED
            # (they were stored after writing, so committing them is correct); the failing message was never
            # stored, so it is NOT committed and is read again after a restart.
            self.consumer.close()
        except (KafkaException, RuntimeError) as exc:
            log.warning("consumer close failed: %s", exc)
        return code


def _silence_stdout() -> None:
    try:
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())
    except (OSError, ValueError):
        pass


def main() -> int:
    setup_streams_and_logging()
    runtime = Runtime()
    runtime.install_signal_handlers()
    runtime.heartbeat(force=True)

    try:
        cfg = load_config(os.environ)
    except ConfigError as exc:
        log.error("invalid configuration: %s", exc)
        return EXIT_CONFIG
    logging.getLogger().setLevel(cfg.log_level)
    log.info(cfg.summary())
    log.info(
        "versions: confluent-kafka %s, librdkafka %s, fastavro %s",
        importlib.metadata.version("confluent-kafka"),
        kafka_libversion()[0],
        fastavro.__version__,
    )

    registry = SchemaRegistryClient(
        cfg.schema_registry_url, should_stop=runtime.should_stop, on_wait=runtime.heartbeat
    )
    processor = MessageProcessor(registry, cfg.output, cfg.mask_pii)
    limiter = RepeatLimiter()  # shared by error_cb and per-message errors
    try:
        consumer = Consumer(client_config(cfg, runtime, limiter))
    except (KafkaException, ValueError) as exc:
        log.error("cannot create the kafka consumer: %s", exc)
        return EXIT_FAIL

    code = Runner(cfg, consumer, processor, runtime, limiter).run()
    log.info(processor.stats.summary())
    return code
