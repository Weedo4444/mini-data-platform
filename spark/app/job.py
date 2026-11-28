"""Query wiring and the foreachBatch handlers (ADR 0004 section 4: five queries, one checkpoint each).

| query                   | source                              | mode   | writes                                              |
|-------------------------|-------------------------------------|--------|-----------------------------------------------------|
| changes_<table> (x3)    | Kafka, one topic each               | append | bronze/quarantine/<t>, bronze/<t>, MERGE silver/<t> |
| order_flow_1m           | Delta stream on bronze/orders       | append | gold/agg_order_flow_1m + console closed windows     |
| order_flow_1m_console   | same Delta stream                   | update | console only (open windows, demo)                   |

Task 5 (ADR 0005 5.1-5.4): every Delta table the stream writes is created at start-up (quarantine lazily on its first
rows), and every write is idempotent per (StreamingQuery.id, output, batchId).
"""

from __future__ import annotations

import logging
import re
import threading
import time
from collections import Counter
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import DataStreamWriter, StreamingQuery

from . import aggregate
from .config import Config, table_of
from .decode import DecodePlan
from .listener import WindowCounts
from .registry import SchemaRegistryClient
from .silver import SilverMerger
from .transform import (
    KIND_CHANGE,
    KIND_QUARANTINE,
    KIND_TOMBSTONE,
    ORDERS_SAMPLE_COLUMNS,
    TablePlan,
    build_changes_frame,
    changes_output,
    decoded_frame,
    make_table_plan,
    quarantine_output,
)
from .typemap import TYPE_MAP
from .writer import BRONZE, ORDER_FLOW, QUARANTINE, LakeWriter, VersionTracker, output_label

log = logging.getLogger("spark_job")

ORDER_FLOW_QUERY = "order_flow_1m"
ORDER_FLOW_CONSOLE_QUERY = "order_flow_1m_console"
FLOW_QUERIES = frozenset({ORDER_FLOW_QUERY, ORDER_FLOW_CONSOLE_QUERY})
# The first batch may start before `start()` returns in Python; it waits for the id this long (ADR 0005 5.2).
QUERY_ID_TIMEOUT_SEC = 120.0


class QueryIdHolder:
    """Hands `StreamingQuery.id` to a foreachBatch handler (ADR 0005 5.2, probe D11).

    The id is the stable txn app id (A1): persisted in the checkpoint, the same across restarts, new after a
    checkpoint is deleted. `runId` would change on every start and turn every replay into a duplicate. The driver
    sets it right after `start()`; only the first batch thread can ever wait for it.
    """

    def __init__(self) -> None:
        self._event = threading.Event()
        self._id: str | None = None

    def set(self, query_id: str) -> None:
        self._id = query_id
        self._event.set()

    def get(self, timeout: float = QUERY_ID_TIMEOUT_SEC) -> str:
        if not self._event.wait(timeout):
            raise RuntimeError(f"query id not available after {timeout:.0f} s")
        assert self._id is not None
        return self._id

    def app_id(self, output: str, table: str | None = None) -> str:
        return f"{self.get()}:{output_label(output, table)}"


def _start(writer: DataStreamWriter, holder: QueryIdHolder) -> StreamingQuery:
    query = writer.start()
    holder.set(str(query.id))
    return query


class NewSchemaVersion(Exception):
    """A schema id registered for this topic after the plan was built: fail the batch before any write, exit 1 and
    let the restart rebuild the decoder with the new id and the new target (ADR 0004 O5.1)."""


# ---- sources -----------------------------------------------------------------------------------------------------
def kafka_stream(spark: SparkSession, cfg: Config, topic: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
        # subscribePattern (not subscribe) tolerates a topic that does not exist yet on a clean start (AC15).
        .option("subscribePattern", "^" + re.escape(topic) + "$")
        .option("startingOffsets", cfg.starting_offsets)
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", str(cfg.max_offsets_per_trigger))
        # ~30 s of tolerance for a broker restart (AC20) instead of the default 3 x 10 ms.
        .option("fetchOffset.numRetries", "10")
        .option("fetchOffset.retryIntervalMs", "3000")
        .option("includeHeaders", "false")
        .load()
    )


# ---- changes_<table> handler -------------------------------------------------------------------------------------
class ChangesHandler:
    """foreachBatch handler of one changes_<table> query: classify, resolve unknown ids, write, log (S10).

    Write order per batch (L10, ADR 0005 5.2): quarantine append -> bronze append -> silver MERGE. A crash between
    bronze and silver re-runs the batch: bronze is skipped by its txn id, silver runs (its txn was not recorded).
    """

    def __init__(
        self,
        plan: TablePlan,
        writer: LakeWriter,
        registry: SchemaRegistryClient,
        console_rows: int,
        query_id: QueryIdHolder | None = None,
    ) -> None:
        self.plan = plan
        self.writer = writer
        self.registry = registry
        self.console_rows = console_rows if plan.table == "orders" else 0  # never print customers/products rows
        self.query_id = query_id or QueryIdHolder()
        self.silver = SilverMerger(writer, plan.spec, tuple(name for name, _ in plan.unmapped))
        self.versions = VersionTracker()
        # Quarantine is created lazily (AC4: "only after the first quarantined row"); cached so the existence check
        # costs one Delta log lookup per run, not per batch.
        self._quarantine_exists = False

    def _append(self, frame: DataFrame, output: str, batch_id: int) -> None:
        """Idempotent append + the optional L11 WARNING when Delta skipped it as an already committed batch."""
        spark = frame.sparkSession
        path = self.writer.path(output, self.plan.table)
        before = self.versions.before(spark, path)
        self.writer.append(frame, output, self.plan.table, self.query_id.app_id(output, self.plan.table), batch_id)
        _, committed = self.versions.after(spark, path, before)
        if not committed:
            layer = "bronze/quarantine" if output == QUARANTINE else output
            log.warning("duplicate batch skipped query=%s batch=%d table=%s/%s", self.plan.query_name, batch_id,
                        layer, self.plan.table)

    def _resolve_unknown_ids(self, frame: DataFrame) -> dict[int, str]:
        """Runs BEFORE any write. Returns final quarantine texts for ids that must stay quarantined."""
        rows = (
            frame.where(F.col("quarantine_reason_code") == "unknown_schema_id")
            .select("kafka_value_schema_id")
            .distinct()
            .collect()
        )
        overrides: dict[int, str] = {}
        subject = self.plan.decode.subject
        for row in rows:
            sid = row[0]
            if sid is None:
                continue
            subjects = self.registry.subjects_of_id(int(sid))
            if subjects is None:
                continue  # 404: final reason "unknown schema id <id>"; not cached, a later registration is seen
            if subject in subjects:
                log.error("new schema id %d for %s, restarting to rebuild the decoder", sid, subject)
                raise NewSchemaVersion(f"new schema id {sid} for {subject}")
            # Impossible with TopicNameStrategy; quarantining (not failing) prevents a restart loop.
            overrides[int(sid)] = f"schema id {sid} not registered under {subject}"
        return overrides

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        started = time.monotonic()
        frame = batch.persist()
        try:
            counts = {r["_kind"]: r["count"] for r in frame.groupBy("_kind").count().collect()}
            total = sum(counts.values())
            if total == 0:
                return
            quarantined = counts.get(KIND_QUARANTINE, 0)
            written = counts.get(KIND_CHANGE, 0)
            tombstones = counts.get(KIND_TOMBSTONE, 0)
            name = self.plan.query_name
            reasons: Counter[str] = Counter()
            if quarantined:
                overrides = self._resolve_unknown_ids(frame)
                q = quarantine_output(frame, batch_id)
                for sid, text in overrides.items():
                    q = q.withColumn(
                        "quarantine_reason",
                        F.when(
                            (F.col("quarantine_reason_code") == "unknown_schema_id")
                            & (F.col("kafka_value_schema_id") == sid),
                            F.lit(text),
                        ).otherwise(F.col("quarantine_reason")),
                    )
                for r in q.groupBy("quarantine_reason_code").count().collect():
                    reasons[r[0]] = r[1]
                if not self._quarantine_exists:
                    self.writer.create_table(q.sparkSession, QUARANTINE, self.plan.table, q.schema)
                    self._quarantine_exists = True
                self._append(q, QUARANTINE, batch_id)
            if written:
                changes = changes_output(frame, self.plan, batch_id)
                self._append(changes, BRONZE, batch_id)
                self.silver.apply(changes, name, self.query_id.app_id("silver", self.plan.table), batch_id)
                if self.console_rows:
                    print(f"orders sample query={name} batch={batch_id} rows<={self.console_rows}", flush=True)
                    changes.select(*ORDERS_SAMPLE_COLUMNS).orderBy("kafka_offset").show(
                        self.console_rows, truncate=False
                    )
            if quarantined:
                log.warning(
                    "quarantine query=%s batch=%d count=%d reasons=%s",
                    name,
                    batch_id,
                    quarantined,
                    ",".join(f"{k}={v}" for k, v in sorted(reasons.items())),
                )
            if tombstones:
                log.warning("tombstones query=%s batch=%d count=%d", name, batch_id, tombstones)
            log.info(
                "progress query=%s batch=%d input=%d written=%d quarantined=%d tombstones=%d duration_ms=%d",
                name,
                batch_id,
                total,
                written,
                quarantined,
                tombstones,
                int((time.monotonic() - started) * 1000),
            )
        finally:
            # Blocking: the cached blocks are gone before the next batch of this query starts, so cache memory never
            # stacks up across batches in the 2 GB container.
            frame.unpersist(blocking=True)


# ---- order-flow handler ------------------------------------------------------------------------------------------
class OrderFlowHandler:
    def __init__(self, query_name: str, writer: LakeWriter | None, windows: WindowCounts,
                 query_id: QueryIdHolder | None = None) -> None:
        self.query_name = query_name
        self.writer = writer  # None = console only (order_flow_1m_console)
        self.windows = windows
        self.query_id = query_id or QueryIdHolder()
        self.versions = VersionTracker()

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        out = aggregate.with_batch_id(batch, batch_id).persist()
        try:
            n = out.count()
            self.windows.put(self.query_name, batch_id, n)
            if n == 0:
                return
            if self.writer is not None:
                path = self.writer.path(ORDER_FLOW)
                before = self.versions.before(out.sparkSession, path)
                self.writer.append(out, ORDER_FLOW, None, self.query_id.app_id(ORDER_FLOW), batch_id)
                _, committed = self.versions.after(out.sparkSession, path, before)
                if not committed:
                    log.warning("duplicate batch skipped query=%s batch=%d table=gold/agg_order_flow_1m",
                                self.query_name, batch_id)
                label = "closed windows (final)"
            else:
                label = "open windows (update)"
            print(f"{self.query_name} batch={batch_id} {label}", flush=True)
            out.select(*aggregate.CONSOLE_COLUMNS).orderBy("window_start").show(max(n, 1), truncate=False)
        finally:
            out.unpersist(blocking=True)


# ---- job ---------------------------------------------------------------------------------------------------------
@dataclass
class Job:
    spark: SparkSession
    cfg: Config
    registry: SchemaRegistryClient
    writer: LakeWriter
    windows: WindowCounts
    table_plans: list[TablePlan] = field(default_factory=list)
    _frames: dict[str, DataFrame] = field(default_factory=dict)

    def build(self, decode_plans: dict[str, DecodePlan]) -> None:
        """Build every streaming plan (no query started yet). Raises StartupError on a type-map/target mismatch."""
        for topic in self.cfg.topics:
            table = table_of(topic)
            decoded = decoded_frame(kafka_stream(self.spark, self.cfg, topic), decode_plans[topic])
            plan = make_table_plan(table, TYPE_MAP[table], decode_plans[topic], decoded)
            for column, spark_type in plan.unmapped:
                log.warning("unmapped column %s.%s kept as %s", table, column, spark_type)
            self.table_plans.append(plan)
            self._frames[table] = build_changes_frame(decoded, plan)

    @property
    def has_order_flow(self) -> bool:
        return any(p.table == "orders" for p in self.table_plans)

    def create_tables(self) -> None:
        """ADR 0005 5.1 (A3): bronze + silver of every table exist before any query starts, so the order-flow Delta
        source never starts on a missing path and a first batch of only `d` rows can MERGE. The schemas come from the
        streaming plans (known before `start()`, no data needed)."""
        for plan in self.table_plans:
            bronze_schema = changes_output(self._frames[plan.table], plan, 0).schema
            self.writer.create_table(self.spark, BRONZE, plan.table, bronze_schema)
            SilverMerger(self.writer, plan.spec, tuple(n for n, _ in plan.unmapped)).create(self.spark, bronze_schema)

    def changes_query_names(self) -> list[str]:
        return [p.query_name for p in self.table_plans]

    def flow_query_names(self, include_console: bool) -> list[str]:
        if not self.has_order_flow:
            return []
        return [ORDER_FLOW_QUERY] + ([ORDER_FLOW_CONSOLE_QUERY] if include_console else [])

    def _trigger(self, writer: DataStreamWriter) -> DataStreamWriter:
        if self.cfg.available_now:
            return writer.trigger(availableNow=True)
        return writer.trigger(processingTime=f"{self.cfg.trigger_interval_sec} seconds")

    def _checkpoint(self, name: str) -> str:
        return f"{self.cfg.checkpoint_root}/{name}"

    def start_changes(self) -> list[StreamingQuery]:
        queries = []
        for plan in self.table_plans:
            holder = QueryIdHolder()
            handler = ChangesHandler(plan, self.writer, self.registry, self.cfg.console_rows, holder)
            w = (
                self._frames[plan.table]
                .writeStream.queryName(plan.query_name)
                .option("checkpointLocation", self._checkpoint(plan.query_name))
                .outputMode("append")
                .foreachBatch(handler)
            )
            queries.append(_start(self._trigger(w), holder))
        return queries

    def start_order_flow(self, include_console: bool) -> list[StreamingQuery]:
        if not self.has_order_flow:
            return []
        # A8: Delta streaming source on bronze/orders (created by create_tables). No explicit schema (the Delta log
        # carries it) and no skipChangeCommits: the table is append-only, OPTIMIZE commits are dataChange=false.
        path = self.writer.path(BRONZE, "orders")
        queries = []
        for name in self.flow_query_names(include_console):
            source = self.spark.readStream.format("delta").load(path)
            flow = aggregate.order_flow(source, self.cfg.window, self.cfg.watermark)
            persisted = name == ORDER_FLOW_QUERY
            holder = QueryIdHolder()
            handler = OrderFlowHandler(name, self.writer if persisted else None, self.windows, holder)
            w = (
                flow.writeStream.queryName(name)
                .option("checkpointLocation", self._checkpoint(name))
                .outputMode("append" if persisted else "update")
                .foreachBatch(handler)
            )
            queries.append(_start(self._trigger(w), holder))
        return queries
