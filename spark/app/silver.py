"""Silver = current state per primary key, kept in sync by a Delta MERGE per micro-batch (spec F5, L4, L5, L10;
ADR 0005 sections 5.1-5.3, A2, A4).

Runs inside the `changes_<table>` foreachBatch handler, AFTER the bronze append of the same batch (L9 1 relies on
bronze being committed first). The silver projection is ONE function used both to create the empty table at start-up
and to build the MERGE source, so create-time and MERGE-time schemas cannot drift.

MERGE rule (L5, binding):
  1. reduce the batch to the latest change per PK by `kafka_offset` (Delta fails a MERGE when two source rows match
     one target row; per PK the offset order is the commit order, one partition per topic),
  2. guard  G = s.cdc_lsn > t.cdc_lsn                                                       (G1: newer change)
             OR (t.cdc_is_snapshot AND NOT s.cdc_is_snapshot AND s.kafka_offset > t.kafka_offset)  (G2: snapshot race)
  3. matched AND G AND d -> DELETE; matched AND G -> UPDATE *; not matched AND op <> d -> INSERT *; else nothing.

`UPDATE SET *` / `INSERT *` (not an explicit column map) because Delta applies schema evolution in MERGE only to the
star actions: with `schema.autoMerge.enabled` on the query's session an E8 column then reaches silver (L13, A4).
The source therefore holds exactly the silver columns - nothing else would leak into the table.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from .typemap import TableSpec
from .writer import SILVER, LakeWriter, VersionTracker

log = logging.getLogger("spark_job")

# L4: state enrichment kept in silver (orders only); change-only columns stay in bronze.
STATE_COLUMNS = {"customers": (), "products": (), "orders": ("order_date", "is_final_status")}
# L4 lineage block: same 7 columns, same order, at the end of every silver table.
LINEAGE_COLUMNS = ("cdc_op", "cdc_is_snapshot", "cdc_lsn", "cdc_source_ts", "kafka_offset", "ingest_ts",
                   "ingest_batch_id")

# Session confs (ADR 0005 5.2/5.3). Set on the query's CLONED session (`batch_df.sparkSession`, probe D11), never on
# the root session and never in spark-defaults.conf: with autoMerge on, Delta would also evolve schemas of plain
# appends, which must stay impossible in the gold JVM.
TXN_APP_ID = "spark.databricks.delta.write.txnAppId"
TXN_VERSION = "spark.databricks.delta.write.txnVersion"
AUTO_MERGE = "spark.databricks.delta.schema.autoMerge.enabled"

GUARD = (
    "s.cdc_lsn > t.cdc_lsn"
    " OR (t.cdc_is_snapshot AND NOT s.cdc_is_snapshot AND s.kafka_offset > t.kafka_offset)"
)


def _cleaned(table: str, name: str) -> Column:
    # L4 cleaning (E5/M7): ISO-2 country codes upper case without padding; everything else verbatim.
    if table == "customers" and name == "country":
        return F.upper(F.trim(F.col(name))).alias(name)
    return F.col(name)


def silver_columns(spec: TableSpec, unmapped: tuple[str, ...] = ()) -> list[str]:
    """L4 order: business columns (PG order), state enrichment, lineage block, then any E8 column (L13: Delta puts an
    evolved column at the end anyway, so a fresh table and an evolved one agree)."""
    return [c.name for c in spec.columns] + list(STATE_COLUMNS[spec.name]) + list(LINEAGE_COLUMNS) + list(unmapped)


def silver_projection(bronze_rows: DataFrame, spec: TableSpec, unmapped: tuple[str, ...] = ()) -> DataFrame:
    """Bronze change rows -> silver columns (types unchanged: exact decimals, microsecond timestamps)."""
    return bronze_rows.select(*[_cleaned(spec.name, c) for c in silver_columns(spec, unmapped)])


def reduce_latest(rows: DataFrame, pk: str) -> DataFrame:
    """L5 step 2: one row per PK, the highest kafka_offset (unique within the single partition of a CDC topic)."""
    w = Window.partitionBy(pk).orderBy(F.col("kafka_offset").desc())
    return rows.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")


@dataclass(frozen=True)
class MergeResult:
    source_rows: int
    inserted: int
    updated: int
    deleted: int
    version: int | None
    committed: bool  # False = Delta skipped the MERGE because this (app id, batch) was already committed

    @property
    def skipped(self) -> int:
        return self.source_rows - self.inserted - self.updated - self.deleted


def _metric(metrics: dict | None, name: str) -> int:
    try:
        return int((metrics or {}).get(name, 0))
    except (TypeError, ValueError):
        return 0


def merge_batch(session: SparkSession, path: str, source: DataFrame, pk: str, app_id: str, batch_id: int,
                tracker: VersionTracker | None = None) -> MergeResult:
    """L5 steps 2-3 as one Delta commit, idempotent per (app_id, batch_id) via the txn session confs (A2, probe D5).

    `session` must be the query's cloned session (`batch_df.sparkSession`); the txn keys are unset in `finally`
    because Delta 3.2.1 does not reset `txnVersion` by itself - a leftover value would silently skip the next
    unrelated write on that session.
    """
    tracker = tracker or VersionTracker()
    reduced = reduce_latest(source, pk).persist()
    try:
        source_rows = reduced.count()
        before = tracker.before(session, path)
        session.conf.set(AUTO_MERGE, "true")
        session.conf.set(TXN_APP_ID, app_id)
        session.conf.set(TXN_VERSION, str(batch_id))
        try:
            (
                DeltaTable.forPath(session, path).alias("t")
                .merge(reduced.alias("s"), f"t.{pk} = s.{pk}")
                .whenMatchedDelete(condition=f"({GUARD}) AND s.cdc_op = 'd'")
                .whenMatchedUpdateAll(condition=GUARD)
                .whenNotMatchedInsertAll(condition="s.cdc_op <> 'd'")
                .execute()
            )
        finally:
            session.conf.unset(TXN_APP_ID)
            session.conf.unset(TXN_VERSION)
        version, committed = tracker.after(session, path, before)
        metrics: dict | None = None
        if committed:
            row = DeltaTable.forPath(session, path).history(1).select("operationMetrics").first()
            metrics = None if row is None else row[0]
        return MergeResult(
            source_rows=source_rows,
            inserted=_metric(metrics, "numTargetRowsInserted"),
            updated=_metric(metrics, "numTargetRowsUpdated"),
            deleted=_metric(metrics, "numTargetRowsDeleted"),
            version=version,
            committed=committed,
        )
    finally:
        reduced.unpersist(blocking=True)


class SilverMerger:
    """Per-table silver writer used by the changes handler: projection, MERGE, L11 log lines."""

    def __init__(self, writer: LakeWriter, spec: TableSpec, unmapped: tuple[str, ...] = ()) -> None:
        self.writer = writer
        self.spec = spec
        self.unmapped = unmapped
        self.path = writer.path(SILVER, spec.name)
        self.tracker = VersionTracker()

    def create(self, spark: SparkSession, bronze_schema: StructType) -> bool:
        """Empty silver table with exactly the L4 schema, derived from the bronze schema (ADR 0005 5.1)."""
        empty = spark.createDataFrame([], bronze_schema)
        return self.writer.create_table(spark, SILVER, self.spec.name, silver_projection(empty, self.spec,
                                                                                          self.unmapped).schema)

    def apply(self, bronze_rows: DataFrame, query_name: str, app_id: str, batch_id: int) -> MergeResult:
        started = time.monotonic()
        source = silver_projection(bronze_rows, self.spec, self.unmapped)
        result = merge_batch(bronze_rows.sparkSession, self.path, source, self.spec.pk, app_id, batch_id,
                             self.tracker)
        if not result.committed:
            log.warning("duplicate batch skipped query=%s batch=%d table=silver/%s", query_name, batch_id,
                        self.spec.name)
            return result
        log.info(
            "silver query=%s batch=%d source_rows=%d inserted=%d updated=%d deleted=%d skipped=%d version=%s "
            "duration_ms=%d",
            query_name,
            batch_id,
            result.source_rows,
            result.inserted,
            result.updated,
            result.deleted,
            result.skipped,
            result.version,
            int((time.monotonic() - started) * 1000),
        )
        return result
