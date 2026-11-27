"""The single place where root, format, path and write mode of every persisted output are chosen (spec F10, MA5).

Task 5 (spec L1-L3, L10; ADR 0005 sections 4, 5.1, 5.2): Delta on `LAKE_ROOT` (= `s3a://lake` in compose).

| output        | path                              | write                                    | partitioning |
|---------------|-----------------------------------|------------------------------------------|--------------|
| bronze        | bronze/<table>                    | append, appendOnly, mergeSchema, txn     | ingest_date  |
| quarantine    | bronze/quarantine/<table>         | append, appendOnly, mergeSchema, txn     | ingest_date  |
| silver        | silver/<table>                    | MERGE (app/silver.py), txn session confs | none         |
| order_flow    | gold/agg_order_flow_1m            | append, txn                              | none         |
| gold          | gold/<table> (gold batch job)     | overwrite (app/gold.py)                  | none         |

Exactly-once (F7, A1): every streaming append carries `txnAppId=<StreamingQuery.id>:<output>` and
`txnVersion=<batchId>`. Delta records the pair in the commit and skips a second write with the same pair, so a batch
re-run after a hard kill produces no second commit. `query.id` (not a constant) changes when a checkpoint is deleted,
so a fresh checkpoint can never be silently skipped against an old table.
"""

from __future__ import annotations

import logging
from typing import Sequence

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import ArrayType, DataType, MapType, StructField, StructType

BRONZE, QUARANTINE, SILVER, ORDER_FLOW = "bronze", "quarantine", "silver", "order_flow"

# logical output -> path relative to LAKE_ROOT (spec L1/L2)
PATHS = {
    BRONZE: "bronze/{table}",
    QUARANTINE: "bronze/quarantine/{table}",
    SILVER: "silver/{table}",
    ORDER_FLOW: "gold/agg_order_flow_1m",
}
# Bronze/quarantine are append-only logs pruned by arrival day; silver and gold are tiny and unpartitioned (L1).
PARTITION_BY: dict[str, tuple[str, ...]] = {BRONZE: ("ingest_date",), QUARANTINE: ("ingest_date",), SILVER: (),
                                            ORDER_FLOW: ()}
# Delta itself then rejects UPDATE/DELETE/MERGE on the audit log (L3; AC8 enforced, not only observed).
APPEND_ONLY = frozenset({BRONZE, QUARANTINE})
# E8 nullable column: added at the end of the bronze table on append (L13, ADR 0005 A4). Not for the aggregate, whose
# contract is fixed (S9).
MERGE_SCHEMA = frozenset({BRONZE, QUARANTINE})

log = logging.getLogger("spark_job")


def output_label(output: str, table: str | None) -> str:
    """`bronze:orders`, `silver:orders`, `gold:agg_order_flow_1m` - the output part of the txn app id (ADR 0005 5.2)
    and the `table=` of the duplicate-batch WARNING (as `<layer>/<table>`)."""
    if output == ORDER_FLOW:
        return "gold:agg_order_flow_1m"
    return f"{output}:{table}"


def nullable(dtype: DataType) -> DataType:
    """Same type with every field nullable, recursively. The Kafka/AVRO plan has a few non-nullable fields (Kafka
    coordinates, literals); creating a Delta table from them would add NOT NULL constraints, which turn an upstream
    contract break into a crashed query instead of a quarantine row (spec L3/L4: logical nullability only)."""
    if isinstance(dtype, StructType):
        return StructType([StructField(f.name, nullable(f.dataType), True, f.metadata) for f in dtype.fields])
    if isinstance(dtype, ArrayType):
        return ArrayType(nullable(dtype.elementType), True)
    if isinstance(dtype, MapType):
        return MapType(nullable(dtype.keyType), nullable(dtype.valueType), True)
    return dtype


def table_version(spark: SparkSession, path: str) -> int | None:
    """Latest committed version, or None if no Delta table is there (probe D10: no exception on a missing path)."""
    if not DeltaTable.isDeltaTable(spark, path):
        return None
    row = DeltaTable.forPath(spark, path).history(1).select("version").first()
    return None if row is None else int(row[0])


class LakeWriter:
    def __init__(self, lake_root: str, output_format: str = "delta") -> None:
        if output_format != "delta":
            raise ValueError(f"unsupported output format {output_format!r} (Task 5: delta only)")
        self.lake_root = lake_root.rstrip("/")
        self.output_format = output_format

    def path(self, output: str, table: str | None = None) -> str:
        return f"{self.lake_root}/{PATHS[output].format(table=table)}"

    def create_table(self, spark: SparkSession, output: str, table: str | None, schema: StructType) -> bool:
        """Create an empty Delta table unless one exists (ADR 0005 A3). Returns True if it was created.

        `isDeltaTable` guard instead of `createIfNotExists` alone: after an E8 column add the existing table has the
        new column at the END (mergeSchema), while the plan has it after the business columns; a schema-checking
        create on restart could then fail and crash-loop. Existing tables are never compared or altered here.
        """
        path = self.path(output, table)
        if DeltaTable.isDeltaTable(spark, path):
            return False
        builder = DeltaTable.createIfNotExists(spark).location(path).addColumns(nullable(schema))  # type: ignore[arg-type]
        if PARTITION_BY[output]:
            builder = builder.partitionedBy(*PARTITION_BY[output])
        if output in APPEND_ONLY:
            builder = builder.property("delta.appendOnly", "true")
        builder.execute()
        log.info("delta table created path=%s", path)
        return True

    def append(self, frame: DataFrame, output: str, table: str | None, app_id: str, batch_id: int) -> None:
        """One idempotent Delta append commit per (query, batch). The caller passes `app_id` from `query.id`."""
        # One file per output per batch: all rows of a batch share one ingest_date, and more files would only make
        # the small-file problem worse (R5/R8).
        writer = (
            frame.coalesce(1)
            .write.format("delta")
            .mode("append")
            .option("txnAppId", app_id)
            .option("txnVersion", str(batch_id))
        )
        if output in MERGE_SCHEMA:
            writer = writer.option("mergeSchema", "true")
        partitions: Sequence[str] = PARTITION_BY[output]
        if partitions:
            writer = writer.partitionBy(*partitions)
        writer.save(self.path(output, table))


class VersionTracker:
    """Detects a write that Delta skipped because its (txnAppId, txnVersion) was already committed (L11 WARNING).

    Each handler is the single writer of its tables (ADR 0005 section 4), so the version seen after our own last
    write is the version before the next one; only the first write after a start needs an extra read. Reads only,
    never a write (ADR 0005 5.2).
    """

    def __init__(self) -> None:
        self._last: dict[str, int | None] = {}

    def before(self, spark: SparkSession, path: str) -> int | None:
        if path not in self._last:
            self._last[path] = table_version(spark, path)
        return self._last[path]

    def after(self, spark: SparkSession, path: str, before: int | None) -> tuple[int | None, bool]:
        """Returns (version now, committed?)."""
        now = table_version(spark, path)
        self._last[path] = now
        return now, now is not None and now != before
