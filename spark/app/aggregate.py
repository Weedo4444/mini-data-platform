"""S9 order flow per 1-minute window of commit time, read from the `changes/orders` output (ADR 0004 O6.1/MA8).

Chaining on the change-row files instead of re-reading Kafka means the order flow only ever sees rows that passed S7
(same validation by construction) and the new-schema-id rule lives in exactly one query. A re-written changes file
after a hard kill carries the same `cdc_lsn`, so the dedup below drops it (ADR 0004 section 5).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Only the columns S9 needs, plus the `ingest_date` partition column. An explicit schema is mandatory for a streaming
# file source, and the partition column MUST be in it: on a clean start the source starts on an empty directory (no
# partitions to discover), the first file then arrives under `ingest_date=...`, and without the column in the schema
# Spark fails the query with "assertion failed: Invalid batch" (seen live in build; unit test
# test_source_dir_empty_at_start). The value itself is not used.
ORDER_FLOW_SOURCE_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType()),
        StructField("status", StringType()),
        StructField("status_transition", StringType()),
        StructField("total_amount", DecimalType(10, 2)),
        StructField("cdc_op", StringType()),
        StructField("cdc_table", StringType()),
        StructField("cdc_lsn", LongType()),
        StructField("cdc_source_ts", TimestampType()),
        StructField("ingest_date", DateType()),
    ]
)

ORDER_FLOW_COLUMNS = (
    "window_start",
    "window_end",
    "new_orders_cnt",
    "new_orders_amount",
    "to_paid_cnt",
    "to_shipped_cnt",
    "to_delivered_cnt",
    "to_cancelled_cnt",
    "purged_cnt",
    "events_cnt",
    "ingest_ts",
    "ingest_batch_id",
)
CONSOLE_COLUMNS = ORDER_FLOW_COLUMNS[:10]


def _count_if(cond: Column) -> Column:
    # count() ignores nulls, so this is count_if with a LongType result on every Spark version.
    return F.count(F.when(cond, F.lit(1)))


def _to_status(status: str) -> Column:
    return _count_if(F.col("status_transition").isNotNull() & (F.col("status") == status))


def order_flow(change_rows: DataFrame, window: str, watermark: str) -> DataFrame:
    """S9 steps 1-5. Returns all columns except `ingest_batch_id` (only the batch handler knows the batch id)."""
    flow = (
        change_rows.where(F.col("cdc_op").isin("c", "u", "d"))  # snapshot r = state, not flow (Task 2 D6)
        .withWatermark("cdc_source_ts", watermark)
        # Logical event id (Task 2 E7): Debezium re-sends after a Connect crash carry the same LSN.
        .dropDuplicatesWithinWatermark(["cdc_table", "order_id", "cdc_lsn"])
        .groupBy(F.window("cdc_source_ts", window))
        .agg(
            _count_if(F.col("cdc_op") == "c").alias("new_orders_cnt"),
            F.coalesce(
                F.sum(F.when(F.col("cdc_op") == "c", F.col("total_amount"))), F.lit(0).cast(DecimalType(20, 2))
            )
            .cast(DecimalType(20, 2))
            .alias("new_orders_amount"),
            _to_status("PAID").alias("to_paid_cnt"),
            _to_status("SHIPPED").alias("to_shipped_cnt"),
            _to_status("DELIVERED").alias("to_delivered_cnt"),
            # A purge d has status_transition null, so it never counts as a cancellation (ADR 0001 A7).
            _to_status("CANCELLED").alias("to_cancelled_cnt"),
            _count_if(F.col("cdc_op") == "d").alias("purged_cnt"),
            F.count(F.lit(1)).alias("events_cnt"),
        )
    )
    return flow.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        *ORDER_FLOW_COLUMNS[2:10],
        # In the plan, not the handler: a re-run batch then emits identical rows (ADR 0004 section 5).
        F.current_timestamp().alias("ingest_ts"),
    )


def with_batch_id(frame: DataFrame, batch_id: int) -> DataFrame:
    return frame.withColumn("ingest_batch_id", F.lit(batch_id).cast("long")).select(*ORDER_FLOW_COLUMNS)
