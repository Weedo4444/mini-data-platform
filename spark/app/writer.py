"""The single place where root, format, path and write mode of every persisted output are chosen (spec F10, MA5).

Task 5 changes `LAKE_ROOT` to `s3a://lake`, the format to Delta and the path map to `bronze/...`, and adds the
silver MERGE and gold writes next to these calls; source, decoding, validation, casts, enrichment and aggregation
code stay unchanged.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

CHANGES, QUARANTINE, ORDER_FLOW = "changes", "quarantine", "order_flow"

# logical output -> path relative to LAKE_ROOT (S1/S2/S11.2)
PATHS = {
    CHANGES: "changes/{table}",
    QUARANTINE: "quarantine/{table}",
    ORDER_FLOW: "agg/order_flow_1m",
}
# changes/quarantine are append-only logs pruned by arrival day; the aggregate is tiny and not partitioned (MA7).
PARTITION_BY = {CHANGES: ("ingest_date",), QUARANTINE: ("ingest_date",), ORDER_FLOW: ()}


class LakeWriter:
    def __init__(self, lake_root: str, output_format: str) -> None:
        self.lake_root = lake_root.rstrip("/")
        self.output_format = output_format

    def path(self, output: str, table: str | None = None) -> str:
        return f"{self.lake_root}/{PATHS[output].format(table=table)}"

    def write(self, frame: DataFrame, output: str, table: str | None = None) -> None:
        # One file per output per batch: all rows of a batch share one ingest_date, and more files would only make
        # the small-file problem worse (R5).
        writer = frame.coalesce(1).write.mode("append").format(self.output_format)
        partitions = PARTITION_BY[output]
        if partitions:
            writer = writer.partitionBy(*partitions)
        writer.save(self.path(output, table))

    def ensure_dir(self, spark: SparkSession, output: str, table: str | None = None) -> str:
        """Create an output directory through the Hadoop FS API (works for file:// now and s3a:// in Task 5). The
        order-flow file source fails with PATH_NOT_FOUND on a missing directory (ADR 0004 P4)."""
        path = self.path(output, table)
        jvm = spark.sparkContext._jvm  # type: ignore[attr-defined]
        hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
        fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())  # type: ignore[attr-defined]
        fs.mkdirs(hadoop_path)
        return path
