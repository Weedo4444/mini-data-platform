"""SparkSession with the session settings that ADR 0004 pins in code (sections 3, 4, 7).

The same function builds the session of the job and of the offline tests (`make spark-test`), so both run with the
same time zone, ANSI mode and Parquet timestamp type.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

APP_NAME = "mini-data-platform-cdc-stream"

SESSION_CONF = {
    # MA3: casts and to_date() are UTC no matter what the host says; the regex pre-checks make results independent of
    # ANSI mode, pinning it keeps plans identical across environments.
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.ansi.enabled": "false",
    # MA7: microsecond timestamps, interoperable with Delta in Task 5.
    "spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
    # Frozen into each checkpoint on the first batch. 200 (default) would mean hundreds of tiny state-store files per
    # stateful operator per batch at ~60 events/min.
    "spark.sql.shuffle.partitions": "2",
    # Not supported for streaming anyway; avoids a WARN per query start.
    "spark.sql.adaptive.enabled": "false",
    # The decode/validate/cast/enrich chain is one wide projection stage (~90 output fields incl. nested structs, an
    # 11-step S7 chain). Fused by whole-stage codegen it exceeds the JVM's 64 KB method limit, so Spark would fall back
    # anyway and log a WARN with the full plan and a stack trace on EVERY micro-batch. Expression-level codegen stays
    # on; at ~60 events/min the difference is not measurable (found in build, reported to the architect).
    "spark.sql.codegen.wholeStage": "false",
    # Bounds a stuck query.stop() during the graceful drain (section 5).
    "spark.sql.streaming.stopTimeout": "30000",
}


def build_session(master: str, app_name: str = APP_NAME, extra: dict[str, str] | None = None) -> SparkSession:
    builder = SparkSession.builder.master(master).appName(app_name)
    for key, value in {**SESSION_CONF, **(extra or {})}.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    # The JVM log level comes from conf/log4j2.properties; this also covers runs without that file (tests).
    spark.sparkContext.setLogLevel("WARN")
    return spark
