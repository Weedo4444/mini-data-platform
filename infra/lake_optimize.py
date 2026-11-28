"""Manual lake maintenance for `make lake-optimize` (spec Q9 = a, ADR 0005 sections 4 and 9).

Runs inside a one-shot container of the spark image, fed on stdin:
    docker compose run --rm --no-deps -T --entrypoint python3 spark - < infra/lake_optimize.py
The Makefile stops `spark` and `gold` first: Delta on s3a allows only ONE writer per table at a time
(S3SingleDriverLogStore), and OPTIMIZE / VACUUM are writes.

- OPTIMIZE (bin-packing of the small files of the 10-second micro-batches) on bronze and silver. Bronze is
  `delta.appendOnly=true`; OPTIMIZE is allowed there (commit marked dataChange=false, probe D4), so the Delta streaming
  source of the order flow skips it.
- VACUUM with the DEFAULT retention (7 days) on every table: removes files no longer referenced by any version newer
  than 7 days. Time travel further back than that stops working, nothing else changes.
Tables that do not exist yet (e.g. quarantine, or before the first gold run) are skipped, never created.
Python 3.10 (the image's interpreter). Credentials come from the container env (AWS_*), never from here.
"""

from __future__ import annotations

import os
import sys
import time

from pyspark.sql import SparkSession

LAKE_ROOT = os.environ.get("LAKE_ROOT", "").rstrip("/")
TABLES = ("customers", "products", "orders")
OPTIMIZE = [f"bronze/{t}" for t in TABLES] + [f"silver/{t}" for t in TABLES]
VACUUM = OPTIMIZE + [f"bronze/quarantine/{t}" for t in TABLES] + [
    "gold/dim_customer",
    "gold/dim_product",
    "gold/dim_date",
    "gold/fact_orders",
    "gold/agg_daily_sales",
    "gold/agg_order_flow_1m",
]


def main() -> int:
    if not LAKE_ROOT.startswith("s3a://"):
        print("lake-optimize error: LAKE_ROOT must be an s3a:// path", file=sys.stderr)
        return 2
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("mini-data-platform-lake-optimize")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    from delta.tables import DeltaTable  # the delta package ships inside the delta-spark jar (PYTHONPATH)

    failed = 0
    for rel, action in [(p, "OPTIMIZE") for p in OPTIMIZE] + [(p, "VACUUM") for p in VACUUM]:
        path = f"{LAKE_ROOT}/{rel}"
        if not DeltaTable.isDeltaTable(spark, path):
            print(f"lake-optimize skip {action} {rel} (no Delta table)")
            continue
        started = time.monotonic()
        try:
            if action == "OPTIMIZE":
                m = DeltaTable.forPath(spark, path).optimize().executeCompaction().collect()[0]["metrics"]
                detail = f"files_removed={m['numFilesRemoved']} files_added={m['numFilesAdded']}"
            else:
                DeltaTable.forPath(spark, path).vacuum()
                detail = "retention=default(7d)"
        except Exception as exc:  # report and go on with the next table; the exit code says something failed
            failed += 1
            print(f"lake-optimize FAILED {action} {rel} error={type(exc).__name__}", file=sys.stderr)
            continue
        print(f"lake-optimize ok {action} {rel} {detail} duration_ms={int((time.monotonic() - started) * 1000)}")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
