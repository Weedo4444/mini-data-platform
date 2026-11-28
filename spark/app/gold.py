"""Gold batch run: silver (+ purged orders from bronze) -> star schema + daily KPIs (spec F6, F6a, L6-L9, L11;
ADR 0005 section 6, A6).

`python3 -m app.gold` = exactly one run in a fresh JVM. The `gold` service (`app.gold_service`) starts it every
GOLD_INTERVAL_SEC; `make gold` runs it once while the service is stopped (single writer per gold table).

Run = pin sources (L9 1) -> build five frames (pure functions below, unit-tested on fixtures) -> overwrite each table
as one Delta commit in the L9 4 order. A deterministic full overwrite from pinned versions is idempotent by
construction; a run killed midway leaves every table at its last committed version and the next run repairs it.
No wall-clock value enters any gold column, and gold never auto-merges schemas: explicit column lists, no
`overwriteSchema`, so a contract change fails loudly instead of leaking.

Exit codes: 0 = ok or skipped (missing source on a clean start; told apart by the WARNING line), 1 = failed,
2 = configuration error.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from types import FrameType

import pyspark
from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from .config import ConfigError, load_gold_config
from .gold_healthcheck import HEALTH_DIR, STATUS_FILE
from .main import setup_logging
from .session import build_session

log = logging.getLogger("gold")

APP_NAME = "mini-data-platform-gold"
UNKNOWN_KEY = -1
# M8 fixed range; extended by the fact's own min/max order date so a fact never points to a missing day (L6).
DATE_RANGE_START, DATE_RANGE_END = "2024-01-01", "2027-12-31"

# L9 1: pin order. Silver first, then bronze/orders: the stream commits bronze BEFORE silver for a batch, so a bronze
# version read after silver holds every `d` silver has already applied - a purge is never missing from both S and P.
SOURCES = ("silver/customers", "silver/products", "silver/orders", "bronze/orders")
# L9 4: write order. Dims first (a killed run never leaves a new fact pointing at a missing member), agg last.
WRITE_ORDER = ("dim_date", "dim_customer", "dim_product", "fact_orders", "agg_daily_sales")
# L11 rows=/version= order.
LOG_ORDER = ("dim_customer", "dim_product", "dim_date", "fact_orders", "agg_daily_sales")
SORT_KEY = {"dim_date": "date_key", "dim_customer": "customer_key", "dim_product": "product_key",
            "fact_orders": "order_id", "agg_daily_sales": "order_date_key"}
# The fact input columns read from silver/orders and from the `d` rows of bronze/orders (column-pruned, L7).
FACT_INPUT_COLUMNS = ("order_id", "customer_id", "product_id", "quantity", "unit_price", "total_amount", "status",
                      "payment_method", "is_gift", "order_ts", "updated_ts", "order_date", "cdc_lsn")

DIM_CUSTOMER_SCHEMA = StructType([
    StructField("customer_key", IntegerType(), False),
    StructField("customer_name", StringType(), False),
    StructField("city", StringType(), False),
    StructField("country", StringType(), False),
    StructField("is_active", BooleanType(), False),
    StructField("signup_date", DateType(), True),
])
DIM_PRODUCT_SCHEMA = StructType([
    StructField("product_key", IntegerType(), False),
    StructField("sku", StringType(), False),
    StructField("product_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("list_price", DecimalType(10, 2), True),
    StructField("weight_kg", DecimalType(10, 3), True),
    StructField("is_available", BooleanType(), False),
])


# ---- pure builders (L6-L8) ---------------------------------------------------------------------------------------
def initial(name: Column) -> Column:
    """First letter, upper case; null/blank -> '?' (L6)."""
    trimmed = F.trim(name)
    return F.coalesce(F.when(trimmed != "", F.upper(F.substring(trimmed, 1, 1))), F.lit("?"))


def masked_name(first: Column, last: Column) -> Column:
    """Q4 (a): `Anna Kowalska` -> `A. K.`. Not unique and not reversible on purpose (LR5)."""
    return F.concat(initial(first), F.lit(". "), initial(last), F.lit("."))


def _unknown(spark: SparkSession, schema: StructType, values: tuple) -> DataFrame:
    return spark.createDataFrame([values], schema)


def build_dim_customer(customers: DataFrame) -> DataFrame:
    """silver/customers -> dim_customer (+ unknown member -1). first_name, last_name and email never reach gold."""
    members = customers.select(
        F.col("customer_id").cast(IntegerType()).alias("customer_key"),
        masked_name(F.col("first_name"), F.col("last_name")).alias("customer_name"),
        F.coalesce(F.col("city"), F.lit("Unknown")).alias("city"),
        F.col("country"),
        F.col("is_active"),
        F.to_date(F.col("signup_ts")).alias("signup_date"),
    )
    unknown = _unknown(customers.sparkSession, DIM_CUSTOMER_SCHEMA,
                       (UNKNOWN_KEY, "Unknown", "Unknown", "Unknown", False, None))
    return members.unionByName(unknown)


def build_dim_product(products: DataFrame) -> DataFrame:
    """silver/products -> dim_product (+ unknown member -1). `list_price` is never used for revenue (M7)."""
    members = products.select(
        F.col("product_id").cast(IntegerType()).alias("product_key"),
        F.col("sku"),
        F.col("product_name"),
        F.col("category"),
        F.col("unit_price").cast(DecimalType(10, 2)).alias("list_price"),
        F.col("weight_kg").cast(DecimalType(10, 3)),
        F.col("is_available"),
    )
    unknown = _unknown(products.sparkSession, DIM_PRODUCT_SCHEMA,
                       (UNKNOWN_KEY, "UNKNOWN", "Unknown", "Unknown", None, None, False))
    return members.unionByName(unknown)


def purged_orders(bronze_orders: DataFrame, silver_orders: DataFrame) -> DataFrame:
    """P (L7): last `d` per order_id from bronze, minus orders still in silver. A bronze `d` row's typed columns are
    the `before` image = the order's last state (L3)."""
    deletes = bronze_orders.where(F.col("cdc_op") == "d").select(*FACT_INPUT_COLUMNS, "kafka_offset")
    w = Window.partitionBy("order_id").orderBy(F.col("kafka_offset").desc())
    latest = deletes.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn", "kafka_offset")
    return latest.join(silver_orders.select("order_id"), "order_id", "left_anti")


def fact_input(silver_orders: DataFrame, purged: DataFrame) -> DataFrame:
    """S ∪ P, disjoint by construction (anti-join): "apply r/c/u, ignore d" (ADR 0001 A7)."""
    current = silver_orders.select(*FACT_INPUT_COLUMNS).withColumn("is_purged", F.lit(False))
    return current.unionByName(purged.select(*FACT_INPUT_COLUMNS).withColumn("is_purged", F.lit(True)))


def _date_key(d: Column) -> Column:
    return F.date_format(d, "yyyyMMdd").cast(IntegerType())


def build_fact_orders(orders: DataFrame, dim_customer: DataFrame, dim_product: DataFrame) -> DataFrame:
    """L7 fact. A customer/product not (yet) in the dims gets -1 instead of being dropped or orphaned (L8); the next
    run re-links it once the member arrived."""
    customers = dim_customer.where(F.col("customer_key") != UNKNOWN_KEY).select(F.col("customer_key").alias("_ck"))
    products = dim_product.where(F.col("product_key") != UNKNOWN_KEY).select(F.col("product_key").alias("_pk"))
    o = (
        orders.join(customers, orders["customer_id"] == customers["_ck"], "left")
        .join(products, orders["product_id"] == products["_pk"], "left")
    )
    cancelled = F.col("status") == "CANCELLED"
    return o.select(
        F.col("order_id").cast(IntegerType()).alias("order_id"),
        F.when(F.col("_ck").isNotNull(), F.col("customer_id")).otherwise(F.lit(UNKNOWN_KEY)).cast(IntegerType())
        .alias("customer_key"),
        F.when(F.col("_pk").isNotNull(), F.col("product_id")).otherwise(F.lit(UNKNOWN_KEY)).cast(IntegerType())
        .alias("product_key"),
        _date_key(F.col("order_date")).alias("order_date_key"),
        F.col("order_ts"),
        F.col("updated_ts").alias("status_ts"),
        F.col("status"),
        F.col("payment_method"),
        F.col("is_gift"),
        cancelled.alias("is_cancelled"),
        F.col("is_purged"),
        F.col("quantity"),
        F.col("unit_price").cast(DecimalType(10, 2)).alias("unit_price"),
        F.col("total_amount").cast(DecimalType(10, 2)).alias("total_amount"),
        F.when(~cancelled, F.col("total_amount")).otherwise(F.lit(0).cast(DecimalType(10, 2)))
        .cast(DecimalType(10, 2)).alias("revenue_amount"),
        F.col("cdc_lsn"),
    )


def build_dim_date(orders: DataFrame) -> DataFrame:
    """L6 range: least(2024-01-01, min order date) .. greatest(2027-12-31, max order date), from the SAME run's fact
    input, so the output is deterministic for a given input and no unknown date member is needed. `least`/`greatest`
    skip nulls, so an empty fact gives exactly the fixed range (1 461 days)."""
    bounds = orders.agg(F.min("order_date").alias("lo"), F.max("order_date").alias("hi"))
    days = bounds.select(
        F.explode(
            F.sequence(
                F.least(F.lit(DATE_RANGE_START).cast(DateType()), F.col("lo")),
                F.greatest(F.lit(DATE_RANGE_END).cast(DateType()), F.col("hi")),
                F.expr("INTERVAL 1 DAY"),
            )
        ).alias("d")
    )
    d = F.col("d")
    return days.select(
        _date_key(d).alias("date_key"),
        d.alias("calendar_date"),
        F.year(d).alias("year"),
        F.quarter(d).alias("quarter"),
        F.month(d).alias("month"),
        F.dayofmonth(d).alias("day"),
        # ISO 1 = Monday .. 7 = Sunday; Spark's dayofweek() would be 1 = Sunday.
        (F.expr("weekday(d)") + 1).cast(IntegerType()).alias("day_of_week"),
        (F.expr("weekday(d)") >= 5).alias("is_weekend"),
    )


def build_agg_daily_sales(fact: DataFrame) -> DataFrame:
    """L7 daily KPIs from the fact frame of the same run (purged orders included, A7)."""
    grouped = fact.groupBy("order_date_key").agg(
        F.count(F.lit(1)).alias("orders_cnt"),
        F.count(F.when(F.col("is_cancelled"), F.lit(1))).alias("cancelled_cnt"),
        F.sum("revenue_amount").cast(DecimalType(20, 2)).alias("revenue_amount"),
    )
    # Exact decimal division, HALF_UP (Spark round) to 4 dp; orders_cnt >= 1 by grain, so no division by zero.
    rate = F.round(F.col("cancelled_cnt").cast(DecimalType(20, 0)) / F.col("orders_cnt"), 4).cast(DecimalType(5, 4))
    return grouped.select("order_date_key", "orders_cnt", "cancelled_cnt", rate.alias("cancellation_rate"),
                          "revenue_amount")


def build_gold(customers: DataFrame, products: DataFrame, silver_orders: DataFrame,
               bronze_orders: DataFrame) -> dict[str, DataFrame]:
    """All five gold frames from the pinned inputs (L9 3). Pure: same input -> row-for-row identical output."""
    return build_star(customers, products, fact_input(silver_orders, purged_orders(bronze_orders, silver_orders)))


def build_star(customers: DataFrame, products: DataFrame, orders: DataFrame) -> dict[str, DataFrame]:
    """The five gold frames from silver customers/products and the fact input S ∪ P. Split from `build_gold` so the
    run can persist the fact input before anything is derived from it."""
    dim_customer = build_dim_customer(customers)
    dim_product = build_dim_product(products)
    fact = build_fact_orders(orders, dim_customer, dim_product)
    return {
        "dim_date": build_dim_date(orders),
        "dim_customer": dim_customer,
        "dim_product": dim_product,
        "fact_orders": fact,
        "agg_daily_sales": build_agg_daily_sales(fact),
    }


# ---- I/O ---------------------------------------------------------------------------------------------------------
class MissingSource(Exception):
    def __init__(self, table: str) -> None:
        super().__init__(table)
        self.table = table


@dataclass(frozen=True)
class RunResult:
    status: str  # ok | skipped
    rows: dict[str, int]
    versions: dict[str, int]
    missing: str = ""


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def pin_sources(spark: SparkSession, lake_root: str) -> dict[str, int]:
    """Latest version of each source in L9 1 order; MissingSource if one is not a Delta table yet (L9 2)."""
    pinned: dict[str, int] = {}
    for name in SOURCES:
        path = f"{lake_root}/{name}"
        if not DeltaTable.isDeltaTable(spark, path):
            raise MissingSource(name)
        row = DeltaTable.forPath(spark, path).history(1).select("version").first()
        if row is None:
            raise MissingSource(name)
        pinned[name] = int(row[0])
    return pinned


def read_pinned(spark: SparkSession, lake_root: str, name: str, version: int) -> DataFrame:
    return spark.read.format("delta").option("versionAsOf", version).load(f"{lake_root}/{name}")


def write_table(frame: DataFrame, path: str, sort_key: str) -> tuple[int, int]:
    """One `overwrite` commit (ADR 0005 6: no overwriteSchema, no txn, one file). Returns (version, rows)."""
    # One sorted file: identical input -> identical file content, which makes two runs comparable byte for byte.
    frame.coalesce(1).sortWithinPartitions(sort_key).write.format("delta").mode("overwrite").save(path)
    row = DeltaTable.forPath(frame.sparkSession, path).history(1).select("version", "operationMetrics").first()
    assert row is not None
    metrics = row[1] or {}
    rows = int(metrics["numOutputRows"]) if "numOutputRows" in metrics else frame.count()
    return int(row[0]), rows


def run_once(spark: SparkSession, lake_root: str, started: str | None = None) -> RunResult:
    """One gold run: pin, build, write in L9 order. Raises on failure (the caller logs class only). `started` is the
    run's start time used in every L11 line of the run, so all lines of one run carry the same value."""
    started = started or _now_iso()
    try:
        pinned = pin_sources(spark, lake_root)
    except MissingSource as exc:
        log.warning("gold run status=skipped started=%s reason=missing_source table=%s", started, exc.table)
        return RunResult("skipped", {}, {}, exc.table)
    log.info("gold run start started=%s sources=%s", started,
             ",".join(f"{name}@{v}" for name, v in pinned.items()))
    customers, products, silver_orders, bronze_orders = (
        read_pinned(spark, lake_root, name, pinned[name]) for name in SOURCES)
    # dim_date (written first), fact_orders and agg_daily_sales all derive from the fact input S ∪ P. Persisting it
    # (before any frame is derived from it) makes silver/orders and bronze/orders be scanned once per run instead
    # of once per output; the first write fills the cache. Only the two small silver dims are read twice (dim write
    # + fact join), which is cheaper than holding them in memory too. Released at the end of the run.
    orders = fact_input(silver_orders, purged_orders(bronze_orders, silver_orders)).persist()
    rows: dict[str, int] = {}
    versions: dict[str, int] = {}
    try:
        frames = build_star(customers, products, orders)
        for table in WRITE_ORDER:
            versions[table], rows[table] = write_table(frames[table], f"{lake_root}/gold/{table}", SORT_KEY[table])
    finally:
        orders.unpersist()
    return RunResult("ok", rows, versions)


# ---- process -----------------------------------------------------------------------------------------------------

class Terminated(BaseException):
    """SIGTERM from the scheduler (timeout or service stop): end the run with one `failed` line.

    A BaseException on purpose: the handler raises it wherever the main thread is, usually inside a Py4J call
    blocked on the gateway socket. Py4J wraps any `Exception` there into Py4JNetworkError (ERROR + traceback, a
    resend on ERROR_ON_SEND, finally a `Py4JError`), so an `Exception` subclass arrived as `error=Py4JError` or
    was swallowed until the SIGKILL. Py4J only catches `Exception` (and re-raises KeyboardInterrupt), so a
    BaseException passes through untouched and `main` logs `error=Terminated`."""


def _on_sigterm(signum: int, _frame: FrameType | None) -> None:
    raise Terminated(signal.Signals(signum).name)


def error_class(exc: BaseException) -> str:
    """Exception class only (L11): a message may contain row values. For a Java exception, the Java class."""
    java = getattr(exc, "java_exception", None)
    if java is not None:
        try:
            return str(java.getClass().getName())
        except Exception:  # noqa: BLE001 - the JVM may be gone; fall back to the Python class
            pass
    return type(exc).__name__


def _report_status(status: str) -> None:
    """Tell the scheduler how the run ended (ok/skipped/failed); exit code 0 covers both ok and skipped."""
    try:
        os.makedirs(HEALTH_DIR, exist_ok=True)
        with open(os.path.join(HEALTH_DIR, STATUS_FILE), "w", encoding="utf-8") as fh:
            fh.write(status + "\n")
    except OSError:
        pass  # only the retry delay depends on it; never fail a run for it


def main() -> int:
    setup_logging()
    try:
        cfg = load_gold_config(os.environ)
    except ConfigError as exc:
        log.error("config error: %s", exc)
        return 2
    logging.getLogger().setLevel(cfg.log_level)
    log.info(cfg.summary(pyspark.__version__))
    signal.signal(signal.SIGTERM, _on_sigterm)
    started_iso, started = _now_iso(), time.monotonic()
    spark: SparkSession | None = None
    interrupted = False
    try:
        spark = build_session(cfg.master, APP_NAME, {"spark.ui.enabled": "false"})
        result = run_once(spark, cfg.lake_root, started_iso)
        if result.status == "ok":
            log.info(
                "gold run status=ok started=%s tables=%d rows=%s version=%s duration_ms=%d",
                started_iso,
                len(result.rows),
                ",".join(f"{t}:{result.rows[t]}" for t in LOG_ORDER),
                ",".join(f"{t}:{result.versions[t]}" for t in LOG_ORDER),
                int((time.monotonic() - started) * 1000),
            )
        _report_status(result.status)
        return 0
    except BaseException as exc:  # noqa: BLE001 - incl. Terminated/KeyboardInterrupt: always one failed line
        interrupted = isinstance(exc, (Terminated, KeyboardInterrupt))
        log.error("gold run status=failed started=%s error=%s duration_ms=%d", started_iso, error_class(exc),
                  int((time.monotonic() - started) * 1000))
        _report_status("failed")
        return 1
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        # After an interrupt the Py4J connection may be mid-command (the answer to the interrupted call is still
        # pending on the socket), so spark.stop() could block on it or read the wrong reply. Skip it: the JVM exits
        # on its own when this process ends (PySpark's stdin pipe closes), and the scheduler also SIGKILLs the
        # child's process group after its grace period.
        if spark is not None and not interrupted:
            try:
                spark.stop()
            except Exception:  # noqa: BLE001,S110 - the JVM may already be gone
                pass


if __name__ == "__main__":
    sys.exit(main())
