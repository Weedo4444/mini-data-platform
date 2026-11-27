"""Shared test fixtures: one local SparkSession, Debezium-like writer schemas, Confluent frames built with Spark's own
`to_avro` plus the 5-byte header (ADR 0004 section 1: no fastavro, stdlib + bundled pyspark only)."""

from __future__ import annotations

import copy
import json
import os
import warnings
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro, to_avro
from pyspark.sql.types import (
    BinaryType,
    DataType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from app.session import build_session

FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures")
_SPARK: SparkSession | None = None


def spark() -> SparkSession:
    global _SPARK
    # PySpark's collect() leaves its local result socket to the GC; unittest enables ResourceWarning and would print
    # one per action. Re-applied on every call because the runner resets the filters after the modules are imported.
    warnings.filterwarnings("ignore", category=ResourceWarning, message="unclosed <socket")
    if _SPARK is None:
        _SPARK = build_session("local[1]", "spark-tests", DELTA_TEST_CONF)
    return _SPARK


# The image's spark-defaults.conf sets the Delta extension + catalog (ADR 0005 section 3); repeating them here keeps
# the tests runnable on a conf without them. snapshotPartitions=1: Delta's default of 50 tasks per log replay makes
# every tiny test table slow on local[1]; it changes no result.
DELTA_TEST_CONF = {
    "spark.ui.enabled": "false",
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.databricks.delta.snapshotPartitions": "1",
}


def delta_rows(path: str, order_by: str | None = None) -> list:
    df = spark().read.format("delta").load(path)
    return (df.orderBy(order_by) if order_by else df).collect()


def delta_history(path: str) -> list:
    """(version, operation) oldest first."""
    from delta.tables import DeltaTable

    return [(r["version"], r["operation"]) for r in
            DeltaTable.forPath(spark(), path).history().orderBy("version").collect()]


# ---- writer schemas ----------------------------------------------------------------------------------------------
def orders_v1() -> dict:
    """Exact copy of the live `shop.public.orders-value` schema (Task 3 fixture)."""
    with open(os.path.join(FIXTURES, "orders_value.avsc"), encoding="utf-8") as fh:
        return json.load(fh)


def with_value_fields(base: dict, namespace: str, fields: list[dict]) -> dict:
    """Same envelope as `base`, with the row record replaced (customers/products schemas, evolved schemas)."""
    schema = copy.deepcopy(base)
    schema["namespace"] = namespace
    schema["connect.name"] = f"{namespace}.Envelope"
    before = schema["fields"][0]
    before["type"][1]["fields"] = fields
    before["type"][1]["connect.name"] = f"{namespace}.Value"
    return schema


def _zts() -> dict:
    return {"type": "string", "connect.version": 1, "connect.name": "io.debezium.time.ZonedTimestamp"}


def orders_v2() -> dict:
    schema = copy.deepcopy(orders_v1())
    schema["fields"][0]["type"][1]["fields"].append({"name": "note", "type": ["null", "string"], "default": None})
    return schema


def customers_schema() -> dict:
    fields = [
        {"name": "customer_id", "type": "int"},
        {"name": "first_name", "type": "string"},
        {"name": "last_name", "type": "string"},
        {"name": "email", "type": "string"},
        {"name": "city", "type": ["null", "string"], "default": None},
        {"name": "country", "type": "string"},
        {"name": "is_active", "type": "boolean"},
        {"name": "signup_ts", "type": _zts()},
    ]
    return with_value_fields(orders_v1(), "shop.public.customers", fields)


def products_schema() -> dict:
    fields = [
        {"name": "product_id", "type": "int"},
        {"name": "sku", "type": "string"},
        {"name": "product_name", "type": "string"},
        {"name": "category", "type": "string"},
        {"name": "unit_price", "type": "string"},
        {"name": "weight_kg", "type": "string"},
        {"name": "stock_qty", "type": "int"},
        {"name": "is_available", "type": "boolean"},
        {"name": "created_ts", "type": _zts()},
    ]
    return with_value_fields(orders_v1(), "shop.public.products", fields)


# ---- envelopes ---------------------------------------------------------------------------------------------------
def source(table: str, lsn: int | None, ts_ms: int | None = 1795687200000, snapshot: str = "false") -> dict:
    return {
        "version": "2.7.3.Final",
        "connector": "postgresql",
        "name": "shop",
        "ts_ms": ts_ms,
        "snapshot": snapshot,
        "db": "shop",
        "sequence": None,
        "ts_us": None if ts_ms is None else ts_ms * 1000,
        "ts_ns": None if ts_ms is None else ts_ms * 1000000,
        "schema": "public",
        "table": table,
        "txId": None if lsn is None else lsn + 1000,
        "lsn": lsn,
        "xmin": None,
    }


def envelope(op: str, before: dict | None, after: dict | None, *, table: str = "orders", lsn: int | None = 1,
             ts_ms: int = 1795687200000, snapshot: str = "false") -> dict:
    return {
        "before": before,
        "after": after,
        "source": source(table, lsn, ts_ms, snapshot),
        "transaction": None,
        "op": op,
        "ts_ms": ts_ms + 50,
        "ts_us": (ts_ms + 50) * 1000,
        "ts_ns": (ts_ms + 50) * 1000000,
    }


def order_row(order_id: int = 1, status: str = "NEW", updated_ts: str = "2026-11-26T10:00:00Z", *,
              quantity: int = 2, unit_price: str = "10.00", total_amount: str = "20.00",
              order_ts: str = "2026-11-26T10:00:00Z", **extra: Any) -> dict:
    row = {
        "order_id": order_id,
        "customer_id": 12,
        "product_id": 7,
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": total_amount,
        "status": status,
        "payment_method": "card",
        "is_gift": False,
        "order_ts": order_ts,
        "updated_ts": updated_ts,
    }
    row.update(extra)
    return row


# ---- Confluent frames --------------------------------------------------------------------------------------------
def spark_type_of(schema: dict) -> DataType:
    return spark().range(1).select(from_avro(F.lit(b""), json.dumps(schema)).alias("e")).schema["e"].dataType


def header(schema_id: int) -> bytes:
    return b"\x00" + schema_id.to_bytes(4, "big")


def encode(schema: dict, schema_id: int, records: list[dict]) -> list[bytes]:
    """Confluent wire format: magic 0 + big-endian schema id + AVRO binary (encoded by Spark's to_avro)."""
    st = StructType([StructField("e", spark_type_of(schema), False)])
    df = spark().createDataFrame([(r,) for r in records], st)
    return [header(schema_id) + bytes(row[0]) for row in df.select(to_avro(F.col("e"), json.dumps(schema))).collect()]


KAFKA_SCHEMA = StructType(
    [
        StructField("key", BinaryType()),
        StructField("value", BinaryType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("timestamp", TimestampType()),
    ]
)


def kafka_frame(topic: str, values: list[bytes | None], keys: list[bytes | None] | None = None) -> DataFrame:
    """A batch DataFrame with the Kafka source's columns; offsets 0..n-1 in list order."""
    ts = datetime(2026, 11, 26, 10, 0, 1, tzinfo=timezone.utc)
    keys = keys or [header(1) + b"\x02" for _ in values]
    rows = [(keys[i], values[i], topic, 0, i, ts) for i in range(len(values))]
    return spark().createDataFrame(rows, KAFKA_SCHEMA)
