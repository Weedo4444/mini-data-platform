"""Kafka rows -> change rows / quarantine rows, all inside the streaming plan (spec S3-S8, ADR 0004 sections 3-5).

One function, `build_changes_frame`, turns the Kafka source of one topic into a frame where every row is exactly one
of: a tombstone (counted, dropped), a quarantine row (S6, with the FIRST failing S7 reason) or a change row (S3/S4:
typed, enriched, raw envelope kept). The batch handler only splits by `_kind`, adds `ingest_batch_id` and writes.
It works on batch DataFrames too, which is how the offline tests exercise the exact production expressions.

`ingest_ts` is `current_timestamp()` in the plan on purpose: Spark binds it to the batch timestamp stored in the
offset WAL, so a batch re-run after a hard kill writes byte-identical rows (ADR 0004 section 5, P6). Computing it in
the handler would give wall-clock time and make duplicates differ.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Callable

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DataType, DecimalType, LongType, StringType, StructField, StructType

from .decode import DecodePlan, StartupError, decode_column, header_columns
from .typemap import TIMESTAMP, TIMESTAMP_REGEX, Column as MapColumn, TableSpec, decimal_regex, raw_type_of

log = logging.getLogger("spark_job.transform")

KIND_TOMBSTONE, KIND_QUARANTINE, KIND_CHANGE = "tombstone", "quarantine", "change"
VALID_OPS = ("r", "c", "u", "d")
TRANSACTION_TYPE = StructType(
    [
        StructField("id", StringType()),
        StructField("total_order", LongType()),
        StructField("data_collection_order", LongType()),
    ]
)

# S6 column order (ingest_batch_id is added by the handler, ingest_date is the partition column, written last).
QUARANTINE_COLUMNS = (
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_ts",
    "kafka_key_schema_id",
    "kafka_value_schema_id",
    "kafka_key",
    "kafka_value",
    "quarantine_reason_code",
    "quarantine_reason",
    "cdc_op",
    "cdc_lsn",
    "ingest_ts",
    "ingest_batch_id",
    "ingest_date",
)

# S3 order of the common block (C1-C23).
COMMON_COLUMNS = (
    "cdc_op",
    "cdc_is_snapshot",
    "cdc_is_delete",
    "cdc_source_ts",
    "cdc_ts",
    "cdc_ts_us",
    "cdc_ts_ns",
    "cdc_lsn",
    "cdc_tx_id",
    "cdc_table",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_ts",
    "kafka_key_schema_id",
    "kafka_value_schema_id",
    "ingest_ts",
    "ingest_batch_id",
    "before",
    "after",
    "cdc_source",
    "cdc_transaction",
    "ingest_date",
)

ENRICHMENT_COLUMNS = {
    "customers": (),
    "products": ("unit_price_change",),
    "orders": ("prev_status", "status_transition", "status_dwell_sec", "order_date", "is_final_status", "is_amount_ok"),
}

# S10: console sample of orders change rows (never customers, never before/after/kafka_value).
ORDERS_SAMPLE_COLUMNS = (
    "order_id",
    "customer_id",
    "product_id",
    "status",
    "prev_status",
    "status_transition",
    "status_dwell_sec",
    "total_amount",
    "cdc_op",
    "cdc_source_ts",
    "kafka_offset",
)


@dataclass(frozen=True)
class TablePlan:
    table: str
    spec: TableSpec
    decode: DecodePlan
    unmapped: tuple[tuple[str, str], ...]  # (column, raw spark type) present in the target, absent from the map
    envelope_type: StructType

    @property
    def query_name(self) -> str:
        return f"changes_{self.table}"

    def business_columns(self) -> list[str]:
        return [c.name for c in self.spec.columns] + [name for name, _ in self.unmapped]

    def changes_columns(self) -> list[str]:
        return self.business_columns() + list(ENRICHMENT_COLUMNS[self.table]) + list(COMMON_COLUMNS)


# ---- target schema inspection (S5: unmapped columns warn, missing/mismatched mapped columns fail the start) ---------
def _struct_field(struct: StructType, name: str) -> StructField | None:
    for f in struct.fields:
        if f.name == name:
            return f
    return None


def inspect_target(table: str, spec: TableSpec, envelope_type: DataType) -> tuple[tuple[str, str], ...]:
    """Check the decoded target envelope against the S5 map; return the unmapped row columns."""
    if not isinstance(envelope_type, StructType):
        raise StartupError(f"{table}: decoded envelope is not a struct")
    before = _struct_field(envelope_type, "before")
    if before is None or not isinstance(before.dataType, StructType):
        raise StartupError(f"{table}: target envelope field 'before' is not a record")
    row_type: StructType = before.dataType
    present = {f.name: f.dataType.simpleString() for f in row_type.fields}
    for col in spec.columns:
        if col.name not in present:
            raise StartupError(
                f"type map column {table}.{col.name} is missing from the target schema (dropped column = breaking "
                "change: update the S5 map and run make spark-reset)"
            )
        if present[col.name] != raw_type_of(col):
            raise StartupError(
                f"type map column {table}.{col.name} arrives as {present[col.name]}, expected {raw_type_of(col)} "
                "(type change = breaking change: update the S5 map and run make spark-reset)"
            )
    mapped = {c.name for c in spec.columns}
    return tuple((f.name, f.dataType.simpleString()) for f in row_type.fields if f.name not in mapped)


# ---- S5 casts ----------------------------------------------------------------------------------------------------
def _regex_of(col: MapColumn) -> str | None:
    if col.is_decimal:
        return decimal_regex(*col.precision_scale)
    if col.kind == TIMESTAMP:
        return TIMESTAMP_REGEX
    return None


def typed(image: Column, col: MapColumn) -> Column:
    """S5 regex-then-cast. Null when the raw value is null, fails the regex, or does not cast (e.g. month 13), so
    "raw not null and typed null" is exactly the S7 step 11 condition."""
    raw = image[col.name]
    if col.is_decimal:
        p, s = col.precision_scale
        return F.when(raw.rlike(_regex_of(col)), raw.cast(DecimalType(p, s)))
    if col.kind == TIMESTAMP:
        # No format pattern: a fixed `.SSSSSS` would null the short forms `...:40Z` / `...:40.5Z` (Task 2 MR3).
        return F.when(raw.rlike(TIMESTAMP_REGEX), raw.cast("timestamp"))
    return raw


IMAGES = ("before", "after")


def _typed_name(image_name: str, col: MapColumn) -> str:
    return f"_{image_name}_{col.name}"


def _cast_columns(spec: TableSpec) -> list[MapColumn]:
    return [c for c in spec.columns if _regex_of(c) is not None]


def _opt(struct: Column, struct_type: StructType, name: str, dtype: DataType) -> Column:
    """`struct.name` if the field exists in the target schema, else a typed null (older Debezium / test schemas)."""
    return struct[name] if _struct_field(struct_type, name) is not None else F.lit(None).cast(dtype)


# ---- S7 validation -----------------------------------------------------------------------------------------------
# The S7 chain yields ONE reason key "<code>" or "<code>|<detail>"; code and text are derived from it afterwards.
# Evaluating the chain once (instead of once for the code and once for the text) and reading pre-computed typed
# columns keeps each generated expression small. Whole-stage codegen is still off (session.py, ADR 0004 A1) because
# the full decode projection exceeds the JVM's 64 KB method limit as a whole.
def reason_key(plan: TablePlan) -> Column:
    env = F.col("env")
    op = env["op"]
    before, after = env["before"], env["after"]
    source_type = _struct_field(plan.envelope_type, "source").dataType  # type: ignore[union-attr]
    src = env["source"]
    src_table = _opt(src, source_type, "table", StringType())
    sid = F.col("kafka_value_schema_id")
    checks: list[tuple[Column, str]] = [
        (F.col("_value_len") < 5, "too_short"),
        (F.col("_magic") != 0, "magic_byte"),
        (~sid.isin(sorted(plan.decode.known_ids)), "unknown_schema_id"),
    ]
    if plan.decode.non_envelope_ids:
        # Step 5 sits before step 4 here only because a non-envelope id has no decode branch at all (S7 step 4 is
        # undefined for it); for every other message the S7 order is unchanged.
        checks.append((sid.isin(sorted(plan.decode.non_envelope_ids)), "not_envelope"))
    invariant_ok = (
        (op.isin("r", "c") & before.isNull() & after.isNotNull())
        | ((op == "u") & before.isNotNull() & after.isNotNull())
        | ((op == "d") & before.isNotNull() & after.isNull())
    )
    checks += [
        (env.isNull() | op.isNull(), "avro_decode_error"),
        (~op.isin(*VALID_OPS), "unknown_op"),
        (~invariant_ok, "op_invariant"),
        (src_table.isNull() | (src_table != F.lit(plan.table)), "table_mismatch"),
        (_opt(src, source_type, "lsn", LongType()).isNull(), "missing_metadata|source.lsn"),
        (_opt(src, source_type, "ts_ms", LongType()).isNull(), "missing_metadata|source.ts_ms"),
    ]
    for image_name in IMAGES:
        image = env[image_name]
        for col in plan.spec.columns:
            if not col.nullable:
                checks.append((image.isNotNull() & image[col.name].isNull(), f"null_in_not_null|{image_name}.{col.name}"))
    for image_name in IMAGES:
        image = env[image_name]
        for col in _cast_columns(plan.spec):
            failed = image[col.name].isNotNull() & F.col(_typed_name(image_name, col)).isNull()
            checks.append((image.isNotNull() & failed, f"cast_failed|{image_name}.{col.name}"))

    key: Column | None = None
    for cond, value in checks:
        # coalesce(cond, false): a null condition (e.g. on an undecoded env) must not "pass through" a when().
        cond = F.coalesce(cond, F.lit(False))
        key = F.when(cond, F.lit(value)) if key is None else key.when(cond, F.lit(value))
    assert key is not None
    return key


def reason_text(plan: TablePlan, key: Column) -> Column:
    """S7 texts (Task 3 K7 wording). They may name a column, never a row value."""
    env = F.col("env")
    op = env["op"]
    state = lambda c: F.when(c.isNull(), F.lit("null")).otherwise(F.lit("set"))  # noqa: E731
    detail = F.substring_index(key, "|", -1)
    code = F.substring_index(key, "|", 1)
    source_type = _struct_field(plan.envelope_type, "source").dataType  # type: ignore[union-attr]
    src_table = _opt(env["source"], source_type, "table", StringType())
    return (
        F.when(code == "too_short", F.concat(F.lit("message too short ("), F.col("_value_len"), F.lit(" bytes)")))
        .when(code == "magic_byte", F.concat(F.lit("magic byte "), F.col("_magic"), F.lit(" != 0")))
        .when(code == "unknown_schema_id", F.concat(F.lit("unknown schema id "), F.col("kafka_value_schema_id")))
        .when(code == "not_envelope", F.lit("value is not a Debezium envelope"))
        .when(code == "avro_decode_error", F.lit("avro decode error (malformed)"))
        .when(code == "unknown_op", F.concat(F.lit("unknown op "), op))
        .when(
            code == "op_invariant",
            F.concat(F.lit("op invariant: op="), op, F.lit(" before="), state(env["before"]), F.lit(" after="),
                     state(env["after"])),
        )
        .when(
            code == "table_mismatch",
            F.concat(F.lit("source.table "), F.coalesce(src_table, F.lit("null")), F.lit(f" != topic table {plan.table}")),
        )
        .when(code == "missing_metadata", F.concat(F.lit("missing "), detail))
        .when(code == "null_in_not_null", F.concat(F.lit("null in not-null column "), detail))
        .when(code == "cast_failed", F.concat(F.lit("cast failed: "), detail))
    )


# ---- S8 enrichment (b = before, a = after, img = row image; typed values come from the pre-computed columns) -------
def _typed_img(op: Column, col: MapColumn) -> Column:
    return F.when(op == "d", F.col(_typed_name("before", col))).otherwise(F.col(_typed_name("after", col)))


def _enrich_orders(spec: TableSpec, env: Column, img: Column) -> dict[str, Column]:
    op, b, a = env["op"], env["before"], env["after"]
    col = spec.column
    transition = F.when(
        (op == "u") & b["status"].isNotNull() & a["status"].isNotNull() & (b["status"] != a["status"]),
        F.concat(b["status"], F.lit("->"), a["status"]),
    )
    updated = col("updated_ts")
    micros = F.unix_micros(F.col(_typed_name("after", updated))) - F.unix_micros(F.col(_typed_name("before", updated)))  # type: ignore[arg-type]
    dwell = (micros.cast(DecimalType(18, 0)) / F.lit(1000000).cast(DecimalType(7, 0))).cast(DecimalType(18, 6))
    quantity = img["quantity"].cast(DecimalType(10, 0))
    return {
        "prev_status": b["status"],
        "status_transition": transition,
        "status_dwell_sec": F.when(transition.isNotNull(), dwell),
        "order_date": F.to_date(F.col("order_ts")),
        "is_final_status": img["status"].isin("DELIVERED", "CANCELLED"),
        "is_amount_ok": F.col("total_amount") == quantity * F.col("unit_price"),
    }


def _enrich_products(spec: TableSpec, env: Column, img: Column) -> dict[str, Column]:
    op = env["op"]
    price = spec.column("unit_price")
    bp, ap = F.col(_typed_name("before", price)), F.col(_typed_name("after", price))  # type: ignore[arg-type]
    return {
        "unit_price_change": F.when(
            (op == "u") & bp.isNotNull() & ap.isNotNull() & (bp != ap), (ap - bp).cast(DecimalType(11, 2))
        )
    }


ENRICHERS: dict[str, Callable[[TableSpec, Column, Column], dict[str, Column]]] = {
    "orders": _enrich_orders,
    "products": _enrich_products,
    "customers": lambda spec, env, img: {},
}


# ---- plan building -----------------------------------------------------------------------------------------------
def decoded_frame(source: DataFrame, decode: DecodePlan) -> DataFrame:
    """Kafka source columns -> Kafka metadata + header fields + decoded envelope `env`."""
    header = header_columns(F.col("value"), F.col("key"))
    return source.select(
        F.col("key").alias("kafka_key"),
        F.col("value").alias("kafka_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("long").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        *[c.alias(name) for name, c in header.items()],
    ).withColumn("env", decode_column(decode, F.col("_payload"), F.col("kafka_value_schema_id")))


def make_table_plan(table: str, spec: TableSpec, decode: DecodePlan, decoded: DataFrame) -> TablePlan:
    envelope_type = decoded.schema["env"].dataType
    unmapped = inspect_target(table, spec, envelope_type)
    return TablePlan(table, spec, decode, unmapped, envelope_type)  # type: ignore[arg-type]


def build_changes_frame(decoded: DataFrame, plan: TablePlan) -> DataFrame:
    """Decoded frame -> one wide frame holding the change-row columns, the quarantine-only columns and `_kind`.

    Three projections on purpose: (1) typed before/after values, (2) the S7 reason key, (3) output columns. Each
    expensive expression is computed once and referenced by name afterwards.
    """
    env = F.col("env")
    op = env["op"]
    staged = decoded.select(
        "*",
        *[
            typed(env[image_name], col).alias(_typed_name(image_name, col))
            for image_name in IMAGES
            for col in _cast_columns(plan.spec)
        ],
    )
    staged = staged.withColumn("_reason_key", reason_key(plan))
    key = F.col("_reason_key")

    img = F.when(op == "d", env["before"]).otherwise(env["after"])
    business = [
        (_typed_img(op, c) if _regex_of(c) is not None else img[c.name]).alias(c.name) for c in plan.spec.columns
    ]
    business += [img[name].alias(name) for name, _ in plan.unmapped]

    et = plan.envelope_type
    source_type: StructType = _struct_field(et, "source").dataType  # type: ignore[union-attr,assignment]
    src = env["source"]
    common = [
        op.alias("cdc_op"),
        (F.coalesce(_opt(src, source_type, "snapshot", StringType()), F.lit("false")) != "false").alias("cdc_is_snapshot"),
        (op == "d").alias("cdc_is_delete"),
        F.timestamp_millis(_opt(src, source_type, "ts_ms", LongType())).alias("cdc_source_ts"),
        F.timestamp_millis(_opt(env, et, "ts_ms", LongType())).alias("cdc_ts"),
        _opt(env, et, "ts_us", LongType()).alias("cdc_ts_us"),
        _opt(env, et, "ts_ns", LongType()).alias("cdc_ts_ns"),
        _opt(src, source_type, "lsn", LongType()).alias("cdc_lsn"),
        _opt(src, source_type, "txId", LongType()).alias("cdc_tx_id"),
        _opt(src, source_type, "table", StringType()).alias("cdc_table"),
        F.col("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_ts"),
        F.col("kafka_key_schema_id"),
        F.col("kafka_value_schema_id"),
        F.current_timestamp().alias("ingest_ts"),
        env["before"].alias("before"),
        env["after"].alias("after"),
        src.alias("cdc_source"),
        _opt(env, et, "transaction", TRANSACTION_TYPE).alias("cdc_transaction"),
    ]
    kind = (
        F.when(F.col("kafka_value").isNull(), F.lit(KIND_TOMBSTONE))
        .when(key.isNotNull(), F.lit(KIND_QUARANTINE))
        .otherwise(F.lit(KIND_CHANGE))
    )
    # Business columns first so the enrichment can read the typed image (order_ts, total_amount, unit_price).
    with_business = staged.select("*", *business)
    enrichment = [c.alias(name) for name, c in ENRICHERS[plan.table](plan.spec, env, img).items()]
    wide = with_business.select(
        *[F.col(c.name) for c in plan.spec.columns],
        *[F.col(name) for name, _ in plan.unmapped],
        *enrichment,
        *common,
        F.col("kafka_key"),
        F.col("kafka_value"),
        F.substring_index(key, "|", 1).alias("quarantine_reason_code"),
        reason_text(plan, key).alias("quarantine_reason"),
        kind.alias("_kind"),
    )
    return wide.withColumn("ingest_date", F.to_date(F.col("ingest_ts")))


def with_batch_id(frame: DataFrame, batch_id: int) -> DataFrame:
    return frame.withColumn("ingest_batch_id", F.lit(batch_id).cast("long"))


def changes_output(frame: DataFrame, plan: TablePlan, batch_id: int) -> DataFrame:
    return with_batch_id(frame.where(F.col("_kind") == KIND_CHANGE), batch_id).select(*plan.changes_columns())


def quarantine_output(frame: DataFrame, batch_id: int) -> DataFrame:
    return with_batch_id(frame.where(F.col("_kind") == KIND_QUARANTINE), batch_id).select(*QUARANTINE_COLUMNS)
