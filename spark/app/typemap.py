"""S5 type map: the single source of truth for typing and NOT NULL rules (spec `## Data model` S4/S5, ADR MA2).

AVRO string-mode decimals carry no scale, so precision/scale come from here, not from PostgreSQL metadata (Spark
never connects to PG). Column order = PG column order = output order (S2). A target-schema column that is not
listed here is "unmapped": kept with its raw AVRO type plus one WARNING per query start (S5). A listed column that
is missing from the target schema fails the start (a dropped column is a breaking change, S12).
"""

from __future__ import annotations

from dataclasses import dataclass

# Kinds: "int", "boolean", "string" are taken verbatim; "decimal(p,s)" and "timestamp" go through the S5
# regex-then-cast rule because the AVRO value is a string.
STRING, INT, BOOLEAN, TIMESTAMP = "string", "int", "boolean", "timestamp"


@dataclass(frozen=True)
class Column:
    name: str
    kind: str  # STRING | INT | BOOLEAN | TIMESTAMP | "decimal(p,s)"
    nullable: bool = False

    @property
    def is_decimal(self) -> bool:
        return self.kind.startswith("decimal(")

    @property
    def precision_scale(self) -> tuple[int, int]:
        p, s = self.kind[len("decimal(") : -1].split(",")
        return int(p), int(s)


@dataclass(frozen=True)
class TableSpec:
    name: str
    pk: str
    columns: tuple[Column, ...]

    def column(self, name: str) -> Column | None:
        for col in self.columns:
            if col.name == name:
                return col
        return None


TYPE_MAP: dict[str, TableSpec] = {
    "customers": TableSpec(
        "customers",
        "customer_id",
        (
            Column("customer_id", INT),
            Column("first_name", STRING),
            Column("last_name", STRING),
            Column("email", STRING),
            Column("city", STRING, nullable=True),  # the only nullable row field (Task 2 E5)
            Column("country", STRING),
            Column("is_active", BOOLEAN),
            Column("signup_ts", TIMESTAMP),
        ),
    ),
    "products": TableSpec(
        "products",
        "product_id",
        (
            Column("product_id", INT),
            Column("sku", STRING),
            Column("product_name", STRING),
            Column("category", STRING),
            Column("unit_price", "decimal(10,2)"),
            Column("weight_kg", "decimal(10,3)"),
            Column("stock_qty", INT),
            Column("is_available", BOOLEAN),
            Column("created_ts", TIMESTAMP),
        ),
    ),
    "orders": TableSpec(
        "orders",
        "order_id",
        (
            Column("order_id", INT),
            Column("customer_id", INT),
            Column("product_id", INT),
            Column("quantity", INT),
            Column("unit_price", "decimal(10,2)"),
            Column("total_amount", "decimal(10,2)"),
            Column("status", STRING),
            Column("payment_method", STRING),
            Column("is_gift", BOOLEAN),
            Column("order_ts", TIMESTAMP),
            Column("updated_ts", TIMESTAMP),
        ),
    ),
}

# Spark simpleString of the RAW type inside before/after that each kind must arrive as. Decimals and timestamps
# arrive as strings (Debezium decimal.handling.mode=string, ZonedTimestamp).
RAW_SPARK_TYPE = {STRING: "string", INT: "int", BOOLEAN: "boolean", TIMESTAMP: "string"}


def raw_type_of(col: Column) -> str:
    return "string" if col.is_decimal else RAW_SPARK_TYPE[col.kind]


# The regexes run in Spark SQL `rlike`, i.e. java.util.regex: there `$` also matches BEFORE a final line terminator,
# so "19.90\n" would pass `...$` and then cast (Spark trims it). `\z` is the true end of input.
def decimal_regex(precision: int, scale: int) -> str:
    """S5 decimal rule `^-?[0-9]{1,p-s}(\\.[0-9]{1,s})?` anchored at the end with `\\z` – rejects garbage, overflow,
    extra fraction digits and trailing whitespace, which non-ANSI Spark would turn into null, round or trim."""
    return rf"^-?[0-9]{{1,{precision - scale}}}(\.[0-9]{{1,{scale}}})?\z"


# S5 timestamp rule: ZonedTimestamp in UTC with 0-6 fraction digits. Spark's cast alone would also accept a date
# only, a space instead of 'T' and offsets, which would hide a contract break.
TIMESTAMP_REGEX = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z\z"
