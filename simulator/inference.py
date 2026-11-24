"""Generic CSV column type inference (spec, Data model section M3).

Candidates are tried in a fixed order (integer -> decimal -> boolean -> timestamp -> text); the first one that
matches ALL non-empty values of a column wins. Money is never inferred as float: decimals become NUMERIC(p,s).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Iterable, Sequence

INT_RE = re.compile(r"^-?(0|[1-9][0-9]*)$")
DEC_RE = re.compile(r"^-?[0-9]+\.[0-9]+$")
BOOL_VALUES = frozenset({"true", "false"})
TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
TS_FORMAT = "%Y-%m-%d %H:%M:%S"

INT32_MIN, INT32_MAX = -(2**31), 2**31 - 1
INT64_MIN, INT64_MAX = -(2**63), 2**63 - 1
# p floor of 10 leaves headroom for simulated values (prices x quantities) beyond the seed's widest value.
MIN_PRECISION = 10
# Spark DecimalType supports at most 38 digits; anything wider would break the lake layers later.
MAX_PRECISION = 38


class InferenceError(ValueError):
    """A column cannot be represented under the contract (e.g. decimal wider than 38 digits)."""


@dataclass(frozen=True)
class ColumnType:
    """Inferred PG type of one column.

    kind is one of: integer, bigint, numeric, boolean, timestamptz, text.
    mixed=True means some values looked typed and others did not, so TEXT was chosen (logged as WARNING).
    """

    kind: str
    nullable: bool
    precision: int | None = None
    scale: int | None = None
    mixed: bool = False

    @property
    def is_integer(self) -> bool:
        return self.kind in ("integer", "bigint")

    def sql_type(self) -> str:
        """Human-readable PG type, used for logs and tests (DDL is composed separately with psycopg.sql)."""
        if self.kind == "numeric":
            return f"NUMERIC({self.precision},{self.scale})"
        return {
            "integer": "INTEGER",
            "bigint": "BIGINT",
            "boolean": "BOOLEAN",
            "timestamptz": "TIMESTAMPTZ",
            "text": "TEXT",
        }[self.kind]


def is_int(value: str) -> bool:
    return INT_RE.match(value) is not None


def is_decimal(value: str) -> bool:
    return DEC_RE.match(value) is not None or is_int(value)


def is_bool(value: str) -> bool:
    return value.lower() in BOOL_VALUES


def is_timestamp(value: str) -> bool:
    if TS_RE.match(value) is None:
        return False
    try:
        datetime.strptime(value, TS_FORMAT)
    except ValueError:
        # Shape is right but the date is impossible (e.g. 2025-02-30): not a timestamp.
        return False
    return True


def _decimal_precision_scale(values: Sequence[str]) -> tuple[int, int]:
    int_digits = 0
    scale = 0
    for v in values:
        digits = v.lstrip("-")
        whole, _, frac = digits.partition(".")
        int_digits = max(int_digits, len(whole))
        scale = max(scale, len(frac))
    return int_digits, scale


def _numeric(column: str, values: Sequence[str], nullable: bool) -> ColumnType:
    int_digits, scale = _decimal_precision_scale(values)
    precision = max(MIN_PRECISION, int_digits + scale)
    if precision > MAX_PRECISION:
        raise InferenceError(
            f"column {column} needs NUMERIC({precision},{scale}); more than {MAX_PRECISION} digits is not supported"
        )
    return ColumnType("numeric", nullable, precision, scale)


def infer_column(column: str, raw_values: Iterable[str | None]) -> ColumnType:
    """Infer the PG type of one column from all its raw CSV values ('' or None = missing)."""
    all_values = list(raw_values)
    values = [v for v in all_values if v is not None and v != ""]
    nullable = len(values) < len(all_values)

    if not values:
        # No evidence for any other type.
        return ColumnType("text", True)

    if all(is_int(v) for v in values):
        ints = [int(v) for v in values]
        if all(INT32_MIN <= i <= INT32_MAX for i in ints):
            return ColumnType("integer", nullable)
        if all(INT64_MIN <= i <= INT64_MAX for i in ints):
            return ColumnType("bigint", nullable)
        return _numeric(column, values, nullable)

    if all(is_decimal(v) for v in values):
        return _numeric(column, values, nullable)

    if all(is_bool(v) for v in values):
        return ColumnType("boolean", nullable)

    if all(is_timestamp(v) for v in values):
        return ColumnType("timestamptz", nullable)

    # Plain text (names, codes) vs. "mixed": mixed = at least one value would have matched a typed candidate.
    mixed = any(is_decimal(v) or is_bool(v) or is_timestamp(v) for v in values)
    return ColumnType("text", nullable, mixed=mixed)


def convert_value(ctype: ColumnType, raw: str | None) -> object:
    """Convert a raw CSV string to the Python value matching the inferred type (so PG never re-parses text)."""
    if raw is None or raw == "":
        return None
    if ctype.is_integer:
        return int(raw)
    if ctype.kind == "numeric":
        return Decimal(raw)
    if ctype.kind == "boolean":
        return raw.lower() == "true"
    if ctype.kind == "timestamptz":
        # Decision D2: CSV timestamps carry no zone and are read as UTC; always hand PG an aware datetime.
        return datetime.strptime(raw, TS_FORMAT).replace(tzinfo=timezone.utc)
    return raw
