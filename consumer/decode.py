"""AVRO body decoding with the writer schema only, plus K8.2 logical-type rendering (ADR 0003 section 2, KA1/KA2).

- No reader schema: every message is decoded with its own writer schema, so a new optional column simply appears
  and nothing is back-filled (K9).
- `return_record_name=False` (fastavro default): unions come back as the plain branch value, never `{"long": 1}`
  (K8.1, AC8 `union_wrapped=0`).
- AVRO logical types: fastavro would return Decimal/date/datetime/UUID objects, which json cannot serialise and
  which would print decimals like `0E-2`. We replace the readers in `fastavro.read.LOGICAL_READERS` (the documented
  extension point, also used by the C extension) so the decoded tree already holds the final K8.2 strings. The
  table is process-global, so the override happens once, at import of this module.
- Debezium semantic types (`connect.name`) are never interpreted: decimals and ZonedTimestamps arrive as AVRO
  strings and stay verbatim (K8.1, MR3).
"""

from __future__ import annotations

import io
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

import fastavro
import fastavro.read

from .wire import DecodeError

ENVELOPE_FIELDS = frozenset({"before", "after", "source", "op"})

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_EPOCH_DATE = date(1970, 1, 1)

LogicalReader = Callable[..., Any]


def iso_from_epoch(value: int, units_per_second: int, digits: int, utc_suffix: bool) -> str:
    """Epoch value -> ISO-8601 with a fixed number of fraction digits. Integer maths, so no float rounding."""
    seconds, fraction = divmod(int(value), units_per_second)
    moment = _EPOCH + timedelta(seconds=seconds)
    # Explicit zero padding: strftime('%Y') does not pad years < 1000 on glibc.
    text = (
        f"{moment.year:04d}-{moment.month:02d}-{moment.day:02d}T"
        f"{moment.hour:02d}:{moment.minute:02d}:{moment.second:02d}.{fraction:0{digits}d}"
    )
    return text + "Z" if utc_suffix else text


def _time_of_day(value: int, units_per_second: int, digits: int) -> str:
    seconds, fraction = divmod(int(value), units_per_second)
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}.{fraction:0{digits}d}"


def _wrap_decimal(builtin: LogicalReader) -> LogicalReader:
    def read(data: Any, writer_schema: Any = None, reader_schema: Any = None) -> str:
        # The built-in reader knows scale/precision; format "f" keeps the full scale and never uses an exponent.
        return format(builtin(data, writer_schema, reader_schema), "f")

    return read


def _read_date(data: Any, writer_schema: Any = None, reader_schema: Any = None) -> str:
    return (_EPOCH_DATE + timedelta(days=int(data))).isoformat()


def _read_uuid(data: Any, writer_schema: Any = None, reader_schema: Any = None) -> str:
    try:
        return str(uuid.UUID(str(data)))
    except ValueError:
        # A malformed uuid string is still a valid AVRO string: print it as received instead of dropping the record.
        return str(data)


def _make_overrides() -> dict[str, LogicalReader]:
    builtin = fastavro.read.LOGICAL_READERS
    return {
        "bytes-decimal": _wrap_decimal(builtin["bytes-decimal"]),
        "fixed-decimal": _wrap_decimal(builtin["fixed-decimal"]),
        "int-date": _read_date,
        "int-time-millis": lambda d, w=None, r=None: _time_of_day(d, 1000, 3),
        "long-time-micros": lambda d, w=None, r=None: _time_of_day(d, 1_000_000, 6),
        "long-timestamp-millis": lambda d, w=None, r=None: iso_from_epoch(d, 1000, 3, True),
        "long-timestamp-micros": lambda d, w=None, r=None: iso_from_epoch(d, 1_000_000, 6, True),
        "long-local-timestamp-millis": lambda d, w=None, r=None: iso_from_epoch(d, 1000, 3, False),
        "long-local-timestamp-micros": lambda d, w=None, r=None: iso_from_epoch(d, 1_000_000, 6, False),
        "string-uuid": _read_uuid,
    }


_OVERRIDES = _make_overrides()
fastavro.read.LOGICAL_READERS.update(_OVERRIDES)


def decode_avro(payload: bytes, writer_schema: Any) -> Any:
    """Decode an AVRO body (header already stripped) or raise DecodeError `avro decode error (<class>)`."""
    try:
        return fastavro.schemaless_reader(io.BytesIO(payload), writer_schema, None)
    except Exception as exc:  # truncated body, wrong schema, overflow in a logical reader ...
        raise DecodeError(f"avro decode error ({type(exc).__name__})") from None


def is_debezium_envelope(writer_schema: Any) -> bool:
    """K4.1: a record whose field names include before/after/source/op (independent of the record name)."""
    if not isinstance(writer_schema, dict) or writer_schema.get("type") != "record":
        return False
    names = {field.get("name") for field in writer_schema.get("fields", [])}
    return ENVELOPE_FIELDS <= names
