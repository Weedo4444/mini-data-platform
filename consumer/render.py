"""Output rendering: json record (K3), pretty line (K6), PII masking (K5), raw bytes (K8.3), K8.2 leftovers.

The record dict built by the processor is the single source of truth: json mode dumps it, pretty mode renders the
same dict, so both formats always show the same (masked) values.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import secrets
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any
from uuid import UUID

from .decode import iso_from_epoch

PII_FIELDS = ("first_name", "last_name", "email")
OP_LABELS = {"r": "SNAPSHOT", "c": "INSERT", "u": "UPDATE", "d": "DELETE"}
LABEL_WIDTH = 8


# ---- value normalisation (K8.2) --------------------------------------------------------------------------------
def to_jsonable(value: Any) -> Any:
    """Turn the decoded tree into JSON-native values: bytes -> hex, NaN/Inf -> strings (json allow_nan=False).

    The logical readers in decode.py already return strings; the Decimal/datetime branches are only a safety net
    so an unexpected library object can never crash the printer or turn into an exponent/float.
    """
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return value
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.isoformat().replace("+00:00", "Z")
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    return str(value)


def raw_bytes(data: bytes) -> tuple[str, str]:
    """K8.3: (text, 'utf8') when the bytes are strict UTF-8, else (lowercase hex, 'hex')."""
    try:
        return data.decode("utf-8"), "utf8"
    except UnicodeDecodeError:
        return data.hex(), "hex"


def render_headers(headers: list[tuple[str, bytes | None]] | None) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for key, raw in headers or []:
        if raw is None:
            out.append({"key": key, "value": None, "format": None})
        else:
            text, fmt = raw_bytes(bytes(raw))
            out.append({"key": key, "value": text, "format": fmt})
    return out


# ---- masking (K5, KA3) ------------------------------------------------------------------------------------------
class Masker:
    """HMAC-SHA256 with a per-process random key: stable within one run (a `u` diff still shows whether an email
    changed), not joinable across runs, and no secret to manage. The key is never logged."""

    def __init__(self, key: bytes | None = None) -> None:
        self._key = key if key is not None else secrets.token_bytes(32)

    def mask(self, value: Any) -> Any:
        if value is None:
            return None
        text = value if isinstance(value, str) else str(value)
        return "***" + hmac.new(self._key, text.encode("utf-8"), hashlib.sha256).hexdigest()[:8]

    def mask_row(self, row: Any) -> Any:
        if not isinstance(row, dict):
            return row
        return {k: (self.mask(v) if k in PII_FIELDS else v) for k, v in row.items()}


# ---- json (K3) --------------------------------------------------------------------------------------------------
def to_json_line(record: dict[str, Any]) -> str:
    # Compact separators and insertion order are binding (the AC helpers grep '"topic":"shop.public.products"').
    return json.dumps(record, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


# ---- pretty (K6) ------------------------------------------------------------------------------------------------
def _escape(text: str) -> str:
    out = []
    for ch in text:
        code = ord(ch)
        if ch == "\n":
            out.append("\\n")
        elif ch == "\t":
            out.append("\\t")
        elif ch == "\r":
            out.append("\\r")
        elif code < 0x20 or code == 0x7F:
            out.append(f"\\u{code:04x}")
        else:
            out.append(ch)
    return "".join(out)


def pretty_value(value: Any) -> str:
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, str):
        # Unquoted and verbatim, except the two strings that would otherwise read as something else.
        if value == "":
            return '""'
        if value == "null":
            return '"null"'
        return _escape(value)
    if isinstance(value, dict):
        return "{" + ", ".join(f"{_escape(str(k))}: {pretty_value(v)}" for k, v in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ", ".join(pretty_value(v) for v in value) + "]"
    return str(value)


def _pretty_key(record: dict[str, Any]) -> str:
    fmt, key = record["key_format"], record["key"]
    if fmt is None:
        return "null"
    if fmt == "raw_utf8":
        return "raw:" + json.dumps(key, ensure_ascii=False)
    if fmt == "raw_hex":
        return "hex:" + key
    return pretty_value(key)


def _iso_ms(epoch_ms: Any) -> str:
    if not isinstance(epoch_ms, int) or isinstance(epoch_ms, bool):
        return pretty_value(epoch_ms)
    try:
        return iso_from_epoch(epoch_ms, 1000, 3, True)
    except (OverflowError, ValueError):
        return str(epoch_ms)


def _same(a: Any, b: Any) -> bool:
    # Type-aware: 1 == True in Python, but a column changing from 1 to true is a change worth showing.
    return type(a) is type(b) and a == b


def _update_diff(before: dict[str, Any], after: dict[str, Any]) -> str:
    changes = [
        f"{_escape(name)}: {pretty_value(before.get(name))} -> {pretty_value(new)}"
        for name, new in after.items()
        if not _same(before.get(name), new)
    ]
    return ", ".join(changes) if changes else "(no column changed)"


def _debezium_payload(op: Any, before: Any, after: Any) -> str:
    full = f"before={pretty_value(before)} after={pretty_value(after)}"
    if op in ("r", "c"):
        return f"after={pretty_value(after)}" if before is None and isinstance(after, dict) else full
    if op == "u":
        return _update_diff(before, after) if isinstance(before, dict) and isinstance(after, dict) else full
    if op == "d":
        return f"before={pretty_value(before)}" if isinstance(before, dict) and after is None else full
    return full  # t, m or unknown: show both images, nothing hidden


def to_pretty_line(record: dict[str, Any]) -> str:
    sid = record["value_schema_id"]
    prefix = f"{record['topic']}[{record['partition']}]@{record['offset']} sid={'-' if sid is None else sid}"
    if record["tombstone"]:
        label, when, payload = "TOMBSTONE", f"kafka_ts={_iso_ms(record['kafka_ts_ms'])}", "(no value)"
    elif record["value_format"] == "debezium":
        op = record["op"]
        label = OP_LABELS.get(op, f"OP:{op}")
        source = record["source"]
        commit = source.get("ts_ms") if isinstance(source, dict) else None
        when = f"commit={_iso_ms(commit)}"
        payload = _debezium_payload(op, record["before"], record["after"])
    else:
        label, when = "RECORD", f"kafka_ts={_iso_ms(record['kafka_ts_ms'])}"
        payload = f"value={pretty_value(record['value'])}"
    return f"{prefix} {label:<{LABEL_WIDTH}} key={_pretty_key(record)} {when} | {payload}"
