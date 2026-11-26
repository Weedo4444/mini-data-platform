"""Offline test doubles: Confluent frames built with fastavro's writer, a fake Schema Registry, fake messages.

No broker and no registry are needed (AC17). Host names in this package are deliberately fake (`sr.test`), so the
AC16 grep for real addresses stays empty.
"""

from __future__ import annotations

import io
import json
import struct
from pathlib import Path
from typing import Any

import fastavro

FIXTURES = Path(__file__).parent / "fixtures"
SR_URL = "http://sr.test:1"

# Real Debezium 2.7 schemas of shop.public.orders, saved from the live registry (Task 2 contract).
ORDERS_KEY_SCHEMA: dict[str, Any] = json.loads((FIXTURES / "orders_key.avsc").read_text())
ORDERS_VALUE_SCHEMA: dict[str, Any] = json.loads((FIXTURES / "orders_value.avsc").read_text())
ORDERS_KEY_ID = 5
ORDERS_VALUE_ID = 6


def frame(schema: dict[str, Any], datum: Any, schema_id: int, magic: int = 0) -> bytes:
    """Confluent wire format: magic byte, 4-byte big-endian schema id, AVRO binary body."""
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, fastavro.parse_schema(json.loads(json.dumps(schema))), datum)
    return struct.pack(">BI", magic, schema_id) + buf.getvalue()


class FakeRegistry:
    """Callable used as `fetch` by SchemaRegistryClient. Records every URL it was asked for."""

    def __init__(self, schemas: dict[int, Any] | None = None) -> None:
        self.schemas: dict[int, Any] = dict(schemas or {})
        self.calls: list[str] = []
        self.failures: list[BaseException | int] = []  # consumed first: exception -> raise, int -> HTTP status

    def __call__(self, url: str, timeout: float) -> tuple[int, bytes]:
        self.calls.append(url)
        if self.failures:
            failure = self.failures.pop(0)
            if isinstance(failure, BaseException):
                raise failure
            return failure, b""
        schema_id = int(url.rsplit("/", 1)[1])
        if schema_id not in self.schemas:
            return 404, b'{"error_code":40403,"message":"Schema not found"}'
        entry = self.schemas[schema_id]
        if isinstance(entry, tuple):  # (schemaType, schema text) for non-AVRO tests
            return 200, json.dumps({"schemaType": entry[0], "schema": entry[1]}).encode()
        return 200, json.dumps({"schema": json.dumps(entry)}).encode()


class FakeMessage:
    def __init__(
        self,
        topic: str,
        offset: int,
        key: bytes | None,
        value: bytes | None,
        *,
        partition: int = 0,
        ts: int = 1_795_687_330_800,
        headers: list[tuple[str, bytes | None]] | None = None,
    ) -> None:
        self._topic, self._offset, self._key, self._value = topic, offset, key, value
        self._partition, self._ts, self._headers = partition, ts, headers

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def timestamp(self) -> tuple[int, int]:
        return 1, self._ts

    def headers(self) -> list[tuple[str, bytes | None]] | None:
        return self._headers

    def error(self) -> None:
        return None


def order_row(order_id: int = 1238, status: str = "PAID", updated_ts: str = "2026-11-25T10:01:40.5Z") -> dict:
    return {
        "order_id": order_id,
        "customer_id": 12,
        "product_id": 7,
        "quantity": 2,
        "unit_price": "19.90",
        "total_amount": "39.80",
        "status": status,
        "payment_method": "card",
        "is_gift": False,
        "order_ts": "2026-11-25T10:01:02.123456Z",
        "updated_ts": updated_ts,
    }


def source(ts_ms: int = 1_795_687_330_700, snapshot: str | None = "false") -> dict:
    return {
        "version": "2.7.4.Final",
        "connector": "postgresql",
        "name": "shop",
        "ts_ms": ts_ms,
        "snapshot": snapshot,
        "db": "shop",
        "sequence": '["26843000","26843512"]',
        "ts_us": ts_ms * 1000,
        "ts_ns": ts_ms * 1_000_000,
        "schema": "public",
        "table": "orders",
        "txId": 1234,
        "lsn": 26843512,
        "xmin": None,
    }


def envelope(op: str, before: dict | None, after: dict | None, ts_ms: int = 1_795_687_331_020) -> dict:
    return {
        "before": before,
        "after": after,
        "source": source(),
        "transaction": None,
        "op": op,
        "ts_ms": ts_ms,
        "ts_us": ts_ms * 1000 + 123,
        "ts_ns": ts_ms * 1_000_000 + 123_000,
    }


def orders_message(offset: int, op: str, before: dict | None, after: dict | None, order_id: int = 1238) -> FakeMessage:
    return FakeMessage(
        "shop.public.orders",
        offset,
        frame(ORDERS_KEY_SCHEMA, {"order_id": order_id}, ORDERS_KEY_ID),
        frame(ORDERS_VALUE_SCHEMA, envelope(op, before, after), ORDERS_VALUE_ID),
    )
