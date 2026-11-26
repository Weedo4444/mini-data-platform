"""AVRO decoding (unions, logical types K8.2), envelope detection, pretty/json rendering, masking."""

from __future__ import annotations

import io
import json
import struct
import unittest
import uuid
from datetime import date, datetime, time, timezone
from decimal import Decimal

import fastavro

from consumer.decode import decode_avro, is_debezium_envelope
from consumer.render import Masker, pretty_value, raw_bytes, render_headers, to_json_line, to_jsonable
from consumer.wire import DecodeError

from .helpers import ORDERS_VALUE_SCHEMA, envelope, order_row


def roundtrip(schema: dict, datum: object) -> object:
    parsed = fastavro.parse_schema(json.loads(json.dumps(schema)))
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, parsed, datum)
    return decode_avro(buf.getvalue(), parsed)


def field(type_: object) -> dict:
    return {"type": "record", "name": "R", "fields": [{"name": "f", "type": type_}]}


def rt(type_: object, value: object) -> object:
    """Round-trip one value through a single-field record and return the decoded field."""
    return roundtrip(field(type_), {"f": value})["f"]  # type: ignore[index]


class UnionAndContractTest(unittest.TestCase):
    def test_unions_are_unwrapped_and_strings_verbatim(self) -> None:
        before = order_row(status="PAID", updated_ts="2026-11-25T10:01:40Z")
        after = order_row(status="CANCELLED", updated_ts="2026-11-25T10:02:10.7Z")
        decoded = roundtrip(ORDERS_VALUE_SCHEMA, envelope("u", before, after))
        self.assertEqual(decoded["before"], before)  # plain dict, not {"shop.public.orders.Value": {...}}
        self.assertEqual(decoded["after"]["unit_price"], "19.90")  # decimal string kept, no float
        self.assertEqual(decoded["after"]["updated_ts"], "2026-11-25T10:02:10.7Z")  # variable fraction kept
        self.assertEqual(decoded["before"]["updated_ts"], "2026-11-25T10:01:40Z")
        self.assertEqual(decoded["ts_ms"], 1_795_687_331_020)  # ["null","long"] -> plain int
        self.assertIsNone(decoded["transaction"])
        self.assertEqual(decoded["source"]["snapshot"], "false")
        self.assertEqual(list(decoded), ["before", "after", "source", "transaction", "op", "ts_ms", "ts_us", "ts_ns"])

    def test_envelope_detection_by_field_names(self) -> None:
        self.assertTrue(is_debezium_envelope(fastavro.parse_schema(json.loads(json.dumps(ORDERS_VALUE_SCHEMA)))))
        self.assertFalse(is_debezium_envelope(fastavro.parse_schema(field("int"))))
        self.assertFalse(is_debezium_envelope(fastavro.parse_schema("string")))

    def test_truncated_body_is_decode_error(self) -> None:
        parsed = fastavro.parse_schema(field("string"))
        with self.assertRaises(DecodeError) as ctx:
            decode_avro(b"\x10ab", parsed)  # declares 8 chars, has 2
        self.assertTrue(ctx.exception.reason.startswith("avro decode error ("))


class LogicalTypeTest(unittest.TestCase):
    """K8.2: every logical type renders to its fixed string, whatever object the library would return."""

    def test_decimal_bytes_and_fixed(self) -> None:
        dec = {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}
        self.assertEqual(rt(dec, Decimal("19.90")), "19.90")
        self.assertEqual(rt(dec, Decimal("0")), "0.00")  # never 0E-2
        self.assertEqual(rt(dec, Decimal("-100.00")), "-100.00")
        fixed = {"type": "fixed", "name": "F", "size": 8, "logicalType": "decimal", "precision": 10, "scale": 3}
        self.assertEqual(rt(fixed, Decimal("0.350")), "0.350")

    def test_date_and_times(self) -> None:
        self.assertEqual(rt({"type": "int", "logicalType": "date"}, date(2026, 11, 26)), "2026-11-26")
        tm = {"type": "int", "logicalType": "time-millis"}
        self.assertEqual(rt(tm, time(10, 2, 10, 700000)), "10:02:10.700")
        tu = {"type": "long", "logicalType": "time-micros"}
        self.assertEqual(rt(tu, time(10, 2, 10, 5)), "10:02:10.000005")

    def test_timestamps(self) -> None:
        moment = datetime(2026, 11, 26, 10, 2, 10, 700000, tzinfo=timezone.utc)
        cases = {
            "timestamp-millis": "2026-11-26T10:02:10.700Z",
            "timestamp-micros": "2026-11-26T10:02:10.700000Z",
            "local-timestamp-millis": "2026-11-26T10:02:10.700",
            "local-timestamp-micros": "2026-11-26T10:02:10.700000",
        }
        for logical, expected in cases.items():
            datum = moment.replace(tzinfo=None) if logical.startswith("local") else moment
            with self.subTest(logical):
                self.assertEqual(rt({"type": "long", "logicalType": logical}, datum), expected)

    def test_uuid(self) -> None:
        value = uuid.UUID("12345678-1234-5678-1234-567812345678")
        self.assertEqual(rt({"type": "string", "logicalType": "uuid"}, value), str(value))

    def test_bytes_nan_and_json_safety(self) -> None:
        decoded = roundtrip(
            {"type": "record", "name": "R", "fields": [
                {"name": "b", "type": "bytes"},
                {"name": "n", "type": "double"},
                {"name": "i", "type": "float"},
                {"name": "e", "type": {"type": "enum", "name": "E", "symbols": ["A", "B"]}},
                {"name": "m", "type": {"type": "map", "values": "long"}},
            ]},
            {"b": b"\x01\xff", "n": float("nan"), "i": float("-inf"), "e": "B", "m": {"x": 1}},
        )
        value = to_jsonable(decoded)
        self.assertEqual(value, {"b": "01ff", "n": "NaN", "i": "-Infinity", "e": "B", "m": {"x": 1}})
        to_json_line(value)  # allow_nan=False must not raise


class RenderTest(unittest.TestCase):
    def test_json_is_compact_utf8_one_line(self) -> None:
        line = to_json_line({"topic": "t", "city": "Kraków", "note": "a\nb"})
        self.assertEqual(line, '{"topic":"t","city":"Kraków","note":"a\\nb"}')

    def test_pretty_scalars(self) -> None:
        self.assertEqual(pretty_value(None), "null")
        self.assertEqual(pretty_value(True), "true")
        self.assertEqual(pretty_value(""), '""')
        self.assertEqual(pretty_value("null"), '"null"')
        self.assertEqual(pretty_value("19.90"), "19.90")
        self.assertEqual(pretty_value("a\tb\nc\x01"), "a\\tb\\nc\\u0001")
        self.assertEqual(pretty_value({"a": 1, "b": [1, None]}), "{a: 1, b: [1, null]}")

    def test_raw_bytes_and_headers(self) -> None:
        self.assertEqual(raw_bytes(b"k1"), ("k1", "utf8"))
        self.assertEqual(raw_bytes(b"k1\xff"), ("6b31ff", "hex"))
        self.assertEqual(
            render_headers([("a", b"x"), ("b", b"\xff"), ("c", None)]),
            [{"key": "a", "value": "x", "format": "utf8"}, {"key": "b", "value": "ff", "format": "hex"},
             {"key": "c", "value": None, "format": None}],
        )
        self.assertEqual(render_headers(None), [])

    def test_masking(self) -> None:
        masker = Masker(key=b"k" * 32)
        row = {"customer_id": 1, "first_name": "Anna", "email": "a@example.com", "last_name": None, "city": "Kraków"}
        masked = masker.mask_row(row)
        self.assertRegex(masked["first_name"], r"^\*\*\*[0-9a-f]{8}$")
        self.assertIsNone(masked["last_name"])
        self.assertEqual((masked["customer_id"], masked["city"]), (1, "Kraków"))  # city and ids not masked
        self.assertEqual(masker.mask("Anna"), masked["first_name"])  # stable within a run
        self.assertNotEqual(Masker().mask("Anna"), masked["first_name"])  # random key per process


if __name__ == "__main__":
    unittest.main()
