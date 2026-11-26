"""Message -> record mapping: K3 json shapes, K6 pretty lines per op, tombstone, errors, schema change (K7)."""

from __future__ import annotations

import json
import logging
import unittest

from consumer.processor import MessageProcessor
from consumer.registry import SchemaRegistryClient

from .helpers import (
    ORDERS_KEY_ID,
    ORDERS_KEY_SCHEMA,
    ORDERS_VALUE_ID,
    ORDERS_VALUE_SCHEMA,
    SR_URL,
    FakeMessage,
    FakeRegistry,
    frame,
    order_row,
    orders_message,
)

EVT_V1 = {"type": "record", "name": "Evt", "fields": [{"name": "id", "type": "int"}]}
EVT_V2 = {"type": "record", "name": "Evt", "fields": [
    {"name": "id", "type": "int"}, {"name": "note", "type": ["null", "string"], "default": None}]}
CUSTOMER_VALUE = {"type": "record", "name": "Envelope", "fields": [
    {"name": "before", "type": ["null", {"type": "record", "name": "Value", "fields": [
        {"name": "customer_id", "type": "int"}, {"name": "first_name", "type": "string"},
        {"name": "email", "type": "string"}, {"name": "city", "type": ["null", "string"], "default": None}]}],
     "default": None},
    {"name": "after", "type": ["null", "Value"], "default": None},
    {"name": "source", "type": {"type": "record", "name": "Source", "fields": [{"name": "ts_ms", "type": "long"}]}},
    {"name": "op", "type": "string"},
    {"name": "ts_ms", "type": ["null", "long"], "default": None},
]}


class ProcessorTestBase(unittest.TestCase):
    output = "json"
    mask = False

    def setUp(self) -> None:
        self.fake = FakeRegistry({
            ORDERS_KEY_ID: ORDERS_KEY_SCHEMA, ORDERS_VALUE_ID: ORDERS_VALUE_SCHEMA,
            11: EVT_V1, 12: EVT_V2, 20: CUSTOMER_VALUE,
        })
        registry = SchemaRegistryClient(SR_URL, fetch=self.fake, sleep=lambda s: None)
        self.proc = MessageProcessor(registry, self.output, self.mask)

    def line(self, msg: FakeMessage) -> str:
        outcome = self.proc.process(msg)
        self.assertIsNone(outcome.error)
        assert outcome.line is not None
        return outcome.line


class JsonRecordTest(ProcessorTestBase):
    def test_debezium_record_field_order_k3(self) -> None:
        rec = json.loads(self.line(orders_message(5123, "u", order_row(), order_row(status="CANCELLED"))))
        self.assertEqual(list(rec), [
            "topic", "partition", "offset", "kafka_ts_ms", "headers", "key_format", "key_schema_id", "key",
            "value_format", "value_schema_id", "tombstone", "op", "before", "after", "source", "ts_ms", "ts_us",
            "ts_ns", "transaction", "consumed_ts_ms"])
        self.assertEqual(rec["key"], {"order_id": 1238})
        self.assertEqual((rec["key_format"], rec["key_schema_id"]), ("avro", ORDERS_KEY_ID))
        self.assertEqual((rec["value_format"], rec["value_schema_id"]), ("debezium", ORDERS_VALUE_ID))
        self.assertEqual((rec["headers"], rec["tombstone"], rec["op"]), ([], False, "u"))
        self.assertEqual(rec["after"]["unit_price"], "19.90")
        self.assertEqual(list(rec["source"])[:4], ["version", "connector", "name", "ts_ms"])
        self.assertIsInstance(rec["consumed_ts_ms"], int)

    def test_compact_grep_contract(self) -> None:
        line = self.line(orders_message(1, "c", None, order_row(order_id=7), order_id=7))
        self.assertTrue(line.startswith('{"topic":"shop.public.orders","partition":0,"offset":1,'))
        self.assertIn('"key":{"order_id":7}', line)

    def test_plain_avro_record_and_schema_change(self) -> None:
        with self.assertLogs("consumer", logging.INFO) as logs:
            r0 = json.loads(self.line(FakeMessage("t3test.events", 0, None, frame(EVT_V1, {"id": 1}, 11))))
            self.line(FakeMessage("t3test.events", 1, None, frame(EVT_V1, {"id": 2}, 11)))
            r2 = json.loads(self.line(FakeMessage("t3test.events", 2, None, frame(EVT_V2, {"id": 3, "note": "x"}, 12))))
        self.assertEqual((r0["value_format"], r0["value"], r0["key_format"], r0["key"]), ("avro", {"id": 1}, None, None))
        self.assertNotIn("op", r0)
        self.assertEqual(r2["value"], {"id": 3, "note": "x"})
        changes = [m for m in logs.output if "schema change" in m]
        self.assertEqual(changes, ["INFO:consumer:schema change on t3test.events: value schema id 11 -> 12"])

    def test_tombstone_with_raw_key(self) -> None:
        with self.assertLogs("consumer", logging.WARNING) as logs:
            rec = json.loads(self.line(FakeMessage("t3test.events", 4, b"k1", None)))
        self.assertEqual(list(rec), [
            "topic", "partition", "offset", "kafka_ts_ms", "headers", "key_format", "key_schema_id", "key",
            "value_format", "value_schema_id", "tombstone", "consumed_ts_ms"])
        self.assertEqual((rec["tombstone"], rec["value_format"], rec["value_schema_id"]), (True, None, None))
        self.assertEqual((rec["key_format"], rec["key"]), ("raw_utf8", "k1"))
        self.assertIn(
            "decode error topic=t3test.events partition=0 offset=4 part=key reason=message too short (2 bytes) – key printed raw",
            logs.output[0])
        self.assertEqual(self.proc.stats.key_warnings, 1)

    def test_bad_value_is_error_without_record(self) -> None:
        cases = [
            (b"not-avro", "magic byte 110 != 0"),
            (b"\x00\x00", "message too short (2 bytes)"),
            (b"\x00\x00\x00\x00\x63", "unknown schema id 99"),
        ]
        for offset, (value, reason) in enumerate(cases):
            with self.subTest(reason), self.assertLogs("consumer", logging.ERROR) as logs:
                outcome = self.proc.process(FakeMessage("t3test.events", offset, b"k0", value))
            self.assertIsNone(outcome.line)
            self.assertEqual(outcome.error, reason)
            self.assertEqual(
                logs.output,
                [f"ERROR:consumer:decode error topic=t3test.events partition=0 offset={offset} part=value reason={reason}"])
        self.assertEqual(self.proc.stats.key_warnings, 0)  # no key noise for a skipped message

    def test_masking_applies_to_before_after(self) -> None:
        proc = MessageProcessor(SchemaRegistryClient(SR_URL, fetch=self.fake), "json", True)
        row = {"customer_id": 1, "first_name": "Anna", "email": "a@example.com", "city": None}
        value = {"before": None, "after": row, "source": {"ts_ms": 1}, "op": "c", "ts_ms": 2}
        rec = json.loads(proc.process(FakeMessage("shop.public.customers", 0, None, frame(CUSTOMER_VALUE, value, 20))).line)
        self.assertRegex(rec["after"]["first_name"], r"^\*\*\*[0-9a-f]{8}$")
        self.assertRegex(rec["after"]["email"], r"^\*\*\*[0-9a-f]{8}$")
        self.assertEqual((rec["after"]["customer_id"], rec["after"]["city"]), (1, None))
        self.assertNotIn("ts_us", rec)  # not in that writer schema -> omitted, not null
        self.assertIn("transaction", rec)


class PrettyTest(ProcessorTestBase):
    output = "pretty"

    def test_update_shows_only_changed_columns(self) -> None:
        before = order_row(status="PAID", updated_ts="2026-11-26T10:01:40.5Z")
        after = order_row(status="CANCELLED", updated_ts="2026-11-26T10:02:10.7Z")
        self.assertEqual(
            self.line(orders_message(5123, "u", before, after)),
            "shop.public.orders[0]@5123 sid=6 UPDATE   key={order_id: 1238} commit=2026-11-26T10:02:10.700Z | "
            "status: PAID -> CANCELLED, updated_ts: 2026-11-26T10:01:40.5Z -> 2026-11-26T10:02:10.7Z")

    def test_update_without_change(self) -> None:
        self.assertTrue(self.line(orders_message(1, "u", order_row(), order_row())).endswith("| (no column changed)"))

    def test_snapshot_insert_delete(self) -> None:
        snap = self.line(orders_message(1, "r", None, order_row()))
        self.assertRegex(snap, r"^shop\.public\.orders\[0\]@1 sid=6 SNAPSHOT key=\{order_id: 1238\} commit=\S+ \| after=\{")
        self.assertIn("unit_price: 19.90, total_amount: 39.80, status: PAID", snap)
        ins = self.line(orders_message(2, "c", None, order_row()))
        self.assertIn(" INSERT   key=", ins)
        dele = self.line(orders_message(3, "d", order_row(status="CANCELLED"), None))
        self.assertIn(" DELETE   key=", dele)
        self.assertIn("| before={order_id: 1238,", dele)
        self.assertIn("status: CANCELLED", dele)

    def test_invariant_mismatch_shows_both_images(self) -> None:
        line = self.line(orders_message(4, "u", None, order_row()))
        self.assertIn("| before=null after={order_id: 1238", line)

    def test_tombstone_and_record(self) -> None:
        with self.assertLogs("consumer", logging.WARNING):
            tomb = self.line(FakeMessage("t3test.events", 4, b"k1", None, ts=1_795_690_000_100))
        self.assertEqual(tomb, 't3test.events[0]@4 sid=- TOMBSTONE key=raw:"k1" kafka_ts=2026-11-26T10:46:40.100Z | (no value)')
        rec = self.line(FakeMessage("t3test.events", 0, None, frame(EVT_V1, {"id": 1}, 11), ts=1_795_690_000_000))
        self.assertEqual(rec, "t3test.events[0]@0 sid=11 RECORD   key=null kafka_ts=2026-11-26T10:46:40.000Z | value={id: 1}")

    def test_hex_key(self) -> None:
        with self.assertLogs("consumer", logging.WARNING):
            line = self.line(FakeMessage("t3test.events", 5, b"\xff\x01", None))
        self.assertIn(" key=hex:ff01 ", line)


if __name__ == "__main__":
    unittest.main()
