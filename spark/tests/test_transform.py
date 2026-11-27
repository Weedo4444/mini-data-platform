"""Header parse, per-id decoding into one target schema, S7 validation, S5 casts, S8 enrichment (AC14)."""

from __future__ import annotations

import json
import unittest
from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import functions as F

from app.decode import StartupError, make_plan
from app.registry import SchemaVersion
from app.transform import (
    KIND_CHANGE,
    KIND_QUARANTINE,
    KIND_TOMBSTONE,
    build_changes_frame,
    changes_output,
    decoded_frame,
    make_table_plan,
    quarantine_output,
)
from app.typemap import TYPE_MAP

from tests import helpers as h

ORDERS = "shop.public.orders"


def build(topic: str, versions: list[tuple[int, int, dict]], values: list[bytes | None], keys=None):
    plan = make_plan(topic, [SchemaVersion(v, i, json.dumps(s)) for v, i, s in versions])
    decoded = decoded_frame(h.kafka_frame(topic, values, keys), plan)
    table = topic.rsplit(".", 1)[-1]
    tplan = make_table_plan(table, TYPE_MAP[table], plan, decoded)
    return tplan, build_changes_frame(decoded, tplan)


def by_offset(frame):
    return {r["kafka_offset"]: r for r in frame.collect()}


class HeaderAndDecodeTest(unittest.TestCase):
    def test_header_parse_and_two_writer_ids_into_one_target(self) -> None:
        v1, v2 = h.orders_v1(), h.orders_v2()
        # id 70000 > 65535 proves the 4-byte big-endian parse (not just the last byte).
        values = h.encode(v1, 6, [h.envelope("c", None, h.order_row(1), lsn=11)])
        values += h.encode(v2, 70000, [h.envelope("c", None, h.order_row(2, note="x"), lsn=12)])
        values += [b"\x00\x00", b"not-avro", None, h.header(6) + b"\xff\xff\xff"]
        tplan, frame = build(ORDERS, [(1, 6, v1), (2, 70000, v2)], values, keys=[h.header(3) + b"\x02", b"k", None,
                                                                                    b"k", None, b"\x01abcd"])
        rows = by_offset(frame)
        self.assertEqual(tplan.unmapped, (("note", "string"),))
        self.assertEqual([rows[i]["_kind"] for i in range(6)],
                         [KIND_CHANGE, KIND_CHANGE, KIND_QUARANTINE, KIND_QUARANTINE, KIND_TOMBSTONE, KIND_QUARANTINE])
        self.assertEqual((rows[0]["kafka_value_schema_id"], rows[1]["kafka_value_schema_id"]), (6, 70000))
        self.assertEqual((rows[0]["note"], rows[1]["note"]), (None, "x"))  # v1 row projected: note = null
        self.assertEqual(rows[0]["kafka_key_schema_id"], 3)
        self.assertIsNone(rows[1]["kafka_key_schema_id"])  # bad key: null id, not a quarantine reason
        self.assertEqual((rows[2]["quarantine_reason_code"], rows[2]["quarantine_reason"]),
                         ("too_short", "message too short (2 bytes)"))
        self.assertEqual((rows[3]["quarantine_reason_code"], rows[3]["quarantine_reason"]),
                         ("magic_byte", "magic byte 110 != 0"))
        self.assertIsNone(rows[3]["kafka_value_schema_id"])
        self.assertEqual((rows[5]["quarantine_reason_code"], rows[5]["quarantine_reason"]),
                         ("avro_decode_error", "avro decode error (malformed)"))
        self.assertEqual(rows[5]["kafka_value_schema_id"], 6)

    def test_unknown_id_is_provisional_quarantine(self) -> None:
        v1 = h.orders_v1()
        values = h.encode(v1, 99, [h.envelope("c", None, h.order_row(1))])
        _, frame = build(ORDERS, [(1, 6, v1)], values)
        row = frame.collect()[0]
        self.assertEqual((row["quarantine_reason_code"], row["quarantine_reason"]),
                         ("unknown_schema_id", "unknown schema id 99"))

    def test_non_envelope_writer_id(self) -> None:
        v1 = h.orders_v1()
        plain = {"type": "record", "name": "Evt", "fields": [{"name": "id", "type": "int"}]}
        values = h.encode(plain, 5, [{"id": 1}])
        tplan, frame = build(ORDERS, [(1, 5, plain), (2, 6, v1)], values)
        self.assertEqual(tplan.decode.non_envelope_ids, frozenset({5}))
        row = frame.collect()[0]
        self.assertEqual((row["quarantine_reason_code"], row["quarantine_reason"]),
                         ("not_envelope", "value is not a Debezium envelope"))

    def test_latest_not_envelope_fails_start(self) -> None:
        plain = {"type": "record", "name": "Evt", "fields": [{"name": "id", "type": "int"}]}
        with self.assertRaises(StartupError):
            make_plan(ORDERS, [SchemaVersion(1, 6, json.dumps(h.orders_v1())), SchemaVersion(2, 7, json.dumps(plain))])

    def test_dropped_mapped_column_fails_start(self) -> None:
        schema = h.orders_v1()
        fields = schema["fields"][0]["type"][1]["fields"]
        schema["fields"][0]["type"][1]["fields"] = [f for f in fields if f["name"] != "payment_method"]
        with self.assertRaises(StartupError) as ctx:
            build(ORDERS, [(1, 6, schema)], [])
        self.assertIn("orders.payment_method", str(ctx.exception))


class ValidationTest(unittest.TestCase):
    def reasons(self, envelopes: list[dict], topic: str = ORDERS, schema=None):
        schema = schema or h.orders_v1()
        _, frame = build(topic, [(1, 6, schema)], h.encode(schema, 6, envelopes))
        return [(r["quarantine_reason_code"], r["quarantine_reason"]) for r in frame.orderBy("kafka_offset").collect()]

    def test_s7_reasons_in_order(self) -> None:
        o = h.order_row
        got = self.reasons(
            [
                h.envelope("x", None, o(1)),  # unknown op
                h.envelope("u", None, o(2)),  # op invariant: u without before
                h.envelope("d", o(3), o(3)),  # op invariant: d with after
                h.envelope("c", None, o(4), table="customers"),
                h.envelope("c", None, o(5), lsn=None),
                h.envelope("c", None, o(6, total_amount="19.905")),  # extra fraction digit: never rounded
                h.envelope("c", None, o(7, unit_price="123456789.00")),  # overflow of decimal(10,2)
                h.envelope("c", None, o(8, order_ts="2026-11-26 10:00:00")),  # space instead of T
                h.envelope("c", None, o(9, order_ts="2026-13-45T10:00:00Z")),  # matches regex, cast null
                h.envelope("u", o(10, updated_ts="garbage"), o(10, "PAID")),  # before image is checked too
                h.envelope("c", None, o(11, unit_price="abc", order_ts="x")),  # first failing column decides
                # java.util.regex `$` matches before a final newline and Spark's cast trims it: `\z` must reject both.
                h.envelope("c", None, o(12, unit_price="19.90\n", total_amount="39.80")),
                h.envelope("c", None, o(13, order_ts="2026-11-26T10:00:00Z\n")),
            ]
        )
        self.assertEqual(
            got,
            [
                ("unknown_op", "unknown op x"),
                ("op_invariant", "op invariant: op=u before=null after=set"),
                ("op_invariant", "op invariant: op=d before=set after=set"),
                ("table_mismatch", "source.table customers != topic table orders"),
                ("missing_metadata", "missing source.lsn"),
                ("cast_failed", "cast failed: after.total_amount"),
                ("cast_failed", "cast failed: after.unit_price"),
                ("cast_failed", "cast failed: after.order_ts"),
                ("cast_failed", "cast failed: after.order_ts"),
                ("cast_failed", "cast failed: before.updated_ts"),
                ("cast_failed", "cast failed: after.unit_price"),
                ("cast_failed", "cast failed: after.unit_price"),
                ("cast_failed", "cast failed: after.order_ts"),
            ],
        )

    def test_quarantine_output_shape(self) -> None:
        schema = h.orders_v1()
        _, frame = build(ORDERS, [(1, 6, schema)], h.encode(schema, 6, [h.envelope("x", None, h.order_row(1))]))
        q = quarantine_output(frame, 4)
        self.assertEqual(
            q.columns,
            ["kafka_topic", "kafka_partition", "kafka_offset", "kafka_ts", "kafka_key_schema_id",
             "kafka_value_schema_id", "kafka_key", "kafka_value", "quarantine_reason_code", "quarantine_reason",
             "cdc_op", "cdc_lsn", "ingest_ts", "ingest_batch_id", "ingest_date"],
        )
        row = q.collect()[0]
        self.assertEqual((row["cdc_op"], row["cdc_lsn"], row["ingest_batch_id"]), ("x", 1, 4))
        self.assertEqual(bytes(row["kafka_value"])[:1], b"\x00")


class CastAndEnrichmentTest(unittest.TestCase):
    def test_timestamps_variable_fraction_and_decimals(self) -> None:
        schema = h.orders_v1()
        forms = ["2026-11-26T10:00:40Z", "2026-11-26T10:00:40.5Z", "2026-11-26T10:00:40.123456Z",
                 "2026-11-26T10:00:40.000001Z"]
        envs = [h.envelope("c", None, h.order_row(i, order_ts=f, updated_ts=f, unit_price="19.9", total_amount="39.80"),
                           lsn=i) for i, f in enumerate(forms)]
        tplan, frame = build(ORDERS, [(1, 6, schema)], h.encode(schema, 6, envs))
        out = changes_output(frame, tplan, 1)
        micros = [r[0] for r in out.orderBy("kafka_offset").select(F.unix_micros("order_ts")).collect()]
        base = 1795687240 * 1000000  # 2026-11-26T10:00:40Z
        self.assertEqual(micros, [base, base + 500000, base + 123456, base + 1])
        types = dict(out.dtypes)
        self.assertEqual((types["unit_price"], types["total_amount"], types["order_ts"], types["order_date"]),
                         ("decimal(10,2)", "decimal(10,2)", "timestamp", "date"))
        row = out.collect()[0]
        self.assertEqual(row["unit_price"], Decimal("19.90"))
        self.assertTrue(row["is_amount_ok"])
        self.assertEqual(row["order_date"], date(2026, 11, 26))

    def test_orders_enrichment_and_row_image(self) -> None:
        schema = h.orders_v1()
        o = h.order_row
        envs = [
            h.envelope("r", None, o(1, "NEW"), lsn=1, snapshot="true"),
            h.envelope("u", o(1, "NEW", "2026-11-26T10:00:00Z"), o(1, "PAID", "2026-11-26T10:00:30.25Z"), lsn=2),
            h.envelope("u", o(1, "PAID"), o(1, "PAID", total_amount="21.00"), lsn=3),  # no status change
            h.envelope("d", o(1, "CANCELLED"), None, lsn=4),  # purge: image = before
        ]
        tplan, frame = build(ORDERS, [(1, 6, schema)], h.encode(schema, 6, envs))
        rows = by_offset(changes_output(frame, tplan, 9))
        self.assertEqual(rows[0]["prev_status"], None)
        self.assertTrue(rows[0]["cdc_is_snapshot"])
        self.assertFalse(rows[1]["cdc_is_snapshot"])
        self.assertEqual((rows[1]["prev_status"], rows[1]["status_transition"], rows[1]["status_dwell_sec"]),
                         ("NEW", "NEW->PAID", Decimal("30.250000")))
        self.assertEqual((rows[2]["status_transition"], rows[2]["status_dwell_sec"]), (None, None))
        self.assertFalse(rows[2]["is_amount_ok"])  # 2 x 10.00 != 21.00
        self.assertEqual((rows[3]["status"], rows[3]["prev_status"], rows[3]["status_transition"]),
                         ("CANCELLED", "CANCELLED", None))
        self.assertTrue(rows[3]["cdc_is_delete"] and rows[3]["is_final_status"])
        self.assertEqual(rows[3]["after"], None)
        self.assertEqual(rows[1]["before"]["updated_ts"], "2026-11-26T10:00:00Z")  # raw strings kept
        self.assertEqual(rows[1]["cdc_source_ts"], datetime(2026, 11, 26, 10, 0))
        self.assertEqual((rows[1]["cdc_lsn"], rows[1]["cdc_tx_id"], rows[1]["cdc_table"]), (2, 1002, "orders"))
        self.assertEqual(rows[1]["cdc_source"]["txId"], 1002)
        self.assertEqual(rows[1]["ingest_batch_id"], 9)

    def test_changes_column_order(self) -> None:
        schema = h.orders_v1()
        tplan, frame = build(ORDERS, [(1, 6, schema)], h.encode(schema, 6, [h.envelope("c", None, h.order_row())]))
        cols = changes_output(frame, tplan, 0).columns
        self.assertEqual(cols[:11], [c.name for c in TYPE_MAP["orders"].columns])
        self.assertEqual(cols[11:17], ["prev_status", "status_transition", "status_dwell_sec", "order_date",
                                       "is_final_status", "is_amount_ok"])
        self.assertEqual(cols[17], "cdc_op")
        self.assertEqual(cols[-1], "ingest_date")
        self.assertEqual(len(cols), 11 + 6 + 23)

    def test_products_price_change_and_customers_null_city(self) -> None:
        ps = h.products_schema()

        def p(price: str, stock: int) -> dict:
            return {"product_id": 7, "sku": "S-7", "product_name": "Mug", "category": "home", "unit_price": price,
                    "weight_kg": "0.095", "stock_qty": stock, "is_available": True,
                    "created_ts": "2026-01-01T00:00:00.000000Z"}

        envs = [h.envelope("u", p("10.00", 5), p("12.50", 5), table="products", lsn=1),
                h.envelope("u", p("10.00", 5), p("10.00", 4), table="products", lsn=2)]
        tplan, frame = build("shop.public.products", [(1, 3, ps)], h.encode(ps, 3, envs))
        rows = by_offset(changes_output(frame, tplan, 0))
        self.assertEqual(rows[0]["unit_price_change"], Decimal("2.50"))
        self.assertIsNone(rows[1]["unit_price_change"])
        self.assertEqual(rows[0]["weight_kg"], Decimal("0.095"))
        self.assertEqual(dict(changes_output(frame, tplan, 0).dtypes)["unit_price_change"], "decimal(11,2)")

        cs = h.customers_schema()

        def c(city):
            return {"customer_id": 1, "first_name": "A", "last_name": "B", "email": "a@example.com", "city": city,
                    "country": "PL", "is_active": True, "signup_ts": "2026-01-01T00:00:00Z"}

        envs = [h.envelope("c", None, c(None), table="customers"), h.envelope("c", None, c("Krakow"), table="customers")]
        tplan, frame = build("shop.public.customers", [(1, 2, cs)], h.encode(cs, 2, envs))
        rows = by_offset(changes_output(frame, tplan, 0))
        self.assertEqual((rows[0]["city"], rows[1]["city"]), (None, "Krakow"))  # null stays null, never ""

    def test_null_in_not_null(self) -> None:
        cs = h.customers_schema()
        fields = cs["fields"][0]["type"][1]["fields"]
        for f in fields:
            if f["name"] == "country":  # a map/target mismatch: NOT NULL in S4, nullable in the writer
                f["type"] = ["null", "string"]
                f["default"] = None
        row = {"customer_id": 1, "first_name": "A", "last_name": "B", "email": "a@example.com", "city": None,
               "country": None, "is_active": True, "signup_ts": "2026-01-01T00:00:00Z"}
        values = h.encode(cs, 2, [h.envelope("c", None, row, table="customers")])
        _, frame = build("shop.public.customers", [(1, 2, cs)], values)
        r = frame.collect()[0]
        self.assertEqual((r["quarantine_reason_code"], r["quarantine_reason"]),
                         ("null_in_not_null", "null in not-null column after.country"))


if __name__ == "__main__":
    unittest.main()
