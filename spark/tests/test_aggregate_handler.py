"""S9 order flow on a real streaming file source (availableNow, checkpointed), and the changes batch handler
(writer path map, unknown-id rules, batch id) against a temp LAKE_ROOT."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime
from decimal import Decimal

from app import aggregate
from app.decode import make_plan
from app.job import ChangesHandler, NewSchemaVersion, OrderFlowHandler
from app.listener import WindowCounts
from app.registry import SchemaVersion
from app.transform import build_changes_frame, decoded_frame, make_table_plan
from app.typemap import TYPE_MAP
from app.writer import CHANGES, ORDER_FLOW, QUARANTINE, LakeWriter

from tests import helpers as h

FLOW_FILE_SCHEMA = aggregate.ORDER_FLOW_SOURCE_SCHEMA


def ev(order_id: int, op: str, hhmmss: str, lsn: int, status: str = "NEW", transition: str | None = None,
       amount: str = "20.00") -> tuple:
    ts = datetime.strptime("2026-11-26 " + hhmmss, "%Y-%m-%d %H:%M:%S")
    return (order_id, status, transition, Decimal(amount), op, "orders", lsn, ts, ts.date())


class OrderFlowTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.writer = LakeWriter(self.tmp + "/lake", "parquet")
        self.src = self.writer.path(CHANGES, "orders")
        os.makedirs(self.src)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def add_file(self, rows: list[tuple]) -> None:
        h.spark().createDataFrame(rows, FLOW_FILE_SCHEMA).coalesce(1).write.mode("append").partitionBy(
            "ingest_date").parquet(self.src)

    def run_once(self) -> None:
        spark = h.spark()
        source = spark.readStream.schema(aggregate.ORDER_FLOW_SOURCE_SCHEMA).parquet(self.src)
        flow = aggregate.order_flow(source, "1 minute", "2 minutes")
        q = (flow.writeStream.queryName("order_flow_1m").option("checkpointLocation", self.tmp + "/cp")
             .outputMode("append").foreachBatch(OrderFlowHandler("order_flow_1m", self.writer, WindowCounts()))
             .trigger(availableNow=True).start())
        q.awaitTermination(120)
        self.assertIsNone(q.exception())

    def test_closed_windows_dedup_and_snapshot_exclusion(self) -> None:
        self.add_file([
            ev(1, "r", "10:00:10", 1),                                   # snapshot: excluded
            ev(1, "c", "10:00:20", 2),
            ev(1, "c", "10:00:20", 2),                                   # same logical event id: dropped
            ev(1, "u", "10:00:40", 3, "PAID", "NEW->PAID"),
            ev(2, "c", "10:01:05", 4, amount="5.50"),
            ev(2, "u", "10:01:30", 5, "CANCELLED", "NEW->CANCELLED"),
            ev(2, "d", "10:01:50", 6, "CANCELLED"),                       # purge: never a cancellation
            ev(1, "u", "10:01:55", 7, "PAID"),                            # u without status change
            ev(3, "c", "10:05:00", 8),                                    # moves the watermark to 10:03
        ])
        self.run_once()
        # Run 2: Debezium re-send of order 3 (same lsn, later file) + a later event closing the 10:05 window.
        self.add_file([ev(3, "c", "10:05:00", 8), ev(4, "c", "10:10:00", 9)])
        self.run_once()
        out = h.spark().read.parquet(self.writer.path(ORDER_FLOW)).orderBy("window_start").collect()
        got = [(r["window_start"].strftime("%H:%M"), r["new_orders_cnt"], r["new_orders_amount"], r["to_paid_cnt"],
                r["to_shipped_cnt"], r["to_delivered_cnt"], r["to_cancelled_cnt"], r["purged_cnt"], r["events_cnt"])
               for r in out]
        self.assertEqual(got, [
            ("10:00", 1, Decimal("20.00"), 1, 0, 0, 0, 0, 2),
            ("10:01", 1, Decimal("5.50"), 0, 0, 0, 1, 1, 4),
            ("10:05", 1, Decimal("20.00"), 0, 0, 0, 0, 0, 1),  # the re-send in a later batch is not counted
        ])
        self.assertEqual(list(out[0].asDict()), list(aggregate.ORDER_FLOW_COLUMNS))
        self.assertTrue(all(r["ingest_batch_id"] is not None and r["ingest_ts"] is not None for r in out))

    def test_source_dir_empty_at_start(self) -> None:
        """Clean start: the file source starts on an EMPTY changes/orders dir and the first file arrives later under
        an ingest_date= partition. Without ingest_date in the source schema this failed live with
        "assertion failed: Invalid batch" (schema of batch 1 != schema at start)."""
        spark = h.spark()
        source = spark.readStream.schema(aggregate.ORDER_FLOW_SOURCE_SCHEMA).parquet(self.src)
        flow = aggregate.order_flow(source, "1 minute", "2 minutes")
        q = (flow.writeStream.queryName("order_flow_1m").option("checkpointLocation", self.tmp + "/cp")
             .outputMode("append").foreachBatch(OrderFlowHandler("order_flow_1m", self.writer, WindowCounts()))
             .trigger(processingTime="1 second").start())
        try:
            q.processAllAvailable()
            self.add_file([ev(1, "c", "10:00:20", 2), ev(3, "c", "10:05:00", 8)])
            q.processAllAvailable()
            self.add_file([ev(4, "c", "10:10:00", 9)])
            q.processAllAvailable()
            self.assertIsNone(q.exception())
        finally:
            q.stop()
        rows = h.spark().read.parquet(self.writer.path(ORDER_FLOW)).collect()
        self.assertEqual(sorted(r["window_start"].strftime("%H:%M") for r in rows), ["10:00", "10:05"])


class FakeRegistry:
    def __init__(self, answer):
        self.answer = answer

    def subjects_of_id(self, schema_id: int):
        return self.answer


class ChangesHandlerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.writer = LakeWriter(self.tmp + "/lake", "parquet")
        v1 = h.orders_v1()
        values = h.encode(v1, 6, [h.envelope("c", None, h.order_row(1), lsn=1)])
        values += h.encode(v1, 99, [h.envelope("c", None, h.order_row(2), lsn=2)])  # id unknown at start
        values += [b"not-avro", None]
        plan = make_plan("shop.public.orders", [SchemaVersion(1, 6, json.dumps(v1))])
        decoded = decoded_frame(h.kafka_frame("shop.public.orders", values), plan)
        self.tplan = make_table_plan("orders", TYPE_MAP["orders"], plan, decoded)
        self.frame = build_changes_frame(decoded, self.tplan)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def read(self, output: str):
        return h.spark().read.parquet(self.writer.path(output, "orders")).orderBy("kafka_offset").collect()

    def test_404_quarantines_and_writes(self) -> None:
        handler = ChangesHandler(self.tplan, self.writer, FakeRegistry(None), console_rows=2)
        with self.assertLogs("spark_job", "INFO") as logs:
            handler(self.frame, 7)
        changes, quarantine = self.read(CHANGES), self.read(QUARANTINE)
        self.assertEqual([(r["kafka_offset"], r["order_id"], r["ingest_batch_id"]) for r in changes], [(0, 1, 7)])
        self.assertEqual([(r["kafka_offset"], r["quarantine_reason_code"], r["quarantine_reason"]) for r in quarantine],
                         [(1, "unknown_schema_id", "unknown schema id 99"), (2, "magic_byte", "magic byte 110 != 0")])
        self.assertTrue(os.path.isdir(self.writer.path(CHANGES, "orders") + "/ingest_date=" +
                                      changes[0]["ingest_date"].isoformat()))
        text = "\n".join(logs.output)
        self.assertIn("quarantine query=changes_orders batch=7 count=2 reasons=magic_byte=1,unknown_schema_id=1", text)
        self.assertIn("tombstones query=changes_orders batch=7 count=1", text)
        self.assertRegex(text, r"progress query=changes_orders batch=7 input=4 written=1 quarantined=2 tombstones=1 "
                               r"duration_ms=\d+")

    def test_other_subject_text(self) -> None:
        handler = ChangesHandler(self.tplan, self.writer, FakeRegistry(["other-value"]), console_rows=0)
        with self.assertLogs("spark_job", "INFO"):
            handler(self.frame, 1)
        reasons = [r["quarantine_reason"] for r in self.read(QUARANTINE)]
        self.assertEqual(reasons[0], "schema id 99 not registered under shop.public.orders-value")

    def test_new_version_fails_before_any_write(self) -> None:
        handler = ChangesHandler(self.tplan, self.writer, FakeRegistry(["shop.public.orders-value"]), console_rows=0)
        with self.assertRaises(NewSchemaVersion), self.assertLogs("spark_job", "ERROR") as logs:
            handler(self.frame, 3)
        self.assertIn("new schema id 99 for shop.public.orders-value, restarting to rebuild the decoder", logs.output[0])
        self.assertFalse(os.path.exists(self.writer.path(CHANGES, "orders")))
        self.assertFalse(os.path.exists(self.writer.path(QUARANTINE, "orders")))


if __name__ == "__main__":
    unittest.main()
