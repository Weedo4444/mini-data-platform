"""S9 order flow on a real Delta streaming source (availableNow, checkpointed), and the changes batch handler
(path map, unknown-id rules, bronze/quarantine/silver writes, exactly-once replays) against a temp LAKE_ROOT."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime
from decimal import Decimal

from delta.tables import DeltaTable

from app import aggregate
from app.decode import make_plan
from app.job import ChangesHandler, Job, NewSchemaVersion, OrderFlowHandler, QueryIdHolder, _start
from app.listener import WindowCounts
from app.registry import SchemaVersion
from app.transform import build_changes_frame, decoded_frame, make_table_plan
from app.typemap import TYPE_MAP
from app.writer import BRONZE, ORDER_FLOW, QUARANTINE, SILVER, LakeWriter

from tests import helpers as h

FLOW_FILE_SCHEMA = aggregate.ORDER_FLOW_SOURCE_SCHEMA


def ev(order_id: int, op: str, hhmmss: str, lsn: int, status: str = "NEW", transition: str | None = None,
       amount: str = "20.00") -> tuple:
    ts = datetime.strptime("2026-11-26 " + hhmmss, "%Y-%m-%d %H:%M:%S")
    return (order_id, status, transition, Decimal(amount), op, "orders", lsn, ts, ts.date())


def holder(query_id: str) -> QueryIdHolder:
    q = QueryIdHolder()
    q.set(query_id)
    return q


class OrderFlowTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.writer = LakeWriter(self.tmp + "/lake")
        self.src = self.writer.path(BRONZE, "orders")
        # As Job.create_tables does before the order-flow queries start (ADR 0005 5.1): an EMPTY bronze/orders.
        self.writer.create_table(h.spark(), BRONZE, "orders", FLOW_FILE_SCHEMA)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def add_rows(self, rows: list[tuple]) -> None:
        h.spark().createDataFrame(rows, FLOW_FILE_SCHEMA).coalesce(1).write.format("delta").mode("append").save(
            self.src)

    def start(self, trigger: dict):
        spark = h.spark()
        source = spark.readStream.format("delta").load(self.src)  # A8: no explicit schema
        flow = aggregate.order_flow(source, "1 minute", "2 minutes")
        ids = QueryIdHolder()
        w = (flow.writeStream.queryName("order_flow_1m").option("checkpointLocation", self.tmp + "/cp")
             .outputMode("append").foreachBatch(OrderFlowHandler("order_flow_1m", self.writer, WindowCounts(), ids))
             .trigger(**trigger))
        return _start(w, ids)

    def run_once(self) -> None:
        q = self.start({"availableNow": True})
        q.awaitTermination(120)
        self.assertIsNone(q.exception())

    def test_closed_windows_dedup_and_snapshot_exclusion(self) -> None:
        self.add_rows([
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
        # Run 2: Debezium re-send of order 3 (same lsn, later commit) + a later event closing the 10:05 window.
        self.add_rows([ev(3, "c", "10:05:00", 8), ev(4, "c", "10:10:00", 9)])
        self.run_once()
        out = h.delta_rows(self.writer.path(ORDER_FLOW), "window_start")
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

    def test_source_table_empty_at_start(self) -> None:
        """Clean start: the Delta source starts on the EMPTY bronze/orders created at start-up; rows arrive later."""
        q = self.start({"processingTime": "1 second"})
        try:
            q.processAllAvailable()
            self.add_rows([ev(1, "c", "10:00:20", 2), ev(3, "c", "10:05:00", 8)])
            q.processAllAvailable()
            self.add_rows([ev(4, "c", "10:10:00", 9)])
            q.processAllAvailable()
            self.assertIsNone(q.exception())
        finally:
            q.stop()
        rows = h.delta_rows(self.writer.path(ORDER_FLOW))
        self.assertEqual(sorted(r["window_start"].strftime("%H:%M") for r in rows), ["10:00", "10:05"])

    def test_replayed_batch_is_one_commit(self) -> None:
        """F7/AC15/AC23: the same (query id, batch id) written twice -> one Delta commit, no duplicate window."""
        ts = datetime(2026, 11, 26, 10, 0)
        batch = h.spark().createDataFrame(
            [(ts, ts.replace(minute=1), 1, Decimal("20.00"), 0, 0, 0, 0, 0, 1, ts)],
            "window_start timestamp, window_end timestamp, new_orders_cnt long, new_orders_amount decimal(20,2), "
            "to_paid_cnt long, to_shipped_cnt long, to_delivered_cnt long, to_cancelled_cnt long, purged_cnt long, "
            "events_cnt long, ingest_ts timestamp")
        handler = OrderFlowHandler("order_flow_1m", self.writer, WindowCounts(), holder("q-1"))
        handler(batch, 0)
        with self.assertLogs("spark_job", "WARNING") as logs:
            handler(batch, 0)
        self.assertIn("duplicate batch skipped query=order_flow_1m batch=0 table=gold/agg_order_flow_1m",
                      logs.output[0])
        path = self.writer.path(ORDER_FLOW)
        self.assertEqual(len(h.delta_rows(path)), 1)
        self.assertEqual([op for _, op in h.delta_history(path)], ["WRITE"])


class FakeRegistry:
    def __init__(self, answer):
        self.answer = answer

    def subjects_of_id(self, schema_id: int):
        return self.answer


class ChangesHandlerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.writer = LakeWriter(self.tmp + "/lake")
        v1 = h.orders_v1()
        values = h.encode(v1, 6, [h.envelope("c", None, h.order_row(1), lsn=1)])
        values += h.encode(v1, 99, [h.envelope("c", None, h.order_row(2), lsn=2)])  # id unknown at start
        values += [b"not-avro", None]
        plan = make_plan("shop.public.orders", [SchemaVersion(1, 6, json.dumps(v1))])
        decoded = decoded_frame(h.kafka_frame("shop.public.orders", values), plan)
        self.tplan = make_table_plan("orders", TYPE_MAP["orders"], plan, decoded)
        self.frame = build_changes_frame(decoded, self.tplan)
        # The production start-up path (ADR 0005 5.1), on a Job holding just this plan.
        job = Job(h.spark(), None, None, self.writer, WindowCounts())  # type: ignore[arg-type]
        job.table_plans.append(self.tplan)
        job._frames["orders"] = self.frame
        job.create_tables()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def read(self, output: str):
        return h.delta_rows(self.writer.path(output, "orders"), "kafka_offset")

    def handler(self, registry_answer, query_id: str = "q-1", console_rows: int = 0) -> ChangesHandler:
        return ChangesHandler(self.tplan, self.writer, FakeRegistry(registry_answer), console_rows, holder(query_id))

    def test_tables_created_at_start(self) -> None:
        spark = h.spark()
        bronze = DeltaTable.forPath(spark, self.writer.path(BRONZE, "orders")).detail().first()
        self.assertEqual(bronze["partitionColumns"], ["ingest_date"])
        self.assertEqual(bronze["properties"].get("delta.appendOnly"), "true")
        silver = DeltaTable.forPath(spark, self.writer.path(SILVER, "orders")).detail().first()
        self.assertEqual((silver["partitionColumns"], silver["properties"]), ([], {}))
        self.assertEqual(self.read(BRONZE), [])
        # No NOT NULL constraints (L3/L4): every field of the created tables is nullable.
        for output in (BRONZE, SILVER):
            schema = spark.read.format("delta").load(self.writer.path(output, "orders")).schema
            self.assertTrue(all(f.nullable for f in schema.fields), output)
        self.assertFalse(DeltaTable.isDeltaTable(spark, self.writer.path(QUARANTINE, "orders")))  # lazily (AC4)

    def test_404_quarantines_and_writes(self) -> None:
        with self.assertLogs("spark_job", "INFO") as logs:
            self.handler(None, console_rows=2)(self.frame, 7)
        changes, quarantine = self.read(BRONZE), self.read(QUARANTINE)
        self.assertEqual([(r["kafka_offset"], r["order_id"], r["ingest_batch_id"]) for r in changes], [(0, 1, 7)])
        self.assertEqual([(r["kafka_offset"], r["quarantine_reason_code"], r["quarantine_reason"]) for r in quarantine],
                         [(1, "unknown_schema_id", "unknown schema id 99"), (2, "magic_byte", "magic byte 110 != 0")])
        self.assertTrue(os.path.isdir(self.writer.path(BRONZE, "orders") + "/ingest_date=" +
                                      changes[0]["ingest_date"].isoformat()))
        q_detail = DeltaTable.forPath(h.spark(), self.writer.path(QUARANTINE, "orders")).detail().first()
        self.assertEqual(q_detail["properties"].get("delta.appendOnly"), "true")
        silver = h.delta_rows(self.writer.path(SILVER, "orders"))
        self.assertEqual([(r["order_id"], r["cdc_op"], r["cdc_lsn"], r["kafka_offset"], r["ingest_batch_id"])
                          for r in silver], [(1, "c", 1, 0, 7)])
        text = "\n".join(logs.output)
        self.assertIn("quarantine query=changes_orders batch=7 count=2 reasons=magic_byte=1,unknown_schema_id=1", text)
        self.assertIn("tombstones query=changes_orders batch=7 count=1", text)
        self.assertRegex(text, r"silver query=changes_orders batch=7 source_rows=1 inserted=1 updated=0 deleted=0 "
                               r"skipped=0 version=1 duration_ms=\d+")
        self.assertRegex(text, r"progress query=changes_orders batch=7 input=4 written=1 quarantined=2 tombstones=1 "
                               r"duration_ms=\d+")

    def test_replayed_batch_writes_nothing_twice(self) -> None:
        """AC15/AC23: a batch re-run after a crash (same checkpoint = same query id) adds no commit anywhere."""
        self.handler(None)(self.frame, 7)
        with self.assertLogs("spark_job", "WARNING") as logs:
            self.handler(None)(self.frame, 7)  # a new handler object, as after a restart
        text = "\n".join(logs.output)
        for table in ("bronze/quarantine/orders", "bronze/orders", "silver/orders"):
            self.assertIn(f"duplicate batch skipped query=changes_orders batch=7 table={table}", text)
        self.assertEqual(len(self.read(BRONZE)), 1)
        self.assertEqual(len(self.read(QUARANTINE)), 2)
        self.assertEqual([op for _, op in h.delta_history(self.writer.path(BRONZE, "orders"))],
                         ["CREATE TABLE", "WRITE"])
        self.assertEqual([op for _, op in h.delta_history(self.writer.path(SILVER, "orders"))],
                         ["CREATE TABLE", "MERGE"])

    def test_new_query_id_is_never_skipped(self) -> None:
        """A1: a deleted checkpoint gives a new query id, so batch 7 of the new query is written, not skipped."""
        self.handler(None, "q-1")(self.frame, 7)
        self.handler(None, "q-2")(self.frame, 7)
        self.assertEqual(len(self.read(BRONZE)), 2)  # bronze is a log: the replay is visible there, by design
        self.assertEqual(len(h.delta_rows(self.writer.path(SILVER, "orders"))), 1)  # silver: L5 guard, still 1 row

    def test_other_subject_text(self) -> None:
        with self.assertLogs("spark_job", "INFO"):
            self.handler(["other-value"])(self.frame, 1)
        reasons = [r["quarantine_reason"] for r in self.read(QUARANTINE)]
        self.assertEqual(reasons[0], "schema id 99 not registered under shop.public.orders-value")

    def test_new_version_fails_before_any_write(self) -> None:
        handler = self.handler(["shop.public.orders-value"])
        with self.assertRaises(NewSchemaVersion), self.assertLogs("spark_job", "ERROR") as logs:
            handler(self.frame, 3)
        self.assertIn("new schema id 99 for shop.public.orders-value, restarting to rebuild the decoder", logs.output[0])
        self.assertEqual(self.read(BRONZE), [])
        self.assertFalse(DeltaTable.isDeltaTable(h.spark(), self.writer.path(QUARANTINE, "orders")))


if __name__ == "__main__":
    unittest.main()
