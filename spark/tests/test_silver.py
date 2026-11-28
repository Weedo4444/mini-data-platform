"""Silver MERGE rule (spec L5, AC23), Delta table creation guard and idempotent appends (ADR 0005 5.1-5.3)."""

from __future__ import annotations

import itertools
import shutil
import tempfile
import unittest
from datetime import date, datetime
from decimal import Decimal

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from app.silver import (
    AUTO_MERGE,
    TXN_APP_ID,
    TXN_VERSION,
    MergeResult,
    merge_batch,
    reduce_latest,
    silver_columns,
    silver_projection,
)
from app.typemap import TYPE_MAP
from app.writer import BRONZE, SILVER, LakeWriter

from tests import helpers as h

ORDERS_SILVER_DDL = (
    "order_id int, customer_id int, product_id int, quantity int, unit_price decimal(10,2), "
    "total_amount decimal(10,2), status string, payment_method string, is_gift boolean, order_ts timestamp, "
    "updated_ts timestamp, order_date date, is_final_status boolean, cdc_op string, cdc_is_snapshot boolean, "
    "cdc_lsn long, cdc_source_ts timestamp, kafka_offset long, ingest_ts timestamp, ingest_batch_id long"
)
TS = datetime(2026, 11, 26, 10, 0, 0, 123456)  # microseconds must survive the MERGE (A6)


def o(order_id: int, op: str, lsn: int, off: int, status: str = "NEW", snap: bool = False,
      amount: str = "20.00") -> tuple:
    return (order_id, 12, 7, 2, Decimal("10.00"), Decimal(amount), status, "card", False, TS, TS, TS.date(),
            status in ("DELIVERED", "CANCELLED"), op, snap, lsn, TS, off, TS, 0)


class SilverMergeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.writer = LakeWriter(self.tmp + "/lake")
        self.path = self.writer.path(SILVER, "orders")
        self.schema = h.spark().createDataFrame([], ORDERS_SILVER_DDL).schema
        self.writer.create_table(h.spark(), SILVER, "orders", self.schema)
        self.batches = itertools.count(1)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def merge(self, rows: list[tuple], batch_id: int | None = None, app_id: str = "q-1:silver:orders") -> MergeResult:
        df = h.spark().createDataFrame(rows, self.schema)
        return merge_batch(h.spark(), self.path, df, "order_id", app_id,
                           next(self.batches) if batch_id is None else batch_id)

    def state(self) -> dict[int, tuple]:
        return {r["order_id"]: (r["status"], r["cdc_lsn"], r["kafka_offset"], r["cdc_op"], r["cdc_is_snapshot"])
                for r in h.delta_rows(self.path)}

    def test_contract_columns(self) -> None:
        self.assertEqual(silver_columns(TYPE_MAP["orders"]), [f.name for f in self.schema.fields])

    def test_insert_update_and_older_or_equal_lsn(self) -> None:
        r = self.merge([o(1, "c", 10, 0)])
        self.assertEqual((r.source_rows, r.inserted, r.updated, r.deleted, r.skipped), (1, 1, 0, 0, 0))
        r = self.merge([o(1, "u", 20, 1, "PAID")])
        self.assertEqual((r.inserted, r.updated), (0, 1))
        self.assertEqual(self.state(), {1: ("PAID", 20, 1, "u", False)})
        r = self.merge([o(1, "u", 15, 2, "SHIPPED")])  # older LSN: ignored
        self.assertEqual((r.updated, r.skipped), (0, 1))
        self.merge([o(1, "u", 20, 3, "SHIPPED")])  # equal LSN = Debezium re-send with a new offset: ignored
        self.assertEqual(self.state(), {1: ("PAID", 20, 1, "u", False)})

    def test_delete_newer_and_unknown_key(self) -> None:
        self.merge([o(1, "c", 10, 0), o(2, "c", 11, 1)])
        r = self.merge([o(1, "d", 30, 2, "CANCELLED"), o(9, "d", 31, 3, "CANCELLED")])  # 9: never seen -> ignored
        self.assertEqual((r.deleted, r.inserted, r.skipped), (1, 0, 1))
        self.assertEqual(set(self.state()), {2})
        self.merge([o(2, "d", 5, 4)])  # a d with an older LSN never deletes
        self.assertEqual(set(self.state()), {2})

    def test_in_batch_reduction(self) -> None:
        self.merge([o(1, "c", 10, 0), o(1, "u", 11, 1, "PAID"), o(1, "d", 12, 2, "PAID")])  # c+u+d -> nothing
        self.assertEqual(self.state(), {})
        r = self.merge([o(2, "c", 20, 3), o(2, "u", 21, 4, "PAID")])  # c+u -> the u state
        self.assertEqual(r.source_rows, 1)
        self.assertEqual(self.state(), {2: ("PAID", 21, 4, "u", False)})

    def test_reduce_latest_by_offset_not_lsn(self) -> None:
        df = h.spark().createDataFrame([o(1, "r", 100, 1, snap=True), o(1, "u", 90, 5, "PAID")], self.schema)
        self.assertEqual([(x["cdc_op"], x["kafka_offset"]) for x in reduce_latest(df, "order_id").collect()],
                         [("u", 5)])

    def test_g2_snapshot_race_across_batches(self) -> None:
        self.merge([o(1, "r", 100, 1, snap=True)])
        self.assertEqual(self.state(), {1: ("NEW", 100, 1, "r", True)})  # cdc_is_snapshot written to silver
        self.merge([o(1, "u", 90, 5, "PAID")])  # lower LSN, streamed after the snapshot row: applied (G2)
        self.assertEqual(self.state(), {1: ("PAID", 90, 5, "u", False)})
        self.merge([o(1, "u", 90, 9, "PAID")])  # re-sent u: G1 false, target no longer a snapshot row -> ignored
        self.assertEqual(self.state(), {1: ("PAID", 90, 5, "u", False)})

    def test_g2_snapshot_race_in_one_batch(self) -> None:
        self.merge([o(1, "r", 100, 1, snap=True), o(1, "u", 90, 5, "PAID")])
        self.assertEqual(self.state(), {1: ("PAID", 90, 5, "u", False)})

    def test_g2_needs_a_higher_offset_and_a_streamed_source(self) -> None:
        self.merge([o(1, "r", 100, 5, snap=True)])
        self.merge([o(1, "u", 90, 3, "PAID")])  # lower offset: not after the snapshot row -> ignored
        self.merge([o(1, "r", 90, 7, "PAID", snap=True)])  # snapshot over snapshot with a lower LSN -> ignored
        self.assertEqual(self.state(), {1: ("NEW", 100, 5, "r", True)})

    def test_resnapshot_and_duplicate_snapshot(self) -> None:
        self.merge([o(1, "c", 300, 0), o(1, "u", 400, 1, "PAID")])
        self.merge([o(1, "r", 500, 50, "SHIPPED", snap=True)])  # re-snapshot after u(400): applied (G1)
        self.assertEqual(self.state(), {1: ("SHIPPED", 500, 50, "r", True)})
        r = self.merge([o(1, "r", 500, 50, "SHIPPED", snap=True)])  # duplicate r: ignored
        self.assertEqual((r.updated, r.skipped), (0, 1))

    def test_same_batch_twice_is_one_commit(self) -> None:
        rows = [o(1, "c", 10, 0), o(2, "c", 11, 1)]
        first = self.merge(rows, batch_id=4)
        before = h.delta_rows(self.path, "order_id")
        again = self.merge(rows, batch_id=4)  # replay with the same txn (app id, version): Delta skips it (A2)
        self.assertTrue(first.committed)
        self.assertFalse(again.committed)
        self.assertEqual([op for _, op in h.delta_history(self.path)], ["CREATE TABLE", "MERGE"])
        self.merge(rows, batch_id=5)  # even without the txn skip, the L5 guard keeps the table identical
        self.assertEqual(h.delta_rows(self.path, "order_id"), before)

    def test_txn_confs_are_unset_even_on_failure(self) -> None:
        spark = h.spark()
        self.merge([o(1, "c", 10, 0)])
        self.assertIsNone(spark.conf.get(TXN_APP_ID, None))
        self.assertIsNone(spark.conf.get(TXN_VERSION, None))
        df = spark.createDataFrame([o(1, "c", 10, 0)], self.schema)
        with self.assertRaises(Exception):
            merge_batch(spark, self.tmp + "/missing", df, "order_id", "q-1:silver:x", 1)
        self.assertIsNone(spark.conf.get(TXN_APP_ID, None))
        self.assertIsNone(spark.conf.get(TXN_VERSION, None))
        # A later plain append on the same session is not swallowed by a leftover txnVersion.
        spark.conf.unset(AUTO_MERGE)
        spark.createDataFrame([(1,)], "a int").write.format("delta").mode("append").save(self.tmp + "/plain")
        spark.createDataFrame([(1,)], "a int").write.format("delta").mode("append").save(self.tmp + "/plain")
        self.assertEqual(len(h.delta_rows(self.tmp + "/plain")), 2)

    def test_e8_column_reaches_silver_via_auto_merge(self) -> None:
        """L13/A4: a new nullable column in the MERGE source is added at the end of silver (UPDATE * / INSERT *)."""
        self.merge([o(1, "c", 10, 0)])
        df = h.spark().createDataFrame([o(1, "u", 11, 1, "PAID")], self.schema).withColumn("note", F.lit("x"))
        merge_batch(h.spark(), self.path, df, "order_id", "q-1:silver:orders", 99)
        row = h.delta_rows(self.path)[0]
        self.assertEqual(list(row.asDict())[-1], "note")
        self.assertEqual((row["status"], row["note"]), ("PAID", "x"))

    def test_decimals_and_micros_unchanged(self) -> None:
        self.merge([o(1, "c", 10, 0, amount="12345678.91")])
        row = h.delta_rows(self.path)[0]
        self.assertEqual((row["total_amount"], row["updated_ts"], row["order_date"]),
                         (Decimal("12345678.91"), TS, date(2026, 11, 26)))


class SilverCustomersTest(unittest.TestCase):
    """Cleaning (upper/trim country) and null city through the projection + MERGE (L4, AC9)."""

    def test_projection_cleans_country_and_keeps_null_city(self) -> None:
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        spec = TYPE_MAP["customers"]
        bronze = h.spark().createDataFrame(
            [(1, "Anna", "Kowalska", "a@example.com", None, " pl ", True, TS, "c", False, 10, TS, 0, TS, 0),
             (2, "Jan", "Nowak", "j@example.com", "Gdansk", "de", True, TS, "c", False, 11, TS, 1, TS, 0)],
            "customer_id int, first_name string, last_name string, email string, city string, country string, "
            "is_active boolean, signup_ts timestamp, cdc_op string, cdc_is_snapshot boolean, cdc_lsn long, "
            "cdc_source_ts timestamp, kafka_offset long, ingest_ts timestamp, ingest_batch_id long")
        silver = silver_projection(bronze, spec)
        writer = LakeWriter(tmp + "/lake")
        writer.create_table(h.spark(), SILVER, "customers", silver.schema)
        merge_batch(h.spark(), writer.path(SILVER, "customers"), silver, "customer_id", "q:silver:customers", 0)
        rows = h.delta_rows(writer.path(SILVER, "customers"), "customer_id")
        self.assertEqual([(r["country"], r["city"]) for r in rows], [("PL", None), ("DE", "Gdansk")])
        self.assertEqual(list(rows[0].asDict()), silver_columns(spec))


class WriterTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.writer = LakeWriter(self.tmp + "/lake")
        self.path = self.writer.path(BRONZE, "orders")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def frame(self, ddl: str, rows: list[tuple]):
        return h.spark().createDataFrame(rows, ddl)

    def test_paths(self) -> None:
        w = LakeWriter("s3a://lake/")
        self.assertEqual([w.path("bronze", "orders"), w.path("quarantine", "orders"), w.path("silver", "orders"),
                          w.path("order_flow")],
                         ["s3a://lake/bronze/orders", "s3a://lake/bronze/quarantine/orders", "s3a://lake/silver/orders",
                          "s3a://lake/gold/agg_order_flow_1m"])

    def test_idempotent_append_and_guarded_create_after_schema_evolution(self) -> None:
        spark = h.spark()
        v1 = self.frame("order_id int, ingest_date date", [(1, date(2026, 11, 26))])
        self.assertTrue(self.writer.create_table(spark, BRONZE, "orders", v1.schema))
        self.writer.append(v1, BRONZE, "orders", "q-1:bronze:orders", 0)
        self.writer.append(v1, BRONZE, "orders", "q-1:bronze:orders", 0)  # replay: skipped by Delta
        self.assertEqual(len(h.delta_rows(self.path)), 1)
        self.assertEqual([op for _, op in h.delta_history(self.path)], ["CREATE TABLE", "WRITE"])
        # E8: a new nullable column arrives -> mergeSchema adds it at the END of the appendOnly table.
        v2 = self.frame("order_id int, note string, ingest_date date", [(2, "x", date(2026, 11, 26))])
        self.writer.append(v2, BRONZE, "orders", "q-1:bronze:orders", 1)
        cols = [f.name for f in spark.read.format("delta").load(self.path).schema.fields]
        self.assertEqual(cols, ["order_id", "ingest_date", "note"])
        # Restart: the plan schema (note before ingest_date) differs in order; the guard must not touch the table.
        self.assertFalse(self.writer.create_table(spark, BRONZE, "orders", v2.schema))
        self.assertEqual(len(h.delta_rows(self.path)), 2)

    def test_bronze_rejects_delete(self) -> None:
        spark = h.spark()
        v1 = self.frame("order_id int, ingest_date date", [(1, date(2026, 11, 26))])
        self.writer.create_table(spark, BRONZE, "orders", v1.schema)
        self.writer.append(v1, BRONZE, "orders", "q-1:bronze:orders", 0)
        with self.assertRaises(Exception) as ctx:
            DeltaTable.forPath(spark, self.path).delete("order_id = 1")
        self.assertIn("DELTA_CANNOT_MODIFY_APPEND_ONLY", str(ctx.exception))

    def test_created_schema_is_nullable(self) -> None:
        schema = StructType.fromJson({"type": "struct", "fields": [
            {"name": "a", "type": "integer", "nullable": False, "metadata": {}},
            {"name": "s", "type": {"type": "struct", "fields": [
                {"name": "b", "type": "string", "nullable": False, "metadata": {}}]}, "nullable": False,
             "metadata": {}}]})
        self.writer.create_table(h.spark(), SILVER, "x", schema)
        created = h.spark().read.format("delta").load(self.writer.path(SILVER, "x")).schema
        self.assertTrue(created["a"].nullable and created["s"].nullable and created["s"].dataType["b"].nullable)


if __name__ == "__main__":
    unittest.main()
