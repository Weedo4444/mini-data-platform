"""Gold builders on fixture frames (spec L6-L9, AC23) and one full run on a local Delta lake (pinning, write order,
skip on a missing source, idempotency)."""

from __future__ import annotations

import shutil
import tempfile
import unittest
from datetime import date, datetime
from decimal import Decimal

from pyspark.sql import functions as F

from app import gold
from app.silver import silver_columns
from app.typemap import TYPE_MAP

from tests import helpers as h

TS = datetime(2026, 11, 26, 10, 0, 0, 123456)
CUSTOMERS_DDL = ("customer_id int, first_name string, last_name string, email string, city string, country string, "
                 "is_active boolean, signup_ts timestamp, cdc_op string, cdc_is_snapshot boolean, cdc_lsn long, "
                 "cdc_source_ts timestamp, kafka_offset long, ingest_ts timestamp, ingest_batch_id long")
PRODUCTS_DDL = ("product_id int, sku string, product_name string, category string, unit_price decimal(10,2), "
                "weight_kg decimal(10,3), stock_qty int, is_available boolean, created_ts timestamp, cdc_op string, "
                "cdc_is_snapshot boolean, cdc_lsn long, cdc_source_ts timestamp, kafka_offset long, "
                "ingest_ts timestamp, ingest_batch_id long")
ORDERS_DDL = ("order_id int, customer_id int, product_id int, quantity int, unit_price decimal(10,2), "
              "total_amount decimal(10,2), status string, payment_method string, is_gift boolean, "
              "order_ts timestamp, updated_ts timestamp, order_date date, is_final_status boolean, cdc_op string, "
              "cdc_is_snapshot boolean, cdc_lsn long, cdc_source_ts timestamp, kafka_offset long, "
              "ingest_ts timestamp, ingest_batch_id long")
# Minimal bronze/orders: the fact input columns + cdc_op + kafka_offset (gold reads nothing else from bronze).
BRONZE_DDL = ("order_id int, customer_id int, product_id int, quantity int, unit_price decimal(10,2), "
              "total_amount decimal(10,2), status string, payment_method string, is_gift boolean, "
              "order_ts timestamp, updated_ts timestamp, order_date date, cdc_lsn long, cdc_op string, "
              "kafka_offset long, ingest_date date")


def cust(cid: int, first: str | None, last: str | None, city: str | None = "Gdansk", country: str = "PL") -> tuple:
    return (cid, first, last, f"user{cid}@example.com", city, country, True, TS, "r", True, 1, TS, cid, TS, 0)


def prod(pid: int, price: str = "10.00") -> tuple:
    return (pid, f"SKU-{pid}", f"Product {pid}", "Toys", Decimal(price), Decimal("0.250"), 5, True, TS, "r", True, 1,
            TS, pid, TS, 0)


def order(oid: int, status: str = "NEW", amount: str = "20.00", day: date = date(2026, 11, 26), cid: int = 1,
          pid: int = 1, lsn: int = 10) -> tuple:
    ts = datetime(day.year, day.month, day.day, 10, 0)
    return (oid, cid, pid, 2, Decimal("10.00"), Decimal(amount), status, "card", False, ts, TS, day,
            status in ("DELIVERED", "CANCELLED"), "u", False, lsn, TS, oid, TS, 0)


def bronze(oid: int, op: str, off: int, status: str = "CANCELLED", amount: str = "30.00",
           day: date = date(2026, 11, 25), lsn: int = 50) -> tuple:
    ts = datetime(day.year, day.month, day.day, 9, 0)
    return (oid, 1, 1, 3, Decimal("10.00"), Decimal(amount), status, "blik", True, ts, TS, day, lsn, op, off,
            date(2026, 11, 26))


def df(rows: list[tuple], ddl: str):
    return h.spark().createDataFrame(rows, ddl)


def fixture() -> tuple:
    customers = df([cust(1, "Anna", "Kowalska"), cust(2, " jan ", "", city=None)], CUSTOMERS_DDL)
    products = df([prod(1), prod(2, "99.99")], PRODUCTS_DDL)
    silver_orders = df([
        order(1, "PAID", "20.00"),
        order(2, "CANCELLED", "15.00"),
        order(3, "NEW", "7.50", cid=99),          # customer not (yet) in silver -> -1
        order(4, "DELIVERED", "0.10", day=date(2026, 11, 25), pid=42),
    ], ORDERS_DDL)
    bronze_orders = df([
        bronze(1, "c", 1, "NEW"),
        bronze(10, "d", 5, amount="30.00"),        # purged order: kept in the fact
        bronze(10, "d", 9, amount="31.00"),        # re-sent purge: the latest offset wins
        bronze(2, "d", 7, amount="99.00"),         # d of an order still in silver: anti-joined away
        bronze(11, "u", 8),                        # not a d: never read as purged
    ], BRONZE_DDL)
    return customers, products, silver_orders, bronze_orders


def rows_of(frame, key: str) -> list[dict]:
    return [r.asDict() for r in frame.orderBy(key).collect()]


class MaskingTest(unittest.TestCase):
    def test_initials(self) -> None:
        names = df([("Anna", "Kowalska"), (" jan ", "nowak"), ("", None), (None, "Łukasiewicz")], "f string, l string")
        got = [r[0] for r in names.select(gold.masked_name(F.col("f"), F.col("l"))).collect()]
        self.assertEqual(got, ["A. K.", "J. N.", "?. ?.", "?. Ł."])

    def test_dim_customer_has_no_pii(self) -> None:
        dim = gold.build_dim_customer(fixture()[0])
        self.assertEqual(dim.columns, ["customer_key", "customer_name", "city", "country", "is_active", "signup_date"])
        rows = rows_of(dim, "customer_key")
        self.assertEqual([(r["customer_key"], r["customer_name"], r["city"]) for r in rows],
                         [(-1, "Unknown", "Unknown"), (1, "A. K.", "Gdansk"), (2, "J. ?.", "Unknown")])
        self.assertFalse(any("example.com" in str(v) for r in rows for v in r.values()))
        self.assertEqual((rows[0]["is_active"], rows[0]["signup_date"], rows[1]["signup_date"]),
                         (False, None, date(2026, 11, 26)))


class DimsTest(unittest.TestCase):
    def test_dim_product(self) -> None:
        rows = rows_of(gold.build_dim_product(fixture()[1]), "product_key")
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0], {"product_key": -1, "sku": "UNKNOWN", "product_name": "Unknown",
                                   "category": "Unknown", "list_price": None, "weight_kg": None,
                                   "is_available": False})
        self.assertEqual((rows[2]["list_price"], rows[2]["weight_kg"]), (Decimal("99.99"), Decimal("0.250")))

    def test_dim_date_fixed_range_and_iso_weekday(self) -> None:
        empty = df([], ORDERS_DDL)
        dd = gold.build_dim_date(empty)
        stats = dd.agg(F.count("*"), F.min("date_key"), F.max("date_key")).first()
        self.assertEqual(tuple(stats), (1461, 20240101, 20271231))
        first = dd.where("date_key = 20240101").first()  # 2024-01-01 was a Monday
        self.assertEqual((first["calendar_date"], first["year"], first["quarter"], first["month"], first["day"],
                          first["day_of_week"], first["is_weekend"]), (date(2024, 1, 1), 2024, 1, 1, 1, 1, False))
        sunday = dd.where("date_key = 20240107").first()
        self.assertEqual((sunday["day_of_week"], sunday["is_weekend"]), (7, True))
        self.assertEqual(dd.columns, ["date_key", "calendar_date", "year", "quarter", "month", "day", "day_of_week",
                                      "is_weekend"])

    def test_dim_date_extends_to_cover_every_order(self) -> None:
        orders = df([order(1, day=date(2023, 12, 30)), order(2, day=date(2028, 1, 2))], ORDERS_DDL)
        stats = gold.build_dim_date(orders).agg(F.count("*"), F.min("date_key"), F.max("date_key")).first()
        self.assertEqual(tuple(stats), (1461 + 2 + 2, 20231230, 20280102))


class FactAndAggTest(unittest.TestCase):
    def setUp(self) -> None:
        self.frames = gold.build_gold(*fixture())

    def test_fact_orders(self) -> None:
        fact = self.frames["fact_orders"]
        self.assertEqual(fact.columns, ["order_id", "customer_key", "product_key", "order_date_key", "order_ts",
                                        "status_ts", "status", "payment_method", "is_gift", "is_cancelled",
                                        "is_purged", "quantity", "unit_price", "total_amount", "revenue_amount",
                                        "cdc_lsn"])
        rows = {r["order_id"]: r for r in fact.collect()}
        self.assertEqual(sorted(rows), [1, 2, 3, 4, 10])  # purged 10 included; bronze-only `u` 11 is not
        self.assertEqual((rows[2]["status"], rows[2]["total_amount"], rows[2]["is_purged"]),
                         ("CANCELLED", Decimal("15.00"), False))  # silver wins over its own bronze d
        self.assertEqual((rows[10]["is_purged"], rows[10]["total_amount"], rows[10]["revenue_amount"],
                          rows[10]["order_date_key"], rows[10]["payment_method"]),
                         (True, Decimal("31.00"), Decimal("0.00"), 20261125, "blik"))
        self.assertEqual(rows[1]["revenue_amount"], Decimal("20.00"))
        self.assertEqual((rows[2]["revenue_amount"], rows[2]["is_cancelled"]), (Decimal("0.00"), True))
        self.assertEqual((rows[3]["customer_key"], rows[3]["product_key"]), (-1, 1))  # late customer: unknown
        self.assertEqual((rows[4]["customer_key"], rows[4]["product_key"]), (1, -1))
        self.assertEqual((rows[1]["status_ts"], rows[1]["order_date_key"]), (TS, 20261126))
        types = dict(fact.dtypes)
        self.assertEqual((types["revenue_amount"], types["unit_price"], types["cdc_lsn"]),
                         ("decimal(10,2)", "decimal(10,2)", "bigint"))

    def test_no_orphans(self) -> None:
        f = self.frames
        orphans = (f["fact_orders"].alias("f")
                   .join(f["dim_customer"].alias("c"), F.col("f.customer_key") == F.col("c.customer_key"), "left")
                   .join(f["dim_product"].alias("p"), F.col("f.product_key") == F.col("p.product_key"), "left")
                   .join(f["dim_date"].alias("d"), F.col("f.order_date_key") == F.col("d.date_key"), "left")
                   .where("c.customer_key IS NULL OR p.product_key IS NULL OR d.date_key IS NULL").count())
        self.assertEqual(orphans, 0)

    def test_agg_daily_sales(self) -> None:
        agg = self.frames["agg_daily_sales"]
        self.assertEqual(agg.dtypes, [("order_date_key", "int"), ("orders_cnt", "bigint"), ("cancelled_cnt", "bigint"),
                                      ("cancellation_rate", "decimal(5,4)"), ("revenue_amount", "decimal(20,2)")])
        rows = {r["order_date_key"]: tuple(r)[1:] for r in agg.collect()}
        # 26th: orders 1 (PAID 20.00), 2 (CANCELLED), 3 (NEW 7.50) -> 1/3 = 0.3333
        # 25th: order 4 (DELIVERED 0.10) + purged 10 (CANCELLED) -> 1/2 = 0.5000
        self.assertEqual(rows, {20261126: (3, 1, Decimal("0.3333"), Decimal("27.50")),
                                20261125: (2, 1, Decimal("0.5000"), Decimal("0.10"))})

    def test_cancellation_rate_rounds_half_up(self) -> None:
        fact = df([(1, True), (1, True), (1, False)] + [(2, True)] + [(2, False)] * 7,
                  "order_date_key int, is_cancelled boolean").withColumn(
            "revenue_amount", F.lit(Decimal("1.00")).cast("decimal(10,2)"))
        rows = {r["order_date_key"]: r["cancellation_rate"] for r in gold.build_agg_daily_sales(fact).collect()}
        self.assertEqual(rows, {1: Decimal("0.6667"), 2: Decimal("0.1250")})

    def test_builders_are_deterministic(self) -> None:
        again = gold.build_gold(*fixture())
        for name, frame in self.frames.items():
            key = gold.SORT_KEY[name]
            self.assertEqual(rows_of(frame, key), rows_of(again[name], key), name)


class RunOnceTest(unittest.TestCase):
    """The I/O path on a local lake: skip, pin + write order, identical output on unchanged input (AC15b, AC23)."""

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp()
        self.lake = self.tmp + "/lake"

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def seed(self) -> None:
        customers, products, silver_orders, bronze_orders = fixture()
        for frame, name in ((customers, "silver/customers"), (products, "silver/products"),
                            (silver_orders, "silver/orders"), (bronze_orders, "bronze/orders")):
            frame.write.format("delta").mode("append").save(f"{self.lake}/{name}")

    def gold_rows(self, table: str) -> list:
        return h.delta_rows(f"{self.lake}/gold/{table}", gold.SORT_KEY[table])

    def test_missing_source_skips_and_writes_nothing(self) -> None:
        df([cust(1, "A", "B")], CUSTOMERS_DDL).write.format("delta").save(f"{self.lake}/silver/customers")
        with self.assertLogs("gold", "WARNING") as logs:
            result = gold.run_once(h.spark(), self.lake)
        self.assertEqual((result.status, result.missing), ("skipped", "silver/products"))
        self.assertRegex(logs.output[0], r"gold run status=skipped started=\S+Z reason=missing_source "
                                         r"table=silver/products")
        self.assertFalse(any(name == "gold" for name in __import__("os").listdir(self.lake)))

    def test_empty_silver_is_valid_input(self) -> None:
        for ddl, name in ((CUSTOMERS_DDL, "silver/customers"), (PRODUCTS_DDL, "silver/products"),
                          (ORDERS_DDL, "silver/orders"), (BRONZE_DDL, "bronze/orders")):
            df([], ddl).write.format("delta").save(f"{self.lake}/{name}")
        result = gold.run_once(h.spark(), self.lake)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.rows, {"dim_date": 1461, "dim_customer": 1, "dim_product": 1, "fact_orders": 0,
                                       "agg_daily_sales": 0})

    def test_run_twice_identical_and_ordered(self) -> None:
        self.seed()
        with self.assertLogs("gold", "INFO") as logs:
            first = gold.run_once(h.spark(), self.lake)
        self.assertRegex(logs.output[0], r"gold run start started=\S+Z sources=silver/customers@0,silver/products@0,"
                                         r"silver/orders@0,bronze/orders@0")
        self.assertEqual(first.rows, {"dim_date": 1461, "dim_customer": 3, "dim_product": 3, "fact_orders": 5,
                                      "agg_daily_sales": 2})
        self.assertEqual(first.versions, {t: 0 for t in gold.WRITE_ORDER})
        snapshot = {t: self.gold_rows(t) for t in gold.WRITE_ORDER}
        second = gold.run_once(h.spark(), self.lake)
        self.assertEqual(second.versions, {t: 1 for t in gold.WRITE_ORDER})
        for table in gold.WRITE_ORDER:
            self.assertEqual(self.gold_rows(table), snapshot[table], table)
            self.assertEqual([op for _, op in h.delta_history(f"{self.lake}/gold/{table}")],
                             ["WRITE", "WRITE"], table)
        # L9 4: commit timestamps follow the write order dims -> fact -> agg.
        stamps = [h.spark().sql(f"DESCRIBE HISTORY delta.`{self.lake}/gold/{t}`").where("version = 1")
                  .first()["timestamp"] for t in gold.WRITE_ORDER]
        self.assertEqual(stamps, sorted(stamps))

    def test_reads_the_pinned_version(self) -> None:
        self.seed()
        df([order(5, "NEW")], ORDERS_DDL).write.format("delta").mode("append").save(f"{self.lake}/silver/orders")
        frame = gold.read_pinned(h.spark(), self.lake, "silver/orders", 0)
        self.assertEqual(frame.count(), 4)  # version 0, not the latest (5 rows)

    def test_silver_contract_matches_fixture(self) -> None:
        for table, ddl in (("customers", CUSTOMERS_DDL), ("products", PRODUCTS_DDL), ("orders", ORDERS_DDL)):
            self.assertEqual(silver_columns(TYPE_MAP[table]), df([], ddl).columns, table)


if __name__ == "__main__":
    unittest.main()
