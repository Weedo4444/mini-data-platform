"""LakeCache against local Delta fixtures (ADR 0007 s. 2/3/9): missing, empty, version reuse, contract mismatch,
history WRITE filter, lake failure, probe JSON."""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest import mock

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from dashboard.config import load_config
from dashboard.lake import V1_SCHEMAS, LakeCache, newest_write_ts
from dashboard.model import AGG_DAILY, DIM_CUSTOMER, DIM_PRODUCT, FACT, FLOW, TABLES, snapshot_to_dict
from tests.helpers import DEFAULT_ORDERS, NOW, dim_product, fact, local_env, order, write_lake


def _cache(root: str, **env: str) -> LakeCache:
    return LakeCache(load_config(local_env(root, **env)), clock=lambda: NOW)


class LakeTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="t7lake-")
        self.root = f"{self._tmp.name}/gold"

    def tearDown(self) -> None:
        self._tmp.cleanup()


class MissingAndEmptyTest(LakeTestCase):
    def test_empty_lake_is_waiting_with_one_warning_per_table(self) -> None:
        with self.assertLogs("dashboard", level="WARNING") as logs:
            snap = _cache(self.root).snapshot(force=True)
        self.assertEqual(snap.status, "waiting")
        self.assertEqual({t: r.status for t, r in snap.tables.items()}, {t: "missing" for t in TABLES})
        self.assertIsNone(snap.kpis)
        self.assertIsNone(snap.date_range)
        warnings = [m for m in logs.output if "dashboard table missing" in m]
        self.assertEqual(len(warnings), len(TABLES))
        self.assertIn("table=gold/fact_orders", "".join(warnings))
        self.assertEqual(snap.freshness[0].status, "WAITING")

    def test_empty_fact_is_waiting_with_zero_kpis(self) -> None:
        write_lake(self.root, overrides={FACT: fact([])})
        with self.assertLogs("dashboard", level="WARNING") as logs:
            snap = _cache(self.root).snapshot(force=True)
        self.assertEqual(snap.status, "waiting")
        self.assertEqual(snap.tables[FACT].status, "empty")
        self.assertEqual(snap.kpis.orders, 0)
        self.assertIsNone(snap.kpis.avg_order_value)
        self.assertEqual(snap.date_range.order_days, 0)
        self.assertTrue(any("dashboard table empty table=gold/fact_orders" in m for m in logs.output))

    def test_partial_lake_other_panels_render(self) -> None:
        write_lake(self.root, skip=(DIM_PRODUCT, FLOW))
        snap = _cache(self.root).snapshot(force=True)
        self.assertEqual(snap.status, "waiting")
        self.assertIsNone(snap.revenue_by_category)  # dim missing -> panel waits, not all-Unknown
        self.assertIsNotNone(snap.revenue_by_country)
        self.assertEqual(snap.kpis.revenue, Decimal("130.75"))
        self.assertIsNone(snap.order_flow.flow_to)


class FullLakeTest(LakeTestCase):
    def test_numbers_versions_and_projection(self) -> None:
        write_lake(self.root)
        cache = _cache(self.root)
        with self.assertLogs("dashboard", level="INFO") as logs:
            snap = cache.snapshot(force=True)
        self.assertEqual(snap.status, "ok", snap.tables)
        self.assertEqual(snap.kpis.revenue, Decimal("130.75"))
        self.assertEqual(snap.kpis.avg_order_value, Decimal("43.58"))
        self.assertEqual(snap.kpis.cancellation_rate, Decimal("0.2500"))
        self.assertEqual([g.label for g in snap.revenue_by_category], ["Books", "Toys"])
        self.assertEqual([g.label for g in snap.revenue_by_country], ["DE", "PL"])
        self.assertEqual((snap.unknown_product_rows, snap.unknown_customer_rows), (0, 0))
        self.assertEqual(snap.cross_check.daily_sales_diff_days, 0)
        self.assertEqual(len(snap.revenue_by_day), 3)
        self.assertEqual(snap.order_flow.flow_to, NOW.replace(second=0) - timedelta(minutes=8))
        self.assertEqual({t: r.version for t, r in snap.tables.items()}, {t: 0 for t in TABLES})
        self.assertEqual(set(snap.reloaded), set(TABLES))
        refresh = [m for m in logs.output if "dashboard refresh" in m]
        self.assertEqual(len(refresh), 1)
        self.assertIn("dashboard refresh status=ok versions=fact_orders:0,dim_product:0,dim_customer:0,dim_date:0,"
                      "agg_daily_sales:0,agg_order_flow_1m:0 reloaded=fact_orders,", refresh[0])
        # V1 projection: customer_name / city / list_price are never loaded; strings are plain `string`.
        customer = cache._entries[DIM_CUSTOMER].data
        self.assertEqual(customer.column_names, ["customer_key", "country"])
        self.assertEqual(customer.schema.field("country").type, pa.string())
        self.assertEqual(cache._entries[FACT].data.schema, pa.schema(
            [pa.field(f.name, f.type, nullable=True) for f in V1_SCHEMAS[FACT]]))
        self.assertIsInstance(snap.tables[FACT].last_write_ts, datetime)

    def test_version_unchanged_means_no_reread(self) -> None:
        write_lake(self.root)
        cache = _cache(self.root)
        cache.snapshot(force=True)
        with mock.patch("dashboard.lake.QueryBuilder") as qb:
            again = cache.snapshot(force=True)
        qb.assert_not_called()
        self.assertEqual(again.reloaded, ())
        self.assertEqual(again.kpis.revenue, Decimal("130.75"))
        write_deltalake(f"{self.root}/{FACT}", fact(DEFAULT_ORDERS + [order(5, amount="1.00")]), mode="overwrite")
        third = cache.snapshot(force=True)
        self.assertEqual(third.reloaded, (FACT,))
        self.assertEqual(third.tables[FACT].version, 1)
        self.assertEqual(third.kpis.revenue, Decimal("131.75"))
        self.assertEqual(third.cross_check.daily_sales_diff_days, 1)  # agg not rebuilt in this fixture

    def test_throttle_shares_one_snapshot(self) -> None:
        write_lake(self.root)
        cache = _cache(self.root)
        first = cache.snapshot()
        self.assertIs(cache.snapshot(), first)  # within DASHBOARD_REFRESH_SEC - 2 s: no second read
        self.assertIsNot(cache.snapshot(force=True), first)

    def test_table_recreated_after_reset_is_read_again(self) -> None:
        write_lake(self.root)
        cache = _cache(self.root)
        cache.snapshot(force=True)
        self._tmp.cleanup()  # like `make spark-reset`
        self.assertEqual(cache.snapshot(force=True).tables[FACT].status, "missing")
        write_lake(self.root, overrides={FACT: fact(DEFAULT_ORDERS[:1])})
        snap = cache.snapshot(force=True)
        self.assertEqual(snap.tables[FACT].version, 0)
        self.assertEqual(snap.kpis.orders, 1)


class ContractTest(LakeTestCase):
    def test_retyped_column_is_a_mismatch_and_other_panels_render(self) -> None:
        bad = fact(DEFAULT_ORDERS).set_column(9, "total_amount", pa.array([10.0, 20.5, 5.0, 100.25], pa.float64()))
        write_lake(self.root, overrides={FACT: bad})
        with self.assertLogs("dashboard", level="WARNING") as logs:
            snap = _cache(self.root).snapshot(force=True)
        self.assertEqual(snap.status, "error")
        self.assertIsNone(snap.error)  # not a lake failure: the page still renders the other panels
        self.assertEqual(snap.tables[FACT].status, "error")
        self.assertEqual(snap.tables[FACT].problem, "contract mismatch: fact_orders.total_amount (type)")
        self.assertIsNone(snap.kpis)
        self.assertIsNotNone(snap.order_flow.flow_to)
        self.assertTrue(any("dashboard contract mismatch table=gold/fact_orders column=total_amount reason=type"
                            in m for m in logs.output))

    def test_missing_column(self) -> None:
        write_lake(self.root, overrides={DIM_PRODUCT: pa.table({"product_key": pa.array([1], pa.int32())})})
        snap = _cache(self.root).snapshot(force=True)
        self.assertEqual(snap.tables[DIM_PRODUCT].problem, "contract mismatch: dim_product.category (missing)")
        self.assertIsNone(snap.revenue_by_category)
        self.assertEqual(snap.kpis.orders, 4)

    def test_duplicate_dim_key(self) -> None:
        write_lake(self.root, overrides={DIM_PRODUCT: dim_product([(1, "Books"), (1, "Toys"), (2, "Toys")])})
        snap = _cache(self.root).snapshot(force=True)
        self.assertEqual(snap.tables[DIM_PRODUCT].problem, "contract mismatch: dim_product.product_key (duplicate_key)")
        self.assertIsNone(snap.revenue_by_category)
        self.assertIsNotNone(snap.revenue_by_country)


class HistoryTest(LakeTestCase):
    def test_newest_write_ts_skips_maintenance(self) -> None:
        history = [
            {"version": 9, "timestamp": 3_000, "operation": "VACUUM END"},
            {"version": 8, "timestamp": 2_000, "operation": "VACUUM START"},
            {"version": 7, "timestamp": 1_000, "operation": "WRITE"},
        ]
        self.assertEqual(newest_write_ts(history), datetime.fromtimestamp(1, tz=timezone.utc))
        self.assertIsNone(newest_write_ts([{"version": 1, "timestamp": 5, "operation": "OPTIMIZE"}]))
        self.assertEqual(newest_write_ts([{"version": 2, "timestamp": 4_000, "operation": "STREAMING UPDATE"}]),
                         datetime.fromtimestamp(4, tz=timezone.utc))

    def test_real_table_with_non_write_newest_commit(self) -> None:
        write_lake(self.root)
        path = f"{self.root}/{FACT}"
        write_ts = DeltaTable(path).history(1)[0]["timestamp"]
        DeltaTable(path).delete("order_id = 4")  # a newer, non-WRITE commit (operation DELETE)
        newest = DeltaTable(path).history(1)[0]
        self.assertEqual(newest["operation"], "DELETE")
        snap = _cache(self.root).snapshot(force=True)
        self.assertEqual(snap.tables[FACT].version, 1)
        self.assertEqual(snap.tables[FACT].last_write_ts, datetime.fromtimestamp(write_ts / 1000, tz=timezone.utc))


class LakeFailureTest(LakeTestCase):
    def test_failure_hides_numbers_and_keeps_cache(self) -> None:
        write_lake(self.root)
        cache = _cache(self.root)
        good = cache.snapshot(force=True)
        with mock.patch.object(LakeCache, "_open", side_effect=OSError("http://minio:9000 key=dash-x denied")):
            with self.assertLogs("dashboard", level="ERROR") as logs:
                bad = cache.snapshot(force=True)
        self.assertEqual(bad.status, "error")
        self.assertEqual(bad.error, "OSError")
        self.assertIsNone(bad.kpis)
        self.assertEqual(bad.last_success_ts, good.refreshed_ts)
        self.assertEqual(logs.output, ["ERROR:dashboard:dashboard refresh status=failed error=OSError"])
        self.assertNotIn("dash-x", json.dumps(snapshot_to_dict(bad)))  # class name only, never the message
        with mock.patch("dashboard.lake.QueryBuilder") as qb:
            recovered = cache.snapshot(force=True)
        qb.assert_not_called()  # cached tables reused after recovery
        self.assertEqual(recovered.status, "ok")

    def test_unreachable_s3_endpoint(self) -> None:
        cfg = load_config({"AWS_ENDPOINT_URL": "http://127.0.0.1:9", "AWS_ACCESS_KEY_ID": "dash-test",
                           "AWS_SECRET_ACCESS_KEY": "not-a-real-secret-123"})
        with self.assertLogs("dashboard", level="ERROR"):
            snap = LakeCache(cfg).snapshot(force=True)
        self.assertEqual(snap.status, "error")
        self.assertEqual(snap.error, "OSError")
        self.assertNotIn("not-a-real-secret-123", json.dumps(snapshot_to_dict(snap)))


class ProbeJsonTest(LakeTestCase):
    def test_probe_fields(self) -> None:
        write_lake(self.root)
        doc = json.loads(json.dumps(snapshot_to_dict(_cache(self.root).snapshot(force=True))))
        for key in ("status", "refreshed_ts", "tables", "kpis", "date_range", "revenue_by_day", "revenue_by_category",
                    "revenue_by_country", "status_distribution", "order_flow", "freshness", "unknown_product_rows",
                    "unknown_customer_rows", "cross_check", "duration_ms"):
            self.assertIn(key, doc)
        self.assertEqual(doc["kpis"]["revenue"], "130.75")  # decimals as strings
        self.assertEqual(doc["kpis"]["cancellation_rate"], "0.2500")
        self.assertEqual(doc["date_range"]["from_ts"], "2025-10-01T08:00:00.000000Z")
        self.assertEqual(doc["order_flow"]["flow_from"], "2026-12-06T11:00:00.000000Z")
        self.assertEqual(set(doc["tables"][FACT]), {"table", "status", "version", "last_write_ts", "rows", "problem"})
        self.assertEqual(doc["tables"][AGG_DAILY]["version"], 0)
        filled = [m for m in doc["order_flow"]["minutes"] if m["filled"]]
        self.assertTrue(filled and all(m["new_orders_cnt"] == 0 for m in filled))
        self.assertEqual(doc["cross_check"], {"daily_sales_diff_days": 0})
        text = json.dumps(doc)
        for forbidden in ("order_id", "customer_name", "city", "J. D."):
            self.assertNotIn(forbidden, text)


if __name__ == "__main__":
    unittest.main()
