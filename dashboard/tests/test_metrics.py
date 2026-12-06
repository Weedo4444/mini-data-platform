"""M1-M11 and S1-S6 on in-memory Arrow fixtures (F10, V3, V5)."""

from __future__ import annotations

import unittest
from datetime import date, datetime, timedelta
from decimal import Decimal

from dashboard import metrics
from dashboard.metrics import ContractMismatch, q
from dashboard.model import DIM_PRODUCT, FACT, FLOW, STATUS_ORDER, TableRead
from tests.helpers import (
    DEFAULT_ORDERS, NOW, UTC, agg_daily, default_flow, dim_customer, dim_date, dim_product, fact, flow, flow_row,
    order,
)


class RoundingTest(unittest.TestCase):
    def test_half_up_not_half_even(self) -> None:
        # Python's default (HALF_EVEN) gives 0.00 / 0.12 / 2.67 here; Spark's round gives what q() gives (DR4).
        self.assertEqual(q(Decimal("0.005"), 2), Decimal("0.01"))
        self.assertEqual(q(Decimal("0.125"), 2), Decimal("0.13"))
        self.assertEqual(q(Decimal("2.675"), 2), Decimal("2.68"))
        self.assertEqual(q(Decimal("0.03125"), 4), Decimal("0.0313"))
        self.assertEqual(q(Decimal("-0.005"), 2), Decimal("-0.01"))
        self.assertEqual(str(q(Decimal("7"), 2)), "7.00")

    def test_m3_half_cent_rounds_up(self) -> None:
        # 10.01 / 2 = 5.005 exactly -> 5.01 (HALF_EVEN would show 5.00).
        k = metrics.kpis(fact([order(1, amount="10.01"), order(2, amount="0.00")]))
        self.assertEqual(k.avg_order_value, Decimal("5.01"))

    def test_m4_and_m10_half_basis_point_round_up(self) -> None:
        # 1 / 32 = 0.03125 -> 0.0313 for the cancellation rate and the CANCELLED share.
        rows = [order(1, "CANCELLED")] + [order(i, "PAID") for i in range(2, 33)]
        f = fact(rows)
        self.assertEqual(metrics.kpis(f).cancellation_rate, Decimal("0.0313"))
        shares = {s.status: s.share for s in metrics.status_distribution(f)[0]}
        self.assertEqual(shares["CANCELLED"], Decimal("0.0313"))
        self.assertEqual(shares["PAID"], Decimal("0.9688"))  # 31/32 = 0.96875 -> half up


class KpiTest(unittest.TestCase):
    def test_default_fixture(self) -> None:
        k = metrics.kpis(fact(DEFAULT_ORDERS))
        self.assertEqual(k.revenue, Decimal("130.75"))
        self.assertEqual((k.orders, k.non_cancelled_orders, k.cancelled_orders), (4, 3, 1))
        self.assertEqual(k.avg_order_value, Decimal("43.58"))
        self.assertEqual(k.cancellation_rate, Decimal("0.2500"))

    def test_decimal_sum_exact_where_float_is_not(self) -> None:
        rows = [order(i, amount="0.10") for i in range(1, 11)] + [order(11, amount="0.20"),
                                                                  order(12, amount="12345678.91")]
        floats = sum(float(r["revenue_amount"]) for r in rows)
        self.assertNotEqual(Decimal(floats), Decimal("12345680.11"))  # the binary float sum is off
        k = metrics.kpis(fact(rows))
        self.assertEqual(k.revenue, Decimal("12345680.11"))
        self.assertIsInstance(k.revenue, Decimal)
        ten_dimes = metrics.kpis(fact([order(i, amount="0.10") for i in range(1, 11)])).revenue
        self.assertNotEqual(sum([0.1] * 10), 1.0)
        self.assertEqual(ten_dimes, Decimal("1.00"))

    def test_empty_fact(self) -> None:
        k = metrics.kpis(fact([]))
        self.assertEqual((k.revenue, k.orders, k.non_cancelled_orders, k.cancelled_orders),
                         (Decimal("0.00"), 0, 0, 0))
        self.assertIsNone(k.avg_order_value)
        self.assertIsNone(k.cancellation_rate)
        self.assertEqual(metrics.tile_values(k), {"Revenue": "0.00", "Orders": "0", "Avg order value": "–",
                                                  "Cancellation rate": "–"})

    def test_all_cancelled(self) -> None:
        k = metrics.kpis(fact([order(1, "CANCELLED", "12.00"), order(2, "CANCELLED", "3.00", purged=True)]))
        self.assertEqual(k.revenue, Decimal("0.00"))
        self.assertIsNone(k.avg_order_value)  # no non-cancelled order: "–", not 0.00
        self.assertEqual(k.cancellation_rate, Decimal("1.0000"))

    def test_tile_formatting(self) -> None:
        k = metrics.kpis(fact([order(1, amount="12345.67"), order(2, "CANCELLED", "1.00"),
                               order(3, amount="0.00"), order(4, amount="0.00"),
                               order(5, amount="0.00"), order(6, amount="0.00"), order(7, amount="0.00"),
                               order(8, amount="0.00")]))
        values = metrics.tile_values(k)
        self.assertEqual(values["Revenue"], "12,345.67")
        self.assertEqual(values["Orders"], "8")
        self.assertEqual(values["Avg order value"], "1,763.67")  # 12345.67 / 7 = 1763.667...
        self.assertEqual(values["Cancellation rate"], "12.50 %")


class DateRangeTest(unittest.TestCase):
    def test_one_order(self) -> None:
        dr = metrics.date_range(fact([order(1, day="2025-10-01", minute=3)]))
        self.assertEqual(dr.from_ts, datetime(2025, 10, 1, 8, 3, tzinfo=UTC))
        self.assertEqual(dr.to_ts, dr.from_ts)
        self.assertEqual(dr.data_time, datetime(2025, 10, 1, 9, 3, 0, 1, tzinfo=UTC))
        self.assertEqual(dr.order_days, 1)
        caption = metrics.date_range_caption(dr)
        self.assertTrue(caption.startswith("Data from 2025-10-01 08:03 to 2025-10-01 08:03 UTC "
                                           "(since the last clean start)"), caption)
        self.assertIn("1 order day", caption)

    def test_default_and_empty(self) -> None:
        dr = metrics.date_range(fact(DEFAULT_ORDERS))
        self.assertEqual(dr.order_days, 2)
        self.assertEqual(dr.to_ts, datetime(2025, 10, 3, 8, 7, tzinfo=UTC))
        empty = metrics.date_range(fact([]))
        self.assertEqual((empty.from_ts, empty.to_ts, empty.data_time, empty.order_days), (None, None, None, 0))
        self.assertEqual(metrics.date_range_caption(empty), metrics.NO_ORDERS_CAPTION)
        self.assertEqual(metrics.date_range_caption(None), "Data range: no orders yet")


class RevenueByDayTest(unittest.TestCase):
    def test_day_without_orders_is_zero_and_sum_is_m1(self) -> None:
        f = fact(DEFAULT_ORDERS)
        days = metrics.revenue_by_day(f, dim_date())
        self.assertEqual([d.calendar_date for d in days],
                         [date(2025, 10, 1), date(2025, 10, 2), date(2025, 10, 3)])
        self.assertEqual([d.revenue for d in days], [Decimal("30.50"), Decimal("0.00"), Decimal("100.25")])
        self.assertEqual([d.orders for d in days], [2, 0, 2])
        self.assertEqual(sum(d.revenue for d in days), metrics.kpis(f).revenue)

    def test_axis_without_dim_date(self) -> None:
        days = metrics.revenue_by_day(fact(DEFAULT_ORDERS), None)
        self.assertEqual([d.date_key for d in days], [20251001, 20251002, 20251003])

    def test_fact_day_missing_in_dim_date_is_not_dropped(self) -> None:
        days = metrics.revenue_by_day(fact(DEFAULT_ORDERS), dim_date("2025-10-02", "2025-10-02"))
        self.assertEqual([d.date_key for d in days], [20251001, 20251002, 20251003])
        self.assertEqual(sum(d.revenue for d in days), Decimal("130.75"))

    def test_empty(self) -> None:
        self.assertEqual(metrics.revenue_by_day(fact([]), dim_date()), ())


class BreakdownTest(unittest.TestCase):
    def test_category_and_unknown_last(self) -> None:
        rows = DEFAULT_ORDERS + [order(5, amount="1000.00", product=-1), order(6, amount="0.50", product=99)]
        f = fact(rows)
        groups = metrics.revenue_by_group(f, dim_product(), DIM_PRODUCT, "product_key", "product_key", "category")
        self.assertEqual([g.label for g in groups], ["Books", "Toys", "Unknown"])  # Unknown last despite 1000.50
        self.assertEqual(groups[-1].revenue, Decimal("1000.50"))
        self.assertEqual(groups[-1].orders, 2)
        self.assertEqual(sum(g.revenue for g in groups), metrics.kpis(f).revenue)
        self.assertEqual(metrics.unknown_rows(f, dim_product(), "product_key", "product_key"), 2)

    def test_country_sort_revenue_desc_then_label(self) -> None:
        f = fact([order(1, amount="5.00", customer=1), order(2, amount="5.00", customer=2),
                  order(3, "CANCELLED", "9.00", customer=3)])
        groups = metrics.revenue_by_group(f, dim_customer([(1, "PL"), (2, "DE"), (3, "CZ")]), "dim_customer",
                                          "customer_key", "customer_key", "country")
        self.assertEqual([(g.label, str(g.revenue), g.orders) for g in groups],
                         [("DE", "5.00", 1), ("PL", "5.00", 1), ("CZ", "0.00", 1)])

    def test_duplicate_dim_key_is_a_contract_mismatch(self) -> None:
        with self.assertRaises(ContractMismatch) as ctx:
            metrics.revenue_by_group(fact(DEFAULT_ORDERS), dim_product([(1, "Books"), (1, "Toys")]), DIM_PRODUCT,
                                     "product_key", "product_key", "category")
        self.assertEqual((ctx.exception.table, ctx.exception.column, ctx.exception.reason),
                         (DIM_PRODUCT, "product_key", "duplicate_key"))


class StatusDistributionTest(unittest.TestCase):
    def test_lifecycle_order_and_zero_status(self) -> None:
        rows, unexpected = metrics.status_distribution(fact(DEFAULT_ORDERS))
        self.assertEqual([r.status for r in rows], list(STATUS_ORDER))
        self.assertEqual([r.orders for r in rows], [1, 1, 0, 1, 1])
        self.assertEqual(rows[2].share, Decimal("0.0000"))
        self.assertEqual(unexpected, [])

    def test_unexpected_status_extra_bar(self) -> None:
        f = fact(DEFAULT_ORDERS + [order(9, "RETURNED")])
        rows, unexpected = metrics.status_distribution(f)
        self.assertEqual(rows[-1].status, "RETURNED")
        self.assertEqual(unexpected, ["RETURNED"])
        self.assertEqual(sum(r.orders for r in rows), f.num_rows)

    def test_empty(self) -> None:
        rows, _ = metrics.status_distribution(fact([]))
        self.assertEqual([(r.orders, r.share) for r in rows], [(0, None)] * 5)


class OrderFlowTest(unittest.TestCase):
    def test_bounds_gap_fill_and_no_minutes_after_flow_to(self) -> None:
        result = metrics.order_flow(default_flow(NOW), NOW, 60)
        self.assertEqual(result.flow_from, datetime(2026, 12, 6, 11, 0, tzinfo=UTC))
        self.assertEqual(result.flow_to, datetime(2026, 12, 6, 11, 52, tzinfo=UTC))
        self.assertEqual(len(result.minutes), 53)  # (flow_to - flow_from) / 60 s + 1
        by_start = {m.window_start: m for m in result.minutes}
        gap = by_start[datetime(2026, 12, 6, 11, 51, tzinfo=UTC)]
        self.assertTrue(gap.filled)
        self.assertEqual((gap.new_orders_cnt, gap.events_cnt, gap.new_orders_amount), (0, 0, Decimal("0.00")))
        real = by_start[datetime(2026, 12, 6, 11, 50, tzinfo=UTC)]
        self.assertFalse(real.filled)
        self.assertEqual((real.new_orders_cnt, real.to_paid_cnt, real.events_cnt), (2, 1, 3))
        self.assertEqual(sum(not m.filled for m in result.minutes), 2)  # the 90-min-old row is outside
        self.assertEqual(max(by_start), result.flow_to)

    def test_no_window_in_range_and_missing(self) -> None:
        old = flow([flow_row(NOW - timedelta(hours=5))])
        self.assertIsNone(metrics.order_flow(old, NOW, 60).flow_to)
        self.assertEqual(metrics.order_flow(None, NOW, 60).minutes, ())

    def test_duplicate_window_is_a_contract_mismatch(self) -> None:
        start = NOW.replace(second=0) - timedelta(minutes=5)
        with self.assertRaises(ContractMismatch):
            metrics.order_flow(flow([flow_row(start), flow_row(start)]), NOW, 60)


class CrossCheckTest(unittest.TestCase):
    def test_equal_and_different(self) -> None:
        f = fact(DEFAULT_ORDERS)
        self.assertEqual(metrics.daily_sales_diff_days(f, agg_daily(f)), 0)
        self.assertEqual(metrics.daily_sales_diff_days(f, agg_daily(fact(DEFAULT_ORDERS[:2]))), 1)


class FreshnessTest(unittest.TestCase):
    def _reads(self, write_age: int, missing: tuple[str, ...] = ()) -> dict[str, TableRead]:
        ts = NOW - timedelta(seconds=write_age)
        names = (FACT, "dim_product", "dim_customer", "dim_date", "agg_daily_sales", FLOW)
        return {n: TableRead(n, "missing", None, None, 0) if n in missing else TableRead(n, "ok", 7, ts, 1)
                for n in names}

    def test_gold_ok_stale_boundary(self) -> None:
        f = fact(DEFAULT_ORDERS)
        ok = metrics.freshness(self._reads(660), f, None, NOW, NOW, 660)
        self.assertEqual((ok[0].signal, ok[0].status, ok[0].age_sec, ok[0].version), ("S1", "OK", 660, 7))
        stale = metrics.freshness(self._reads(661), f, None, NOW, NOW, 660)
        self.assertEqual(stale[0].status, "STALE")
        self.assertIn("gold not updated for 11 min 1 s", metrics.freshness_text(stale[0], 300))
        self.assertEqual([r.signal for r in ok], ["S1", "S2", "S2", "S2", "S2", "S3", "S4", "S5", "S6"])

    def test_waiting_unknown_and_negative_age(self) -> None:
        rows = metrics.freshness(self._reads(-30, missing=(FACT, FLOW)), None, None, NOW, NOW, 660)
        self.assertEqual(rows[0].status, "WAITING")
        self.assertEqual(rows[1].age_sec, 0)  # clock skew -> 0, never negative
        self.assertEqual(rows[5].status, "WAITING")
        self.assertEqual(metrics.freshness_text(rows[5], 300), "No closed order-flow window yet")
        no_write = {FACT: TableRead(FACT, "ok", 3, None, 1)}
        self.assertEqual(metrics.freshness(no_write, fact(DEFAULT_ORDERS), None, NOW, NOW, 660)[0].status, "UNKNOWN")

    def test_order_flow_live_quiet_and_data_time(self) -> None:
        base = NOW.replace(second=0)
        live = flow([flow_row(base - timedelta(minutes=4))])  # window_end 3 min ago -> 210 s
        quiet = flow([flow_row(base - timedelta(minutes=10))])
        rows = metrics.freshness(self._reads(10), fact(DEFAULT_ORDERS), live, NOW, NOW, 660)
        self.assertEqual((rows[5].status, rows[5].age_sec), ("LIVE", 210))
        self.assertIn("≈ 3 min behind by design", metrics.freshness_text(rows[5], 300))
        self.assertEqual(rows[6].status, "INFO")
        self.assertEqual(rows[6].ts, base - timedelta(minutes=1))  # max(ingest_ts)
        self.assertEqual(rows[7].ts, metrics.date_range(fact(DEFAULT_ORDERS)).data_time)
        quiet_row = metrics.freshness(self._reads(10), None, quiet, NOW, NOW, 660)[5]
        self.assertEqual(quiet_row.status, "QUIET")  # neutral wording, never STALE
        self.assertTrue(metrics.freshness_text(quiet_row, 300).startswith("no new order events since"))


class FormatTest(unittest.TestCase):
    def test_age_and_waiting_text(self) -> None:
        self.assertEqual([metrics.fmt_age(s) for s in (None, 5, 60, 125, 3600, 3720, 90000)],
                         ["–", "5 s", "1 min", "2 min 5 s", "1 h", "1 h 2 min", "1 d 1 h"])
        self.assertEqual(metrics.waiting_gold_text(300),
                         "Waiting for the first gold run – gold is rebuilt every ~5 min")
        self.assertEqual(metrics.fmt_share(Decimal("0.1250")), "12.50 %")


if __name__ == "__main__":
    unittest.main()
