import random
import unittest
from collections import Counter
from decimal import Decimal

from simulator import rules


class StatusTransitionTest(unittest.TestCase):
    def test_only_lifecycle_transitions(self) -> None:
        rng = random.Random(1)
        seen: set[tuple[str, str]] = set()
        for _ in range(5000):
            old = rng.choice(rules.OPEN_STATUSES)
            new = rules.next_status(old, rng)
            self.assertTrue(rules.is_allowed_transition(old, new), (old, new))
            seen.add((old, new))
        self.assertEqual(
            seen,
            {("NEW", "PAID"), ("NEW", "CANCELLED"), ("PAID", "SHIPPED"), ("PAID", "CANCELLED"),
             ("SHIPPED", "DELIVERED")},
        )

    def test_final_states_cannot_advance(self) -> None:
        for status in rules.FINAL_STATUSES:
            with self.assertRaises(ValueError):
                rules.next_status(status, random.Random(0))
        self.assertFalse(rules.is_allowed_transition("DELIVERED", "CANCELLED"))
        self.assertFalse(rules.is_allowed_transition("SHIPPED", "CANCELLED"))

    def test_probabilities_roughly(self) -> None:
        rng = random.Random(7)
        counts = Counter(rules.next_status("NEW", rng) for _ in range(20000))
        self.assertAlmostEqual(counts["CANCELLED"] / 20000, 0.15, delta=0.01)

    def test_event_weights_sum_and_names(self) -> None:
        self.assertEqual(sum(w for _, w in rules.EVENT_WEIGHTS), 100)
        rng = random.Random(3)
        counts = Counter(rules.pick_event(rng) for _ in range(20000))
        self.assertAlmostEqual(counts["advance_status"] / 20000, 0.65, delta=0.015)

    def test_event_weights_d7(self) -> None:
        self.assertEqual(
            dict(rules.EVENT_WEIGHTS),
            {"new_order": 20, "advance_status": 65, "customer_change": 6, "product_change": 6, "purge": 3},
        )

    def test_advance_capacity_exceeds_demand(self) -> None:
        # Open pool must not grow: expected advances per new order x new-order weight < advance weight.
        p_new_cancel = dict(rules.TRANSITIONS["NEW"])["CANCELLED"] / 100
        p_paid_cancel = dict(rules.TRANSITIONS["PAID"])["CANCELLED"] / 100
        advances_per_order = 1 + (1 - p_new_cancel) * (1 + (1 - p_paid_cancel))
        weights = dict(rules.EVENT_WEIGHTS)
        self.assertLess(weights["new_order"] * advances_per_order, weights["advance_status"])


class OldestOpenTest(unittest.TestCase):
    def test_empty(self) -> None:
        self.assertIsNone(rules.choose_oldest_open([], random.Random(0)))

    def test_only_within_k_oldest(self) -> None:
        rng = random.Random(5)
        candidates = list(range(20))  # already sorted oldest first
        picks = Counter(rules.choose_oldest_open(candidates, rng) for _ in range(5000))
        self.assertEqual(set(picks), set(range(rules.OLDEST_OPEN_POOL)))

    def test_fewer_than_k(self) -> None:
        rng = random.Random(5)
        picks = {rules.choose_oldest_open(["a", "b"], rng) for _ in range(200)}
        self.assertEqual(picks, {"a", "b"})

    def test_deterministic_under_seed(self) -> None:
        candidates = [(1001, "NEW"), (1002, "PAID"), (1003, "SHIPPED"), (1004, "NEW"), (1005, "PAID")]
        a = [rules.choose_oldest_open(candidates, random.Random(42)) for _ in range(3)]
        rng1, rng2 = random.Random(42), random.Random(42)
        seq1 = [rules.choose_oldest_open(candidates, rng1) for _ in range(50)]
        seq2 = [rules.choose_oldest_open(candidates, rng2) for _ in range(50)]
        self.assertEqual(seq1, seq2)
        self.assertEqual(len(set(a)), 1)

    def test_pool_is_small(self) -> None:
        self.assertTrue(1 < rules.OLDEST_OPEN_POOL <= 10)


class MoneyTest(unittest.TestCase):
    def test_total_amount(self) -> None:
        self.assertEqual(rules.total_amount(3, Decimal("4.50")), Decimal("13.50"))
        self.assertEqual(rules.total_amount(1, Decimal("229.00")), Decimal("229.00"))

    def test_price_change_rounds_to_cents(self) -> None:
        self.assertEqual(rules.changed_price(Decimal("24.99"), 1000, Decimal("24.99")), Decimal("27.49"))
        self.assertEqual(rules.changed_price(Decimal("24.99"), 0, Decimal("24.99")), Decimal("24.99"))

    def test_price_clamped_to_seed_band(self) -> None:
        seed = Decimal("10.00")
        self.assertEqual(rules.changed_price(Decimal("19.50"), 1000, seed), Decimal("20.00"))
        self.assertEqual(rules.changed_price(Decimal("5.20"), -1000, seed), Decimal("5.00"))

    def test_price_lower_bound_odd_cent_and_minimum(self) -> None:
        # 0.5 x 4.99 = 2.495 -> lowest allowed whole-cent price inside the band is 2.50.
        self.assertEqual(rules.price_bounds(Decimal("4.99")), (Decimal("2.50"), Decimal("9.98")))
        self.assertEqual(rules.price_bounds(Decimal("0.01")), (Decimal("0.01"), Decimal("0.02")))
        self.assertEqual(rules.changed_price(Decimal("0.01"), -1000, Decimal("0.01")), Decimal("0.01"))

    def test_random_walk_stays_in_band(self) -> None:
        rng = random.Random(11)
        seed = Decimal("39.50")
        price = seed
        low, high = rules.price_bounds(seed)
        for _ in range(5000):
            price = rules.changed_price(price, rules.random_price_change_bp(rng), seed)
            self.assertTrue(low <= price <= high)
            self.assertEqual(price, price.quantize(Decimal("0.01")))

    def test_change_out_of_range_rejected(self) -> None:
        with self.assertRaises(ValueError):
            rules.changed_price(Decimal("1.00"), 1001, Decimal("1.00"))


class StockTest(unittest.TestCase):
    def test_stock_rule(self) -> None:
        rng = random.Random(5)
        results = [rules.new_stock(rng) for _ in range(10000)]
        for stock, available in results:
            self.assertTrue(0 <= stock <= 500)
            self.assertEqual(available, stock > 0)
        zero_share = sum(1 for s, _ in results if s == 0) / len(results)
        self.assertAlmostEqual(zero_share, 0.20, delta=0.015)


if __name__ == "__main__":
    unittest.main()
