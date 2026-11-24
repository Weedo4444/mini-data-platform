"""The simulated business process: one weighted event per tick, one transaction per event (spec block 2).

The DDL is generic (driven by the CSVs), but the business process is not: it knows the shop's tables and
columns. validate_plan() checks up front that the CSVs provide what the process needs, so a wrong CSV fails
at startup (exit 2) instead of in the middle of the loop.
"""

from __future__ import annotations

import logging
import random
from collections import defaultdict
from decimal import Decimal
from typing import Callable, Sequence

import psycopg

from . import rules
from .csvmodel import CsvContractError, TableSpec

log = logging.getLogger(__name__)

REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "customers": ("customer_id", "city", "country", "is_active"),
    "products": ("product_id", "unit_price", "stock_qty", "is_available"),
    "orders": (
        "order_id",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "total_amount",
        "status",
        "payment_method",
        "is_gift",
        "order_ts",
        "updated_ts",
    ),
}


def validate_plan(plan: Sequence[TableSpec]) -> None:
    by_name = {spec.name: spec for spec in plan}
    for table, columns in REQUIRED_COLUMNS.items():
        spec = by_name.get(table)
        if spec is None:
            raise CsvContractError(f"the simulation needs {table}.csv in DATA_DIR")
        missing = [c for c in columns if c not in spec.columns]
        if missing:
            raise CsvContractError(f"{table}.csv is missing columns needed by the simulation: {', '.join(missing)}")
        if spec.pk != columns[0]:
            raise CsvContractError(f"{table}.csv: first column must be {columns[0]}, got {spec.pk}")
    if not by_name["orders"].pk_is_identity:
        raise CsvContractError("orders.order_id must be inferred as an integer (identity key for new orders)")


class Simulator:
    def __init__(self, conn: psycopg.Connection, plan: Sequence[TableSpec], rng: random.Random, purge_after_sec: float):
        self.conn = conn
        self.rng = rng
        self.purge_after_sec = purge_after_sec
        by_name = {spec.name: spec for spec in plan}
        # F3 clamps are relative to the SEED price, so keep it from the CSV (also when the seed load was skipped).
        self.seed_prices: dict[int, Decimal] = {
            int(row["product_id"]): row["unit_price"]  # type: ignore[arg-type]
            for row in by_name["products"].typed_dicts()
        }
        # City changes stay realistic: a customer moves to another seed city of the same country.
        cities: dict[str, set[str]] = defaultdict(set)
        for row in by_name["customers"].typed_dicts():
            if row["city"]:
                cities[str(row["country"])].add(str(row["city"]))
        self.cities_by_country = {k: sorted(v) for k, v in cities.items()}
        self.all_cities = sorted({c for v in cities.values() for c in v})

    # ---- helpers -------------------------------------------------------------------------------------------

    def _pick_offset(self, count_query: str, params: tuple[object, ...]) -> int | None:
        row = self.conn.execute(count_query, params).fetchone()
        count = int(row[0]) if row else 0
        if count == 0:
            return None
        # Python RNG (not SQL random()) so SIM_SEED makes the whole event sequence reproducible.
        return self.rng.randrange(count)

    # ---- events --------------------------------------------------------------------------------------------

    def new_order(self) -> bool:
        with self.conn.transaction():
            offset = self._pick_offset("SELECT count(*) FROM customers WHERE is_active", ())
            if offset is None:
                return False
            customer = self.conn.execute(
                "SELECT customer_id FROM customers WHERE is_active ORDER BY customer_id OFFSET %s LIMIT 1", (offset,)
            ).fetchone()
            offset = self._pick_offset("SELECT count(*) FROM products WHERE is_available", ())
            if offset is None or customer is None:
                return False
            product = self.conn.execute(
                "SELECT product_id, unit_price FROM products WHERE is_available ORDER BY product_id OFFSET %s LIMIT 1",
                (offset,),
            ).fetchone()
            if product is None:
                return False
            customer_id = customer[0]
            product_id, unit_price = product
            quantity = self.rng.randint(rules.MIN_NEW_QTY, rules.MAX_NEW_QTY)
            total = rules.total_amount(quantity, unit_price)
            payment = self.rng.choice(rules.PAYMENT_METHODS)
            is_gift = self.rng.random() < rules.GIFT_PROBABILITY
            # order_id omitted: the identity issues it (never re-used after a purge); now() = DB clock (Q8).
            row = self.conn.execute(
                "INSERT INTO orders (customer_id, product_id, quantity, unit_price, total_amount, status, "
                "payment_method, is_gift, order_ts, updated_ts) "
                "VALUES (%s, %s, %s, %s, %s, 'NEW', %s, %s, now(), now()) RETURNING order_id",
                (customer_id, product_id, quantity, unit_price, total, payment, is_gift),
            ).fetchone()
        assert row is not None
        log.info("INSERT order %s customer=%s product=%s total=%s", row[0], customer_id, product_id, total)
        return True

    def advance_status(self) -> bool:
        open_statuses = list(rules.OPEN_STATUSES)
        with self.conn.transaction():
            # Oldest first (D7): the K oldest open orders by order_ts (order_id breaks ties, so the candidate list is
            # deterministic), then a seeded-RNG pick among them. Keeps the open pool bounded instead of growing.
            candidates = self.conn.execute(
                "SELECT order_id, status FROM orders WHERE status = ANY(%s) ORDER BY order_ts, order_id LIMIT %s",
                (open_statuses, rules.OLDEST_OPEN_POOL),
            ).fetchall()
            row = rules.choose_oldest_open(candidates, self.rng)
            if row is None:
                return False
            order_id, old = row
            new = rules.next_status(old, self.rng)
            # Guard `AND status = old` makes the transition atomic: 0 rows means someone else moved it (M5.2).
            cur = self.conn.execute(
                "UPDATE orders SET status = %s, updated_ts = now() WHERE order_id = %s AND status = %s",
                (new, order_id, old),
            )
            updated = cur.rowcount
        if updated == 0:
            log.warning("status change skipped for order %s: status is no longer %s", order_id, old)
            return False
        log.info("UPDATE order %s %s → %s", order_id, old, new)
        return True

    def customer_change(self) -> bool:
        with self.conn.transaction():
            offset = self._pick_offset("SELECT count(*) FROM customers", ())
            if offset is None:
                return False
            row = self.conn.execute(
                "SELECT customer_id, city, country FROM customers ORDER BY customer_id OFFSET %s LIMIT 1", (offset,)
            ).fetchone()
            if row is None:
                return False
            customer_id, city, country = row
            candidates = [c for c in self.cities_by_country.get(country, []) if c != city] or [
                c for c in self.all_cities if c != city
            ]
            if candidates and self.rng.random() < 0.5:
                new_city = self.rng.choice(candidates)
                self.conn.execute("UPDATE customers SET city = %s WHERE customer_id = %s", (new_city, customer_id))
                message = ("UPDATE customer %s city=%s (was %s)", (customer_id, new_city, city))
            else:
                res = self.conn.execute(
                    "UPDATE customers SET is_active = NOT is_active WHERE customer_id = %s RETURNING is_active",
                    (customer_id,),
                ).fetchone()
                assert res is not None
                message = ("UPDATE customer %s is_active=%s", (customer_id, str(res[0]).lower()))
        # Logged only after the commit, so a log line always means a committed change.
        log.info(message[0], *message[1])
        return True

    def product_change(self) -> bool:
        with self.conn.transaction():
            offset = self._pick_offset("SELECT count(*) FROM products", ())
            if offset is None:
                return False
            row = self.conn.execute(
                "SELECT product_id, unit_price FROM products ORDER BY product_id OFFSET %s LIMIT 1", (offset,)
            ).fetchone()
            if row is None:
                return False
            product_id, old_price = row
            if self.rng.random() < 0.5:
                seed_price = self.seed_prices.get(product_id, old_price)
                new_price = rules.changed_price(old_price, rules.random_price_change_bp(self.rng), seed_price)
                self.conn.execute("UPDATE products SET unit_price = %s WHERE product_id = %s", (new_price, product_id))
                message = ("UPDATE product %s unit_price=%s (was %s)", (product_id, new_price, old_price))
            else:
                stock, available = rules.new_stock(self.rng)
                # stock and availability in the same statement so Q11 (is_available = stock > 0) always holds.
                self.conn.execute(
                    "UPDATE products SET stock_qty = %s, is_available = %s WHERE product_id = %s",
                    (stock, available, product_id),
                )
                message = (
                    "UPDATE product %s stock_qty=%s is_available=%s",
                    (product_id, stock, str(available).lower()),
                )
        log.info(message[0], *message[1])
        return True

    def purge(self) -> bool:
        with self.conn.transaction():
            # Age rule lives in SQL (Q10), so even a Python bug cannot delete a fresh or non-cancelled order.
            row = self.conn.execute(
                "DELETE FROM orders WHERE order_id = ("
                "  SELECT order_id FROM orders WHERE status = 'CANCELLED'"
                "  AND updated_ts < now() - make_interval(secs => %s)"
                "  ORDER BY updated_ts, order_id LIMIT 1"
                ") RETURNING order_id, floor(extract(epoch FROM now() - updated_ts))::bigint",
                (float(self.purge_after_sec),),
            ).fetchone()
        if row is None:
            return False
        log.info("PURGE order %s (CANCELLED, cancelled %ss ago)", row[0], row[1])
        return True

    # ---- dispatch ------------------------------------------------------------------------------------------

    def _fallbacks(self) -> dict[str, tuple[Callable[[], bool], ...]]:
        # Spec: no open order -> new order; nothing to purge -> status advance; so every tick is still a DML.
        return {
            "new_order": (self.new_order, self.advance_status),
            "advance_status": (self.advance_status, self.new_order),
            "customer_change": (self.customer_change,),
            "product_change": (self.product_change,),
            "purge": (self.purge, self.advance_status, self.new_order),
        }

    def tick(self) -> bool:
        """Run one weighted event (with its fallbacks). Returns True if a DML statement was committed."""
        event = rules.pick_event(self.rng)
        for action in self._fallbacks()[event]:
            if action():
                return True
        log.warning("no event possible for %s this tick", event)
        return False
