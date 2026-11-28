"""F14 / AC19: `Simulator.advance_status()` and the `tick()` fallback against a real, disposable PostgreSQL 16
(Task 6 spec `## Data model` D4, ADR 0006 section 1). Closes Task 1 review nit 7 / R2-3.

Runs through `infra/simtest/run.sh` (compose project `mdp-simtest`, a throwaway postgres on tmpfs with no host port).
Without a test database it is SKIPPED, so `python -m unittest discover` stays green on a laptop without Docker.

Isolation (D4, binding):
- configuration only from SIMTEST_PG_* (never POSTGRES_* or .env);
- the stack's server (`postgres`) and any database whose name does not start with `simtest` are refused (ERROR);
- if one of the 3 tables already exists at the start, the module ERRORS (no skip, nothing dropped): a database the
  test did not create is a misconfiguration that must be visible (R13);
- between cases only the test's own 3 tables are dropped and rebuilt from the FULL seed by the simulator's own code
  (`load_plan` -> `ensure_table`): a CSV subset could infer a different DDL than production.

Assertion messages carry ids and statuses only, never names, emails or amounts.
"""

from __future__ import annotations

import os
import random
import unittest
from pathlib import Path
from typing import Any, Callable
from unittest import mock

try:
    import psycopg
except ImportError:  # pragma: no cover - the simulator image always has it
    psycopg = None  # type: ignore[assignment]

# Repo layout and container layout are the same relative to this file: <root>/simulator/tests/<this> and <root>/data
# (in the simtest container /app/simulator/tests and /app/data).
DATA_DIR = str(Path(__file__).resolve().parents[2] / "data")
TABLES = ("customers", "products", "orders")
STACK_HOSTS = {"postgres"}

# Pinned seeds (D4). S1 = 1: its drain (39 transitions) covers all 5 lifecycle edges (checked by case 1 itself;
# seeds 0, 1, 2, 9, 10 qualify, 3-8 do not). S / S_OTHER: case 6.
S1 = 1
S = 11
S_OTHER = 12
CASE2_SEEDS = range(50)
RACED_TS = "2030-01-01 00:00:00+00"
CASE2_TS = "2025-11-01 00:00:00+00"
CASE2_ORDER = 1120

_conn: Any = None
_plan: Any = None
_conn_kwargs_holder: dict[str, Any] = {}  # for the second connection of case 5


def _settings() -> dict[str, Any]:
    host = os.environ.get("SIMTEST_PG_HOST", "").strip()
    if not host:
        raise unittest.SkipTest("no test database configured (SIMTEST_PG_HOST unset)")
    if psycopg is None:
        raise unittest.SkipTest("psycopg is not importable")
    if host in STACK_HOSTS:
        raise RuntimeError(f"SIMTEST_PG_HOST={host!r} is the platform's database server; refusing to run")
    dbname = os.environ.get("SIMTEST_PG_DB", "").strip() or "simtest"
    if not dbname.startswith("simtest"):
        raise RuntimeError(f"SIMTEST_PG_DB={dbname!r} does not start with 'simtest'; refusing to run")
    port = int(os.environ.get("SIMTEST_PG_PORT", "").strip() or "5432")
    return {
        "host": host,
        "port": port,
        "db": dbname,
        "user": os.environ.get("SIMTEST_PG_USER", "").strip() or "simtest",
        "password": os.environ.get("SIMTEST_PG_PASSWORD", ""),
    }


def _config(s: dict[str, Any]) -> Any:
    from simulator.config import Config

    return Config(
        pg_host=s["host"], pg_port=s["port"], pg_db=s["db"], pg_user=s["user"], pg_pass=s["password"],
        data_dir=DATA_DIR, reset_data=False, mode="normal", interval_sec=1.0, max_events=0,
        purge_after_sec=300.0, seed=None,
    )


def setUpModule() -> None:  # noqa: N802 (unittest API)
    global _conn, _plan
    settings = _settings()
    from simulator import csvmodel, db

    cfg = _config(settings)
    _conn = psycopg.connect(**db.connection_kwargs(cfg))  # autocommit + timezone=UTC, as in production
    existing = [t for t in TABLES
                if _conn.execute("SELECT to_regclass(%s)", (f"public.{t}",)).fetchone()[0] is not None]
    if existing:
        _conn.close()
        _conn = None
        raise RuntimeError(
            f"tables {existing} already exist in the test database; it was not created by this test run "
            "(misconfiguration, nothing dropped)")
    _plan = csvmodel.load_plan(DATA_DIR)
    _conn_kwargs_holder.update(db.connection_kwargs(cfg))


def tearDownModule() -> None:  # noqa: N802
    global _conn
    if _conn is not None:
        from simulator import db

        db.reset_tables(_conn, _plan)  # only our own 3 tables; run.sh removes the whole server anyway
        _conn.close()
        _conn = None



# ---- helpers ---------------------------------------------------------------------------------------------------

def load_seed() -> None:
    """Drop our 3 tables and rebuild them from the full seed with the simulator's own DDL + seed code."""
    from simulator import db

    db.reset_tables(_conn, _plan)
    for spec in _plan:
        db.ensure_table(_conn, spec)


def snapshot(table: str) -> dict[int, tuple[Any, ...]]:
    """All columns of all rows, keyed by the PK (first column)."""
    cur = _conn.execute(f"SELECT * FROM public.{table} ORDER BY 1")  # table is one of TABLES (constant)
    return {row[0]: tuple(row) for row in cur.fetchall()}


def order_cols() -> list[str]:
    cur = _conn.execute("SELECT * FROM public.orders LIMIT 0")
    return [d.name for d in cur.description]


def changed_ids(before: dict[int, tuple[Any, ...]], after: dict[int, tuple[Any, ...]]) -> list[int]:
    keys = set(before) | set(after)
    return sorted(k for k in keys if before.get(k) != after.get(k))


def new_simulator(rng: random.Random) -> Any:
    from simulator.simulation import Simulator

    return Simulator(_conn, _plan, rng, purge_after_sec=300.0)


class Col:
    """Column positions of orders, looked up once from the live table (no hard-coded ordinal)."""

    names: list[str] = []

    @classmethod
    def idx(cls, name: str) -> int:
        if not cls.names:
            cls.names = order_cols()
        return cls.names.index(name)


def status_of(row: tuple[Any, ...]) -> str:
    return row[Col.idx("status")]


def drain(sim: Any, on_call: Callable[[bool, dict, dict], None] | None = None, limit: int = 200) -> list[tuple]:
    """Call advance_status() until it returns False. Returns [(returned, order_id, old, new), ...] from snapshot diffs
    (never from log text); `updated_ts` is not part of the record."""
    seq: list[tuple] = []
    for _ in range(limit):
        before = snapshot("orders")
        returned = sim.advance_status()
        after = snapshot("orders")
        if on_call is not None:
            on_call(returned, before, after)
        ids = changed_ids(before, after)
        if returned:
            oid = ids[0] if len(ids) == 1 else None
            seq.append((True, oid, status_of(before[oid]) if oid else None, status_of(after[oid]) if oid else None))
        else:
            seq.append((False, None, None, None))
            return seq
    raise AssertionError(f"advance_status() still returned True after {limit} calls")


# ---- the cases -------------------------------------------------------------------------------------------------

class AdvanceStatusDbTest(unittest.TestCase):
    longMessage = False  # our messages only: the default would append both values (could hold row data)

    def setUp(self) -> None:
        load_seed()

    def assertSameTable(self, table: str, before: dict, after: dict) -> None:  # noqa: N802
        ids = changed_ids(before, after)
        self.assertTrue(not ids and len(before) == len(after),
                        f"{table}: rows changed or added/removed, ids={ids[:20]}")

    # (1)
    def test_1_successful_transition(self) -> None:
        from simulator import rules

        cust0, prod0 = snapshot("customers"), snapshot("products")
        frozen = [c for c in order_cols() if c not in ("status", "updated_ts")]
        edges: set[tuple[str, str]] = set()
        ts = Col.idx("updated_ts")

        def check(returned: bool, before: dict, after: dict) -> None:
            self.assertEqual(len(after), 120, f"row count {len(after)}")
            ids = changed_ids(before, after)
            if not returned:
                self.assertEqual(ids, [], f"False call changed ids={ids}")
                return
            self.assertEqual(len(ids), 1, f"True call must change exactly one row, changed ids={ids}")
            oid = ids[0]
            old, new = status_of(before[oid]), status_of(after[oid])
            self.assertTrue(rules.is_allowed_transition(old, new), f"order {oid}: {old} -> {new} not allowed")
            self.assertTrue(after[oid][ts] > before[oid][ts], f"order {oid}: updated_ts did not move forward")
            for c in frozen:
                i = Col.idx(c)
                self.assertTrue(before[oid][i] == after[oid][i], f"order {oid}: column {c} changed")
            edges.add((old, new))

        seq = drain(new_simulator(random.Random(S1)), check)
        self.assertGreaterEqual(sum(1 for r in seq if r[0]), 24, "fewer than 24 transitions")
        all_edges = {(old, to) for old, opts in rules.TRANSITIONS.items() for to, _ in opts}
        self.assertEqual(edges, all_edges, f"seed {S1} covered {sorted(edges)}, expected {sorted(all_edges)}")
        self.assertSameTable("customers", cust0, snapshot("customers"))
        self.assertSameTable("products", prod0, snapshot("products"))

    # (2)
    def test_2_oldest_open_pick(self) -> None:
        from simulator import rules

        _conn.execute("UPDATE orders SET order_ts = %s WHERE order_id = %s", (CASE2_TS, CASE2_ORDER))
        start = snapshot("orders")
        self.assertEqual(status_of(start[CASE2_ORDER]), "NEW", f"order {CASE2_ORDER} is not NEW in the seed")
        ots = Col.idx("order_ts")
        open_rows = sorted((r[ots], oid) for oid, r in start.items() if status_of(r) in rules.OPEN_STATUSES)
        pool = {oid for _, oid in open_rows[: rules.OLDEST_OPEN_POOL]}
        sixth = open_rows[rules.OLDEST_OPEN_POOL][1]
        self.assertIn(CASE2_ORDER, pool, "arranged order is not in the expected pool")
        self.assertEqual(sixth, 1101, f"6th open order is {sixth}, D4 expects 1101")

        picked: set[int] = set()
        ts = Col.idx("updated_ts")
        for seed in CASE2_SEEDS:
            sim = new_simulator(random.Random(seed))
            self.assertTrue(sim.advance_status(), f"trial seed {seed}: returned False")
            after = snapshot("orders")
            ids = changed_ids(start, after)
            self.assertEqual(len(ids), 1, f"trial seed {seed}: changed ids={ids}")
            oid = ids[0]
            self.assertIn(oid, pool, f"trial seed {seed}: changed order {oid} outside the pool {sorted(pool)}")
            picked.add(oid)
            # restore the starting state of the one changed row
            _conn.execute("UPDATE orders SET status = %s, updated_ts = %s WHERE order_id = %s",
                          (status_of(start[oid]), start[oid][ts], oid))
            self.assertEqual(changed_ids(start, snapshot("orders")), [], f"trial seed {seed}: restore failed")
        self.assertEqual(picked, pool, f"picked {sorted(picked)}, expected all of {sorted(pool)}")

    # (3)
    def test_3_final_statuses_never_change(self) -> None:
        from simulator import rules

        start = snapshot("orders")
        final0 = {oid for oid, r in start.items() if status_of(r) in rules.FINAL_STATUSES}
        self.assertEqual(len(final0), 96, f"seed has {len(final0)} final orders, D4 expects 96")
        reached_final: set[int] = set()

        def check(returned: bool, before: dict, after: dict) -> None:
            for oid in changed_ids(before, after):
                self.assertNotIn(oid, reached_final, f"order {oid} changed again after reaching a final status")
                self.assertNotIn(status_of(before[oid]), rules.FINAL_STATUSES,
                                 f"order {oid} changed from final status {status_of(before[oid])}")
                if status_of(after[oid]) in rules.FINAL_STATUSES:
                    reached_final.add(oid)

        seq = drain(new_simulator(random.Random(S1)), check)
        trues = sum(1 for r in seq if r[0])
        self.assertLessEqual(trues, 45, f"{trues} successful calls, upper bound 45")
        self.assertEqual(seq[-1][0], False, "drain did not end with False")
        end = snapshot("orders")
        changed_final = sorted(oid for oid in final0 if end[oid] != start[oid])
        self.assertEqual(changed_final, [], f"originally final orders changed: {changed_final}")
        not_final = sorted(oid for oid, r in end.items() if status_of(r) not in rules.FINAL_STATUSES)
        self.assertEqual(not_final, [], f"open orders left after the drain: {not_final}")

    # (4)
    def test_4_no_open_order(self) -> None:
        from simulator import rules

        _conn.execute("UPDATE orders SET status = 'DELIVERED' WHERE status = ANY(%s)", (list(rules.OPEN_STATUSES),))
        before = {t: snapshot(t) for t in TABLES}
        rng = random.Random(S1)
        sim = new_simulator(rng)
        state = rng.getstate()
        with self.assertNoLogs("simulator.simulation", level="WARNING"):
            returned = sim.advance_status()
        self.assertFalse(returned, "advance_status() returned True with no open order")
        for t in TABLES:
            self.assertSameTable(t, before[t], snapshot(t))
        self.assertTrue(rng.getstate() == state, "the RNG was drawn from on the no-candidate path")

    # (5) helpers
    def _race_hook(self, raced: dict[str, Any]) -> Callable:
        """Wraps rules.choose_oldest_open: after the real pick, a SECOND autocommit connection B commits a valid
        transition of the chosen order before the simulator's guarded UPDATE runs (no lock wait: A holds no lock)."""
        from simulator import rules

        real = rules.choose_oldest_open
        conn_b = psycopg.connect(**_conn_kwargs_holder)
        self.addCleanup(conn_b.close)

        def hook(candidates: Any, rng: random.Random) -> Any:
            row = real(candidates, rng)
            if row is not None and "order_id" not in raced:
                oid, old = row
                successor = rules.TRANSITIONS[old][0][0]
                conn_b.execute("UPDATE orders SET status = %s, updated_ts = %s WHERE order_id = %s",
                               (successor, RACED_TS, oid))
                raced.update(order_id=oid, old=old, new=successor)
            return row

        return hook

    def _assert_raced_row(self, raced: dict[str, Any], after: dict) -> None:
        oid = raced["order_id"]
        row = after[oid]
        self.assertEqual(status_of(row), raced["new"], f"order {oid}: status is not B's {raced['new']}")
        got = _conn.execute("SELECT updated_ts = %s::timestamptz FROM orders WHERE order_id = %s",
                            (RACED_TS, oid)).fetchone()[0]
        self.assertTrue(got, f"order {oid}: updated_ts is not B's value (simulator overwrote the row)")

    # (5a)
    def test_5a_guard_miss(self) -> None:
        start = snapshot("orders")
        raced: dict[str, Any] = {}
        sim = new_simulator(random.Random(S1))
        with mock.patch("simulator.rules.choose_oldest_open", side_effect=self._race_hook(raced)):
            with self.assertLogs("simulator.simulation", level="WARNING") as logs:
                returned = sim.advance_status()
        self.assertFalse(returned, "advance_status() returned True on a guard miss")
        oid, old = raced["order_id"], raced["old"]
        self.assertEqual(logs.output,
                         [f"WARNING:simulator.simulation:status change skipped for order {oid}: status is no longer {old}"],
                         f"unexpected WARNING lines for order {oid} ({len(logs.output)} lines)")
        after = snapshot("orders")
        self.assertEqual(len(after), 120, f"row count {len(after)}")
        self.assertEqual(changed_ids(start, after), [oid], f"changed ids {changed_ids(start, after)}, expected [{oid}]")
        self._assert_raced_row(raced, after)

    # (5b) pins Task 1 review nit 1: a guard miss inside tick() falls back to new_order
    def test_5b_tick_falls_back_to_new_order(self) -> None:
        start = snapshot("orders")
        raced: dict[str, Any] = {}
        sim = new_simulator(random.Random(S1))
        with mock.patch("simulator.rules.choose_oldest_open", side_effect=self._race_hook(raced)), \
                mock.patch("simulator.rules.pick_event", return_value="advance_status"), \
                self.assertLogs("simulator.simulation", level="WARNING") as logs:
            returned = sim.tick()
        self.assertTrue(returned, "tick() returned False; expected the new_order fallback")
        after = snapshot("orders")
        self.assertEqual(len(after), 121, f"row count {len(after)}")
        new_ids = sorted(set(after) - set(start))
        self.assertEqual(new_ids, [1121], f"new order ids {new_ids}, expected [1121]")
        row = after[1121]
        self.assertEqual(status_of(row), "NEW", f"order 1121 status {status_of(row)}")
        self.assertTrue(row[Col.idx("order_ts")] == row[Col.idx("updated_ts")], "order 1121: order_ts != updated_ts")
        oid = raced["order_id"]
        self.assertEqual(len(logs.output), 1, f"{len(logs.output)} WARNING lines, expected the one guard-miss line")
        self.assertEqual(sorted(changed_ids(start, after)), sorted([oid, 1121]),
                         f"changed ids {changed_ids(start, after)}")
        self._assert_raced_row(raced, after)

    # (6)
    def test_6_same_seed_same_sequence(self) -> None:
        def run(seed: int) -> list[tuple]:
            load_seed()
            return drain(new_simulator(random.Random(seed)))

        seq_a = run(S)
        seq_b = run(S)
        seq_c = run(S_OTHER)
        self.assertGreaterEqual(sum(1 for r in seq_a if r[0]), 24, "sequence shorter than 24 transitions")
        self.assertTrue(seq_a == seq_b, "same seed, fresh data, new RNG instance: sequences differ")
        self.assertTrue(seq_c != seq_a, f"seed {S_OTHER} gave the same sequence as seed {S}")


if __name__ == "__main__":
    unittest.main()
