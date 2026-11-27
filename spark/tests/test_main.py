"""Lifecycle pieces of main.py without a SparkSession: signal flag + watchdog, shared drain budget, exit codes."""

from __future__ import annotations

import signal
import tempfile
import time
import unittest
from unittest import mock

from app import main as m
from app.listener import Heartbeats
from app.registry import StopRequested

ENV = {
    "KAFKA_BOOTSTRAP_SERVERS": "kafka:29092",
    "SCHEMA_REGISTRY_URL": "http://schema-registry:8081",
    "LAKE_ROOT": "/tmp/lake",
    "CHECKPOINT_ROOT": "/tmp/cp",
}


class FakeQuery:
    """Stays "trigger active" forever, so only the shared budget can end the drain."""

    def __init__(self, name: str, stops: list[str]) -> None:
        self.name = name
        self._stops = stops
        self.isActive = True
        self.status = {"isTriggerActive": True}

    def stop(self) -> None:
        self._stops.append(self.name)
        self.isActive = False


class StopFlagTest(unittest.TestCase):
    def test_signal_sets_flag_and_arms_watchdog_once(self) -> None:
        flag = m.StopFlag()
        with mock.patch.object(m.threading, "Timer") as timer:  # never let a real os._exit timer run in tests
            self.assertFalse(flag.is_set())
            flag._handle(signal.SIGTERM, None)
            flag._handle(signal.SIGTERM, None)
        self.assertTrue(flag.is_set())
        self.assertEqual(flag.signal_name, "SIGTERM")
        timer.assert_called_once()
        self.assertEqual(timer.call_args.args[0], m.SHUTDOWN_WATCHDOG_SEC)
        self.assertLess(m.SHUTDOWN_WATCHDOG_SEC, 60)  # below compose stop_grace_period


class StopQueriesTest(unittest.TestCase):
    def test_drain_budget_is_shared_and_flow_queries_stop_first(self) -> None:
        stops: list[str] = []
        queries = [FakeQuery(n, stops) for n in ("changes_orders", "order_flow_1m", "changes_products",
                                                 "order_flow_1m_console")]
        with mock.patch.object(m, "DRAIN_BUDGET_SEC", 0.5):
            started = time.monotonic()
            m._stop_queries(queries, drain=True)
            elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.0)  # one budget for all four queries, not 4 x 0.5 s
        self.assertEqual(stops, ["order_flow_1m", "order_flow_1m_console", "changes_orders", "changes_products"])


class MainExitCodeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        # main() replaces the root handlers; keep the test runner's handlers intact afterwards.
        self.addCleanup(lambda handlers=list(m.logging.getLogger().handlers):
                        m.logging.getLogger().handlers.__setitem__(slice(None), handlers))

    def run_main(self, env: dict[str, str]) -> int:
        with mock.patch.dict(m.os.environ, env, clear=True), \
                mock.patch.object(m, "Heartbeats", lambda: Heartbeats(self.tmp.name)), \
                mock.patch.object(m.signal, "signal"):
            return m.main()

    def test_config_error_exits_2(self) -> None:
        self.assertEqual(self.run_main({**ENV, "LAKE_ROOT": ""}), 2)

    def test_stop_while_waiting_for_registry_exits_0(self) -> None:
        with mock.patch.object(m.SchemaRegistryClient, "wait_for_versions", side_effect=StopRequested()):
            self.assertEqual(self.run_main(ENV), 0)


if __name__ == "__main__":
    unittest.main()
