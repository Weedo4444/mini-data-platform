"""Gold scheduler (fixed rate, skip retry, timeout kill, stop) and the gold healthcheck - no Spark needed (F6a, A7)."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from app import gold_healthcheck as hc
from app import gold_service as gs


def child(code: str) -> list[str]:
    return [sys.executable, "-c", code]


class NextStartTest(unittest.TestCase):
    def test_fixed_rate_never_before_previous_end(self) -> None:
        self.assertEqual(gs.next_start(100.0, 130.0, 300, skipped=False), 400.0)  # start-to-start
        self.assertEqual(gs.next_start(100.0, 450.0, 300, skipped=False), 450.0)  # long run: right after, no burst
        self.assertEqual(gs.next_start(100.0, 110.0, 300, skipped=True), 170.0)   # skipped: retry after 60 s
        self.assertEqual(gs.next_start(100.0, 110.0, 30, skipped=True), 140.0)    # ... or the interval if shorter


class SchedulerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.health = gs.HealthFiles(self.tmp.name)
        self.health.reset()

    def scheduler(self, code: str, timeout: int = 30) -> gs.Scheduler:
        return gs.Scheduler(300, timeout, child(code), self.health)

    def status_code(self, status: str) -> str:
        path = os.path.join(self.tmp.name, hc.STATUS_FILE)
        return f"open({path!r}, 'w').write({status!r})"

    def test_ok_and_skipped_touch_last_ok(self) -> None:
        self.assertEqual(self.scheduler(self.status_code("ok")).run_child(), "ok")
        self.assertTrue(os.path.exists(os.path.join(self.tmp.name, hc.LAST_OK_FILE)))
        self.assertEqual(self.scheduler(self.status_code("skipped")).run_child(), "skipped")

    def test_failed_child_does_not_touch_last_ok(self) -> None:
        self.assertEqual(self.scheduler("raise SystemExit(1)").run_child(), "failed")
        self.assertFalse(os.path.exists(os.path.join(self.tmp.name, hc.LAST_OK_FILE)))

    def test_timeout_kills_the_run(self) -> None:
        # The child ignores SIGTERM, so only the SIGKILL to its process group can end it.
        code = "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)"
        sched = self.scheduler(code, timeout=1)
        with mock.patch.object(gs, "TIMEOUT_GRACE_SEC", 0.5), self.assertLogs("gold", "ERROR") as logs:
            started = time.monotonic()
            self.assertEqual(sched.run_child(), "failed")
        self.assertLess(time.monotonic() - started, 10)
        # The child could not log, so the scheduler's line is the run's one failed line.
        self.assertEqual(len(logs.output), 1, logs.output)
        self.assertRegex(logs.output[0], r"gold run status=failed started=\S+Z error=Timeout duration_ms=\d+")
        self.assertFalse(os.path.exists(os.path.join(self.tmp.name, hc.LAST_OK_FILE)))

    def test_timeout_after_child_logged_its_failed_line(self) -> None:
        # Like app.gold: on SIGTERM the child logs `status=failed`, reports `failed` and exits 1. The scheduler must
        # not add a second `status=failed` line (nit 3) and must not touch last_ok (one failed run keeps the timer).
        path = os.path.join(self.tmp.name, hc.STATUS_FILE)
        code = ("import signal, sys, time\n"
                "def on_term(*_):\n"
                f"    open({path!r}, 'w').write('failed')\n"
                "    sys.exit(1)\n"
                "signal.signal(signal.SIGTERM, on_term)\n"
                "time.sleep(60)\n")
        sched = self.scheduler(code, timeout=1)
        with self.assertLogs("gold", "ERROR") as logs:
            self.assertEqual(sched.run_child(), "failed")
        self.assertEqual(len(logs.output), 1, logs.output)
        self.assertRegex(logs.output[0], r"^ERROR:gold:gold run timeout started=\S+Z timeout_sec=1 duration_ms=\d+$")
        self.assertNotIn("status=", logs.output[0])
        self.assertFalse(os.path.exists(os.path.join(self.tmp.name, hc.LAST_OK_FILE)))

    def test_stop_forwards_sigterm_and_ends_the_loop(self) -> None:
        sched = self.scheduler("import time; time.sleep(60)")
        t = threading.Thread(target=sched.loop)
        t.start()
        time.sleep(1.0)
        sched.stop.set()
        t.join(30)
        self.assertFalse(t.is_alive())

    def test_reset_clears_stale_files(self) -> None:
        self.health.touch(hc.LAST_OK_FILE)
        old = time.time() - 10_000
        os.utime(os.path.join(self.tmp.name, hc.LAST_OK_FILE), (old, old))
        self.health.reset()
        self.assertFalse(os.path.exists(os.path.join(self.tmp.name, hc.LAST_OK_FILE)))
        self.assertTrue(os.path.exists(os.path.join(self.tmp.name, hc.STARTED_FILE)))

    def test_service_never_imports_pyspark(self) -> None:
        out = subprocess.run([sys.executable, "-c", "import sys, app.gold_service; print('pyspark' in sys.modules)"],
                             capture_output=True, text=True, check=True)
        self.assertEqual(out.stdout.strip(), "False")


class GoldHealthcheckTest(unittest.TestCase):
    def test_states(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            now = time.time()
            self.assertFalse(hc.check(d, 300, now)[0])  # nothing yet
            started = os.path.join(d, hc.STARTED_FILE)
            open(started, "w").close()
            os.utime(started, (now - 600, now - 600))
            self.assertTrue(hc.check(d, 300, now)[0])  # booted 600 s ago, limit 2 x 300 + 60
            os.utime(started, (now - 700, now - 700))
            self.assertFalse(hc.check(d, 300, now)[0])  # no successful run for > 2 intervals
            last_ok = os.path.join(d, hc.LAST_OK_FILE)
            open(last_ok, "w").close()
            os.utime(last_ok, (now - 30, now - 30))
            self.assertTrue(hc.check(d, 300, now)[0])

    def test_interval_from_env(self) -> None:
        self.assertEqual(hc.interval_from_env({"GOLD_INTERVAL_SEC": "120"}), 120)
        self.assertEqual(hc.interval_from_env({"GOLD_INTERVAL_SEC": ""}), 300)
        self.assertEqual(hc.interval_from_env({"GOLD_INTERVAL_SEC": "x"}), 300)


if __name__ == "__main__":
    unittest.main()
