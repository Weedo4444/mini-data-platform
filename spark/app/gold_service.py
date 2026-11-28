"""`gold` service: a stdlib-only scheduler that starts one fresh `python3 -m app.gold` per run (ADR 0005 section 6,
O4.2, F6a).

Why a child process per run: the JVM (~1.1 GiB during a run) exists only while a run is active; between runs the
container holds this small Python process. Every run starts from a clean JVM (no heap creep), and a killed or timed
out run leaves nothing behind. This module must never import PySpark.

Schedule (start-to-start, fixed rate): next = max(prev_start + interval, prev_end); after a `skipped` run (a source
is missing on a clean start) the next run follows min(60 s, interval) after it ended, so the first gold lands soon
after silver exists (AC17). One loop, one child at a time: runs can never overlap (F6a 2).

Timeout: SIGTERM to the child, 15 s grace, then SIGKILL to its whole process group (the child's JVM included).
Exactly one `gold run status=failed` line per timed-out run: the child's (`error=Terminated`, followed by the
scheduler's `gold run timeout ...` line without a `status=` field), or, if the child could not log, the scheduler's
(`error=Timeout`).
Delta commits are atomic per table, so a killed run leaves every table at its last committed version (F6a 1).
SIGTERM/SIGINT to the service: forward SIGTERM to a running child, wait up to 20 s, SIGKILL, exit 0
(compose stop_grace_period 40 s).
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from types import FrameType
from typing import Callable, Sequence

from .config import ConfigError, load_gold_config
from .gold_healthcheck import HEALTH_DIR, LAST_OK_FILE, STARTED_FILE, STATUS_FILE

log = logging.getLogger("gold")

CHILD_CMD = (sys.executable or "python3", "-m", "app.gold")
SKIPPED_RETRY_SEC = 60
TIMEOUT_GRACE_SEC = 15
STOP_GRACE_SEC = 20
POLL_SEC = 0.5


class _UtcFormatter(logging.Formatter):
    """Same `<ISO time> <LEVEL> <message>` format as the job (app.main), duplicated to stay PySpark-free."""

    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:  # noqa: N802 (stdlib name)
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z"


def setup_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(_UtcFormatter("%(asctime)s %(levelname)s %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def next_start(prev_start: float, prev_end: float, interval: int, skipped: bool) -> float:
    """Fixed-rate start-to-start; never earlier than the previous end (no overlap, no catch-up burst)."""
    if skipped:
        return prev_end + min(SKIPPED_RETRY_SEC, interval)
    return max(prev_start + interval, prev_end)


class HealthFiles:
    def __init__(self, health_dir: str = HEALTH_DIR) -> None:
        self.dir = Path(health_dir)

    def reset(self) -> None:
        # /tmp survives a container restart: a stale last_ok of the previous container must not count as fresh.
        self.dir.mkdir(parents=True, exist_ok=True)
        for name in (STARTED_FILE, LAST_OK_FILE, STATUS_FILE):
            try:
                (self.dir / name).unlink()
            except FileNotFoundError:
                pass
        self.touch(STARTED_FILE)

    def touch(self, name: str) -> None:
        try:
            path = self.dir / name
            path.touch(exist_ok=True)
            os.utime(path, None)
        except OSError as exc:  # a heartbeat must never break the scheduler
            log.warning("gold heartbeat %s not written (%s)", name, type(exc).__name__)

    def clear_status(self) -> None:
        try:
            (self.dir / STATUS_FILE).unlink()
        except OSError:
            pass

    def read_status(self) -> str:
        try:
            return (self.dir / STATUS_FILE).read_text(encoding="utf-8").strip()
        except OSError:
            return ""


def _kill_group(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)  # the child is a session leader: this takes its JVM down too
    except (ProcessLookupError, PermissionError):
        pass


def _terminate(proc: subprocess.Popen, grace: float) -> None:
    """SIGTERM the Python child only (it logs its failed line and stops its JVM), SIGKILL the group after `grace`."""
    try:
        proc.send_signal(signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(grace)
    except subprocess.TimeoutExpired:
        pass
    _kill_group(proc)
    proc.wait()


class Scheduler:
    def __init__(self, interval: int, timeout: int, cmd: Sequence[str] = CHILD_CMD,
                 health: HealthFiles | None = None, clock: Callable[[], float] = time.monotonic) -> None:
        self.interval = interval
        self.timeout = timeout
        self.cmd = list(cmd)
        self.health = health or HealthFiles()
        self.clock = clock
        self.stop = threading.Event()

    def run_child(self) -> str:
        """One run. Returns ok | skipped | failed | stopped."""
        self.health.clear_status()
        started_iso, started = _now_iso(), self.clock()
        # Own session/process group, so a SIGKILL can take the child's JVM with it; stdout/stderr = container log.
        proc = subprocess.Popen(self.cmd, start_new_session=True)
        deadline = started + self.timeout
        timed_out = False
        while True:
            try:
                rc = proc.wait(POLL_SEC)
                break
            except subprocess.TimeoutExpired:
                pass
            if self.stop.is_set():
                _terminate(proc, STOP_GRACE_SEC)
                return "stopped"
            if self.clock() >= deadline:
                _terminate(proc, TIMEOUT_GRACE_SEC)
                rc, timed_out = proc.returncode, True
                break
        if timed_out and rc != 0:
            duration_ms = int((self.clock() - started) * 1000)
            if self.health.read_status() == "failed":
                # The child caught the SIGTERM and logged its own L11 line (`status=failed error=Terminated`): one
                # `status=failed` line per run, so this one only says why, without a `status=` field.
                log.error("gold run timeout started=%s timeout_sec=%d duration_ms=%d", started_iso, self.timeout,
                          duration_ms)
            else:
                # The child died without its line (SIGKILL after the grace period): this is the run's failed line.
                log.error("gold run status=failed started=%s error=Timeout duration_ms=%d", started_iso, duration_ms)
            return "failed"
        # A child that finished with exit 0 right at the deadline is a normal successful run.
        if rc == 0:
            self.health.touch(LAST_OK_FILE)
            return "skipped" if self.health.read_status() == "skipped" else "ok"
        if rc < 0:
            # Killed from outside (e.g. the kernel OOM killer): the child could not log its own line.
            log.error("gold run status=failed started=%s error=Signal%s duration_ms=%d", started_iso,
                      signal.Signals(-rc).name, int((self.clock() - started) * 1000))
        elif rc == 2:
            log.error("gold run child exited with a configuration error (rc=2)")
        # rc == 1: the child already logged `gold run status=failed ...`.
        return "failed"

    def loop(self) -> None:
        self.health.reset()
        while not self.stop.is_set():
            start = self.clock()
            outcome = self.run_child()
            if outcome == "stopped":
                return
            end = self.clock()
            wait = next_start(start, end, self.interval, outcome == "skipped") - end
            if wait > 0:
                self.stop.wait(wait)


def main() -> int:
    setup_logging()
    try:
        cfg = load_gold_config(os.environ)
    except ConfigError as exc:
        log.error("config error: %s", exc)
        return 2
    logging.getLogger().setLevel(cfg.log_level)
    scheduler = Scheduler(cfg.interval_sec, cfg.run_timeout_sec)

    def _handle(signum: int, _frame: FrameType | None) -> None:
        log.info("gold service stop requested (%s)", signal.Signals(signum).name)
        scheduler.stop.set()

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    log.info("gold service start interval_sec=%d timeout_sec=%d", cfg.interval_sec, cfg.run_timeout_sec)
    scheduler.loop()
    log.info("gold service stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
