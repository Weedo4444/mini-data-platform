"""`gold` container healthcheck (ADR 0005 section 6, A7): `python3 /opt/spark-app/app/gold_healthcheck.py`.

Healthy iff the last successful run (`ok` or `skipped`, child exit 0) - or, before the first one, the scheduler's
boot - is at most `2 x GOLD_INTERVAL_SEC + 60 s` old. So it turns unhealthy only when no successful run has
finished for more than two intervals (F6a 3); one failed run does not flip it.

Runs as a plain script (no package imports), stdlib only; the scheduler and the run import the file layout from here
so all sides agree.
"""

from __future__ import annotations

import os
import sys
import time
from typing import Mapping

HEALTH_DIR = "/tmp/gold-health"
STARTED_FILE = "started"  # touched by the scheduler at boot
LAST_OK_FILE = "last_ok"  # touched by the scheduler after every child exit 0
STATUS_FILE = "last_status"  # written by the run: ok | skipped | failed (lets the scheduler shorten the retry)
GRACE_SEC = 60
DEFAULT_INTERVAL_SEC = 300


def interval_from_env(env: Mapping[str, str] = os.environ) -> int:
    """GOLD_INTERVAL_SEC as the scheduler sees it. The scheduler refuses an invalid value (exit 2), so a fallback is
    only reached if the healthcheck runs in a broken container - the default then still gives a sane verdict."""
    raw = (env.get("GOLD_INTERVAL_SEC") or "").strip()
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_INTERVAL_SEC
    return value if value > 0 else DEFAULT_INTERVAL_SEC


def _mtime(path: str) -> float | None:
    try:
        return os.stat(path).st_mtime
    except OSError:
        return None


def check(health_dir: str = HEALTH_DIR, interval_sec: int | None = None, now: float | None = None) -> tuple[bool, str]:
    now = time.time() if now is None else now
    interval = interval_from_env() if interval_sec is None else interval_sec
    limit = 2 * interval + GRACE_SEC
    last_ok = _mtime(os.path.join(health_dir, LAST_OK_FILE))
    if last_ok is not None:
        age, what = now - last_ok, "last successful run"
    else:
        started = _mtime(os.path.join(health_dir, STARTED_FILE))
        if started is None:
            return False, "scheduler not started (no heartbeat files)"
        age, what = now - started, "scheduler start, no successful run yet"
    if age <= limit:
        return True, f"{what} {age:.0f}s ago (limit {limit}s)"
    return False, f"{what} {age:.0f}s ago exceeds {limit}s"


def main() -> int:
    ok, message = check()
    print(("OK " if ok else "UNHEALTHY ") + message)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
