"""Container healthcheck (ADR 0004 section 6, O8.1): `python3 /opt/spark-app/app/healthcheck.py`.

Healthy when the start-up heartbeat is fresh (waiting for Schema Registry subjects is healthy), or when EVERY expected
query has touched its heartbeat file recently (a StreamingQueryListener touches it on progress and on idle events).
A dead query makes the driver exit, so this check exists to catch a HUNG driver or query.

Runs as a plain script (no package imports), stdlib only; the job imports the constants from here so both sides
agree on the file layout.
"""

from __future__ import annotations

import os
import sys
import time

HEALTH_DIR = "/tmp/spark-health"
EXPECTED_FILE = "expected"
STARTING_FILE = "starting"
MAX_AGE_SEC = 60.0


def _age(path: str, now: float) -> float | None:
    try:
        return now - os.stat(path).st_mtime
    except OSError:
        return None


def check(health_dir: str = HEALTH_DIR, now: float | None = None, max_age: float = MAX_AGE_SEC) -> tuple[bool, str]:
    now = time.time() if now is None else now
    starting = _age(os.path.join(health_dir, STARTING_FILE), now)
    if starting is not None and starting <= max_age:
        return True, f"starting heartbeat {starting:.0f}s old"
    try:
        with open(os.path.join(health_dir, EXPECTED_FILE), encoding="utf-8") as fh:
            expected = [line.strip() for line in fh if line.strip()]
    except OSError:
        return False, "no start-up heartbeat and no expected query list"
    if not expected:
        return False, "expected query list is empty"
    stale = []
    for name in expected:
        age = _age(os.path.join(health_dir, name), now)
        if age is None or age > max_age:
            stale.append(f"{name}={'missing' if age is None else f'{age:.0f}s'}")
    if stale:
        return False, "stale query heartbeats: " + ", ".join(stale)
    return True, f"{len(expected)} query heartbeats fresh"


def main() -> int:
    ok, message = check()
    print(("OK " if ok else "UNHEALTHY ") + message)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
