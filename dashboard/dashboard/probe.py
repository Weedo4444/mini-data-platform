"""Metrics probe `python -m dashboard.probe` (F9, ADR 0007 s. 9): one refresh, one JSON object on stdout.

It builds its own LakeCache and calls the same metric functions as the page, so the smoke test (T7-AC7) reconciles
exactly what the page would show. Exit codes: 0 = ok or waiting, 1 = error (lake unreachable/denied or a gold
contract mismatch), 2 = configuration error.
"""

from __future__ import annotations

import json
import os
import sys

from dashboard.config import ConfigError, load_config, setup_logging
from dashboard.lake import LakeCache
from dashboard.model import snapshot_to_dict


def main() -> int:
    try:
        cfg = load_config()
    except ConfigError as exc:
        print(f"dashboard config error: {exc}", file=sys.stderr)
        return 2
    setup_logging(cfg.log_level)
    snap = LakeCache(cfg).snapshot(force=True)
    print(json.dumps(snapshot_to_dict(snap), separators=(",", ":")))
    return 0 if snap.status in ("ok", "waiting") else 1


def _run() -> int:
    try:
        return main()
    except Exception as exc:  # noqa: BLE001 - a one-shot must end with a defined exit code and no secret in a trace
        print(f"dashboard probe failed error={type(exc).__name__}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    rc = _run()
    sys.stdout.flush()
    sys.stderr.flush()
    # R1 belt and braces: a native teardown problem in a library must never change the exit code a test reads.
    os._exit(rc)
