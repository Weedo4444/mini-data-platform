#!/usr/bin/env python3
"""Compose convention check (Task 6 spec AC1 `CCHECK`, ADR 0006 section 8, step 2 of `make check`).

Reads `docker compose config --format json` on stdin and prints one line per service, `<service> OK` or
`<service> MISSING <finding,...>`, then `services=<n> bad=<n>`. Exit 0 only if every service passes.

Prints service names and finding names only, never a value from the config: the resolved config holds the
environment, i.e. secrets from .env.

Usage: docker compose --env-file .env.example config --format json | python3 infra/compose_check.py
"""
from __future__ import annotations

import json
import re
import sys

# One-shots: exit 0 and must stay exited, so `on-failure[:N]` instead of `unless-stopped`, and no healthcheck.
ONESHOT = {"connect-init", "minio-init"}
NETWORK = "platform"
LOOPBACK = "127.0.0.1"
# Fedora's systemd gives docker.service 45 s to stop (DefaultTimeoutStopSec) and then aborts dockerd; a container
# still alive at that point is treated as manually stopped by the next daemon, so unless-stopped never restarts it
# (ADR 0006 release addendum R1). 35 s leaves 10 s of margin for the daemon's own shutdown work.
MAX_STOP_GRACE_SEC = 35.0
DEFAULT_STOP_GRACE_SEC = 10.0  # Docker's default stop timeout when stop_grace_period is unset
_DURATION_PART = re.compile(r"(\d+(?:\.\d+)?)(h|ms|us|µs|ns|m|s)")
_UNIT_SEC = {"h": 3600.0, "m": 60.0, "s": 1.0, "ms": 1e-3, "us": 1e-6, "µs": 1e-6, "ns": 1e-9}


def image_tag_ok(image: str) -> bool:
    # A build-only service has no `image` key in the resolved config (Compose v5.8.0, ADR 0006 probe C1), so it
    # gets an implicit `:latest` name: that is a finding, like an explicit `:latest` or a bitnami image.
    if not image or "bitnami" in image.lower():
        return False
    last = image.rsplit("/", 1)[-1]  # a registry host:port must not count as a tag
    if "@sha256:" in last:
        return True
    return ":" in last and not last.endswith(":latest")


def duration_sec(value: str) -> float | None:
    """Parse a Go-style duration as printed by `compose config` (e.g. `1m0s`, `35s`); None if unparseable."""
    value = value.strip()
    if not value:
        return None
    pos, total = 0, 0.0
    for match in _DURATION_PART.finditer(value):
        if match.start() != pos:
            return None
        total += float(match.group(1)) * _UNIT_SEC[match.group(2)]
        pos = match.end()
    return total if pos == len(value) else None


def stop_grace_ok(svc: dict) -> bool:
    raw = svc.get("stop_grace_period")
    sec = DEFAULT_STOP_GRACE_SEC if raw in (None, "") else duration_sec(str(raw))
    return sec is not None and sec <= MAX_STOP_GRACE_SEC


def findings(name: str, svc: dict) -> list[str]:
    m: list[str] = []
    restart = svc.get("restart", "") or ""
    if name in ONESHOT:
        if not restart.startswith("on-failure"):
            m.append("restart")
    else:
        if restart != "unless-stopped":
            m.append("restart")
        hc = svc.get("healthcheck") or {}
        if not hc or hc.get("disable"):
            m.append("healthcheck")
    if not restart.startswith("on-failure") and not stop_grace_ok(svc):
        # on-failure containers are not restarted after a daemon restart anyway, so the rule does not apply to them.
        m.append("stop_grace_period > 35s (systemd 45 s stop timeout, ADR 0006 R3)")
    if not svc.get("mem_limit"):
        m.append("mem_limit")
    lg = svc.get("logging") or {}
    opts = lg.get("options") or {}
    if lg.get("driver") != "json-file" or "max-size" not in opts or "max-file" not in opts:
        m.append("logging")
    if list(svc.get("networks") or {}) != [NETWORK]:
        m.append("network")
    if any(p.get("host_ip") != LOOPBACK for p in svc.get("ports") or []):
        m.append("port")
    if any(
        v.get("type") == "bind" and (v.get("bind") or {}).get("selinux") not in ("z", "Z")
        for v in svc.get("volumes") or []
    ):
        m.append("selinux")
    if not image_tag_ok(svc.get("image") or ""):
        m.append("image-tag")
    if svc.get("container_name"):
        # A fixed name breaks a second stack (`-p test`) on the same host.
        m.append("container_name")
    return m


def main() -> int:
    try:
        cfg = json.load(sys.stdin)
        services = cfg["services"]
    except (ValueError, KeyError, TypeError) as exc:
        print(f"compose_check: cannot read the compose config from stdin ({type(exc).__name__})", file=sys.stderr)
        return 2
    bad = 0
    for name, svc in sorted(services.items()):
        m = findings(name, svc)
        print(name, "OK" if not m else "MISSING " + ",".join(m))
        bad += bool(m)
    print("services=%d bad=%d" % (len(services), bad))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
