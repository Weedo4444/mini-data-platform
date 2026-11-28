"""`make status` – one read-only health and freshness view of the whole platform (spec F7 + `## Data model` D2,
ADR 0006 section 3).

    COMPOSE="docker compose" BUCKET=lake python3 infra/status/status.py

Host side, standard library only, Python >= 3.9. It reads Docker state with the CLI and starts two short in-network
probe containers in parallel (never a stack service, `--no-deps`):
  K = infra/status/kafka_probe.py in the consumer image (Kafka watermarks, heartbeat timestamp, Connect states),
  L = infra/status/lake_probe.sh in the minio image (checkpoint offsets/commits, Delta commitInfo timestamp+operation).

"Stale" means data is waiting and nothing processes it, not "no new commit for N seconds" (D2): each pipeline line
combines a BACKLOG (unprocessed input upstream) with the PROGRESS AGE of its consumer. A quiet source is `OK idle`.

Exit code: 0 = every line OK; 1 = at least one DOWN or STALE; 2 = otherwise at least one UNKNOWN.
Privacy (D2 "Output grain"): names, states, offsets, lags, batch ids, versions, ages, UTC times and row counts only.
Never log text, row values, Connect `trace` or environment values (the container env holds secrets: only the three
threshold keys are kept and the rest is dropped at once).
"""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

HERE = Path(__file__).resolve().parent
COMPOSE = shlex.split(os.environ.get("COMPOSE", "docker compose"))
TABLES = ("customers", "products", "orders")
ONE_SHOTS = ("connect-init", "minio-init")
CONNECTOR = "shop-postgres-cdc"
HEARTBEAT = "__debezium-heartbeat.shop"
HEARTBEAT_MAX_AGE = 60.0
PROBE_TIMEOUT = 20.0
ENV_KEYS = ("SPARK_TRIGGER_INTERVAL_SEC", "GOLD_INTERVAL_SEC", "CDC_WAIT_SEC", "SIM_INTERVAL_SEC")
DML_RE = re.compile(r" (INSERT order|UPDATE order|UPDATE customer|UPDATE product|PURGE order) ")
GOLD_RE = re.compile(r"gold run status=(ok|skipped|failed)\b")
FACT_RE = re.compile(r"\bfact_orders:(\d+)\b")
SEVERITY = {"OK": 0, "UNKNOWN": 1, "STALE": 2, "DOWN": 3}


# ---- small helpers -------------------------------------------------------------------------------------------------

def run(args: List[str], stdin: Optional[bytes] = None, timeout: float = PROBE_TIMEOUT) -> Tuple[int, str]:
    try:
        p = subprocess.run(args, input=stdin, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=timeout)
    except (subprocess.TimeoutExpired, OSError):
        return 124, ""
    return p.returncode, p.stdout.decode("utf-8", "replace")


def parse_ts(value: str) -> Optional[float]:
    """Docker/RFC3339 timestamps with nanoseconds and Z or offset -> epoch seconds."""
    if not value or value.startswith("0001-"):
        return None
    m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?(Z|[+-]\d\d:\d\d)?", value)
    if not m:
        return None
    base = datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S")
    tz = m.group(3) or "Z"
    if tz == "Z":
        base = base.replace(tzinfo=timezone.utc)
    else:
        sign = 1 if tz[0] == "+" else -1
        base = base.replace(tzinfo=timezone.utc)
        base = datetime.fromtimestamp(base.timestamp() - sign * (int(tz[1:3]) * 3600 + int(tz[4:6]) * 60), timezone.utc)
    frac = float("0" + m.group(2)) if m.group(2) else 0.0
    return base.timestamp() + frac


def num(value: Optional[str]) -> Optional[int]:
    try:
        return int(value) if value not in (None, "") else None
    except ValueError:
        return None


def age_s(ts: Optional[float], now: float) -> Optional[int]:
    return None if ts is None else max(0, int(now - ts))


def utc(ts: Optional[float]) -> str:
    return "-" if ts is None else datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Line:
    def __init__(self, name: str, status: str, detail: str = "", word: str = "") -> None:
        self.name, self.status, self.detail, self.word = name, status, detail, word

    def render(self) -> str:
        verdict = f"{self.status} {self.word}".strip()
        return f"{self.name:<28} {verdict:<13} {self.detail}".rstrip()


# ---- Docker state --------------------------------------------------------------------------------------------------

def services() -> List[str]:
    rc, out = run(COMPOSE + ["config", "--services"])
    return [s for s in out.split() if s] if rc == 0 else []


def containers() -> Dict[str, Dict[str, Any]]:
    """Service -> {state, health, exit, id} for the project's NON-one-off containers (the probes are one-offs)."""
    rc, out = run(COMPOSE + ["ps", "-a", "--format", "json"])
    if rc != 0:
        return {}
    out = out.strip()
    rows: List[Dict[str, Any]] = []
    if out.startswith("["):
        rows = json.loads(out)
    else:  # NDJSON (Compose >= 2.21)
        rows = [json.loads(line) for line in out.splitlines() if line.strip()]
    result: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        if "com.docker.compose.oneoff=True" in str(r.get("Labels", "")):
            continue
        result[r.get("Service", "")] = {"state": r.get("State", ""), "health": r.get("Health", ""),
                                        "exit": r.get("ExitCode"), "id": r.get("ID", "")}
    return result


def inspect(ids: List[str]) -> Dict[str, Dict[str, Any]]:
    """Container id prefix -> restart count, OOM flag, start time and the threshold env keys ONLY."""
    if not ids:
        return {}
    rc, out = run(["docker", "inspect"] + ids)
    if rc != 0:
        return {}
    info: Dict[str, Dict[str, Any]] = {}
    for c in json.loads(out):
        env: Dict[str, str] = {}
        for item in (c.get("Config") or {}).get("Env") or []:
            key, _, value = item.partition("=")
            if key in ENV_KEYS:  # everything else (passwords, keys) is dropped here and never stored
                env[key] = value
        state = c.get("State") or {}
        info[c.get("Id", "")[:12]] = {
            "restarts": c.get("RestartCount", 0),
            "oom": bool(state.get("OOMKilled")),
            "started": parse_ts(state.get("StartedAt", "")),
            "env": env,
        }
    return info


def env_float(info: Dict[str, Any], key: str, default: float) -> float:
    try:
        value = float((info.get("env") or {}).get(key) or default)
        return value if value > 0 else default
    except ValueError:
        return default


def log_lines(service: str, tail: int, since: Optional[str] = None) -> List[Tuple[Optional[float], str]]:
    """(docker timestamp, line) of a service's log; the text is only matched against the D2 tokens, never printed."""
    args = COMPOSE + ["logs", "--timestamps", "--no-log-prefix", "--tail", str(tail)]
    if since:
        args += ["--since", since]
    rc, out = run(args + [service])
    if rc != 0:
        return []
    result = []
    for line in out.splitlines():
        ts, _, rest = line.partition(" ")
        result.append((parse_ts(ts), rest))
    return result


# ---- probes --------------------------------------------------------------------------------------------------------

def probe_kafka(skip_kafka: bool) -> Optional[Dict[str, Any]]:
    script = (HERE / "kafka_probe.py").read_bytes()
    args = COMPOSE + ["run", "--rm", "--no-deps", "-T"]
    if skip_kafka:
        args += ["-e", "STATUS_SKIP_KAFKA=1"]
    rc, out = run(args + ["--entrypoint", "python", "consumer", "-"], stdin=script)
    try:
        return json.loads(out.strip().splitlines()[-1]) if rc == 0 and out.strip() else None
    except (ValueError, IndexError):
        return None


def probe_lake() -> Optional[Dict[str, str]]:
    script = (HERE / "lake_probe.sh").read_bytes()
    args = COMPOSE + ["run", "--rm", "--no-deps", "-T"]
    bucket = os.environ.get("BUCKET", "").strip()
    if bucket:
        args += ["-e", f"S3_BUCKET={bucket}"]
    rc, out = run(args + ["--entrypoint", "sh", "minio-init", "-s"], stdin=script)
    kv = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    return kv if kv.get("done") == "1" else None


def probes(want_k: bool, skip_kafka: bool, want_l: bool) -> Tuple[Optional[dict], Optional[dict]]:
    """K and L run in parallel (each is a container start of ~1 s)."""
    res: Dict[str, Any] = {}
    threads = []
    if want_k:
        threads.append(threading.Thread(target=lambda: res.__setitem__("k", probe_kafka(skip_kafka))))
    if want_l:
        threads.append(threading.Thread(target=lambda: res.__setitem__("l", probe_lake())))
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return res.get("k"), res.get("l")


# ---- verdicts ------------------------------------------------------------------------------------------------------

def service_lines(svcs: List[str], cons: Dict[str, Dict[str, Any]], info: Dict[str, Dict[str, Any]],
                  now: float) -> List[Line]:
    lines = []
    for svc in svcs:
        c = cons.get(svc)
        if c is None:
            lines.append(Line(svc, "DOWN", "missing (no container)"))
            continue
        i = info.get(c["id"][:12], {})
        if svc in ONE_SHOTS:
            if c["state"] == "exited" and c["exit"] == 0:
                lines.append(Line(svc, "OK", "exit 0"))
            elif c["state"] == "running":
                started = i.get("started")
                limit = env_float(i, "CDC_WAIT_SEC", 300.0)
                running_for = age_s(started, now)
                if running_for is not None and running_for <= limit:
                    lines.append(Line(svc, "UNKNOWN", f"running {running_for}s (limit {int(limit)}s)"))
                else:
                    lines.append(Line(svc, "DOWN", f"still running after {running_for}s"))
            else:
                lines.append(Line(svc, "DOWN", f"{c['state']} exit {c['exit']}"))
            continue
        extra = f"restarts={i.get('restarts', '?')} oom={str(i.get('oom', False)).lower()}"
        state, health = c["state"], c["health"]
        if state == "running" and health in ("healthy", ""):
            status, desc = "OK", f"running {health or 'no-healthcheck'}"
        elif state == "running" and health == "starting":
            status, desc = "UNKNOWN", "running starting"
        else:
            status, desc = "DOWN", f"{state} {health}".strip()
        if svc == "simulator" and state == "running":
            desc += " activity=" + simulator_activity(i, now)
        lines.append(Line(svc, status, f"{desc} {extra}"))
    return lines


def simulator_activity(i: Dict[str, Any], now: float) -> str:
    interval = env_float(i, "SIM_INTERVAL_SEC", 1.0)
    limit = max(30.0, 10 * interval)
    newest = None
    for ts, text in log_lines("simulator", 400):
        if ts is not None and DML_RE.search(text):
            newest = ts if newest is None else max(newest, ts)
    if newest is not None and now - newest <= limit:
        return "active"
    started = i.get("started")
    since = utc(started) if started else None
    if since and any("reached SIM_MAX_EVENTS" in text for _, text in log_lines("simulator", 400, since)):
        return "idle (SIM_MAX_EVENTS reached)"
    return "idle"


def running(cons: Dict[str, Dict[str, Any]], svc: str) -> bool:
    return (cons.get(svc) or {}).get("state") == "running"


def starting(cons: Dict[str, Dict[str, Any]], svc: str) -> bool:
    return (cons.get(svc) or {}).get("health") == "starting"


def cdc_lines(k: Optional[dict], cons: Dict[str, Dict[str, Any]], now: float) -> List[Line]:
    if not running(cons, "kafka"):
        return [Line(f"connector {CONNECTOR}", "DOWN", "(kafka not running)"),
                Line("cdc heartbeat", "DOWN", "(kafka not running)")]
    if k is None:
        return [Line(f"connector {CONNECTOR}", "UNKNOWN", "probe failed"), Line("cdc heartbeat", "UNKNOWN", "probe failed")]
    con = k.get("connect") or {}
    cstate, tasks, code = con.get("connector"), con.get("tasks") or [], con.get("http")
    detail = f"connector={cstate or '-'} " + " ".join(f"task{n}={s}" for n, s in enumerate(tasks))
    if code == 404:
        cl = Line(f"connector {CONNECTOR}", "DOWN", "not registered (HTTP 404)")
    elif code in (0, None) or not isinstance(code, int) or code >= 300:
        cl = Line(f"connector {CONNECTOR}", "UNKNOWN", f"Connect REST not reachable (HTTP {code})")
    else:
        states = [cstate] + tasks
        if any(s in ("FAILED", "PAUSED") for s in states):
            cl = Line(f"connector {CONNECTOR}", "DOWN", detail)
        elif cstate == "RUNNING" and tasks and all(s == "RUNNING" for s in tasks):
            cl = Line(f"connector {CONNECTOR}", "OK", detail)
        else:
            cl = Line(f"connector {CONNECTOR}", "UNKNOWN", detail.strip() or "no tasks")
    hb = k.get("heartbeat") or {}
    ts_ms = hb.get("ts_ms")
    if not ts_ms:
        hl = Line("cdc heartbeat", "UNKNOWN", "no record")
    else:
        age = age_s(ts_ms / 1000.0, now)
        d = f"age={age}s last={utc(ts_ms / 1000.0)} offset={((k.get('topics') or {}).get(HEARTBEAT) or 0) - 1}"
        if age is not None and age <= HEARTBEAT_MAX_AGE:
            hl = Line("cdc heartbeat", "OK", d)
        elif cl.status == "OK":
            hl = Line("cdc heartbeat", "STALE", d)
        else:
            hl = Line("cdc heartbeat", "DOWN", d + " (connector not running)")
    return [cl, hl]


def lake_eval(k: Optional[dict], lk: Optional[Dict[str, str]], cons: Dict[str, Dict[str, Any]],
              t_lake: float, now: float) -> Dict[str, Tuple[str, str, str, Optional[str]]]:
    """name -> (status, word, detail, progress position). Position = the batch id, compared by the re-sample."""
    out: Dict[str, Tuple[str, str, str, Optional[str]]] = {}
    spark_up = running(cons, "spark")
    queries = [(f"changes_{t}", t) for t in TABLES] + [("order_flow_1m", None)]
    for q, t in queries:
        name = f"bronze/{t}" if t else "gold/agg_order_flow_1m"
        if not spark_up:
            out[name] = ("DOWN", "", "(spark not running)", None)
            continue
        if not running(cons, "minio"):
            out[name] = ("DOWN", "", "(minio not running)", None)
            continue
        if t and not running(cons, "kafka"):
            out[name] = ("DOWN", "", "(kafka not running)", None)
            continue
        if lk is None or (t and k is None):
            out[name] = ("UNKNOWN", "", "probe failed", None)
            continue
        batch = lk.get(f"q.{q}.batch") or None
        bts = num(lk.get(f"q.{q}.batch_ts_ms"))
        progress = bts / 1000.0 if bts else None
        age = age_s(progress, now)
        if t:
            high = ((k or {}).get("topics") or {}).get(f"shop.public.{t}")
            if high is None:
                out[name] = ("UNKNOWN", "", "topic watermark not readable", batch)
                continue
            pos = num(lk.get(f"q.{q}.offset"))
            if batch is None or pos is None:
                if starting(cons, "spark"):
                    out[name] = ("UNKNOWN", "", "no checkpoint yet (spark starting)", None)
                elif high > 0:
                    out[name] = ("STALE", "", f"no checkpoint yet, {high} records waiting", None)
                else:
                    out[name] = ("OK", "idle", "no data yet", None)
                continue
            backlog = max(0, high - pos)
            backlog_txt = f"lag={backlog}"
        else:
            data_ms = num(lk.get("t.bronze/orders.data_ts_ms"))
            if batch is None:
                out[name] = (("UNKNOWN", "", "no checkpoint yet (spark starting)", None) if starting(cons, "spark")
                             else ("STALE" if data_ms else "OK", "" if data_ms else "idle", "no checkpoint yet", None))
                continue
            backlog = 1 if (data_ms and bts and data_ms > bts) else 0
            backlog_txt = f"backlog={'yes' if backlog else 'no'}"
        in_flight = "false" if lk.get(f"q.{q}.committed") == "1" else "true"
        detail = f"{backlog_txt} batch={batch} in_flight={in_flight} progress_age={age}s"
        if backlog == 0:
            status, word = "OK", ("idle" if (age is None or age > t_lake) else "flowing")
        elif age is not None and age <= t_lake:
            status, word = "OK", "flowing"
        else:
            status, word = "STALE", ""
        out[name] = (status, word, detail, batch)
    return out


def delta_detail(lk: Optional[Dict[str, str]], table: str, now: float) -> str:
    if not lk:
        return ""
    v = lk.get(f"t.{table}.version")
    ts = num(lk.get(f"t.{table}.ts_ms"))
    if not v:
        return " delta=none"
    return f" delta_version={v} commit_age={age_s(ts / 1000.0, now) if ts else '-'}s"


def gold_line(lk: Optional[Dict[str, str]], cons: Dict[str, Dict[str, Any]], info: Dict[str, Dict[str, Any]],
              now: float) -> Line:
    name = "gold (batch)"
    if not running(cons, "gold"):
        return Line(name, "DOWN", "(gold not running)")
    i = info.get((cons.get("gold") or {}).get("id", "")[:12], {})
    t_gold = 2 * env_float(i, "GOLD_INTERVAL_SEC", 300.0) + 60
    outcome, fact = "-", "-"
    for _, text in log_lines("gold", 50):
        m = GOLD_RE.search(text)
        if m:
            outcome = m.group(1)
            f = FACT_RE.search(text) if outcome == "ok" else None
            if f:
                fact = f.group(1)
    extra = f"last={outcome} fact_orders={fact}"
    if not running(cons, "minio"):
        return Line(name, "DOWN", "(minio not running) " + extra)
    if lk is None:
        return Line(name, "UNKNOWN", "probe failed " + extra)
    w = num(lk.get("t.gold/agg_daily_sales.write_ts_ms"))
    if not w:
        up = age_s(i.get("started"), now)
        if up is not None and up <= t_gold:
            return Line(name, "UNKNOWN", f"waiting for first run (up {up}s) " + extra)
        return Line(name, "STALE", "no gold run written " + extra)
    age = age_s(w / 1000.0, now)
    detail = f"age={age}s last_write={utc(w / 1000.0)} threshold={int(t_gold)}s {extra}"
    return Line(name, "OK" if age is not None and age <= t_gold else "STALE", detail)


# ---- main ----------------------------------------------------------------------------------------------------------

def main() -> int:
    svcs = services()
    cons = containers()
    if not svcs and not cons:
        print("status: no compose project found (is the stack up? COMPOSE set right?)", file=sys.stderr)
        return 1
    info = inspect([c["id"] for c in cons.values() if c.get("id")])
    spark_info = info.get((cons.get("spark") or {}).get("id", "")[:12], {})
    trigger = env_float(spark_info, "SPARK_TRIGGER_INTERVAL_SEC", 10.0)
    t_lake = max(60.0, 6 * trigger)

    want_k = running(cons, "connect") or running(cons, "kafka")
    want_l = running(cons, "minio")
    k, lk = probes(want_k, not running(cons, "kafka"), want_l)
    now = time.time()

    lines = service_lines(svcs or sorted(cons), cons, info, now)
    lines += cdc_lines(k, cons, now)
    lake = lake_eval(k, lk, cons, t_lake, now)

    # Confirmation re-sample (D2): a quiet period that just ended shows an old progress age for up to one trigger.
    suspects = [n for n, v in lake.items() if v[0] == "STALE" and v[3] is not None]
    if suspects:
        time.sleep(trigger + 5)
        need_k = any(n.startswith("bronze/") for n in suspects)
        k2, lk2 = probes(need_k, not running(cons, "kafka"), True)
        now2 = time.time()
        lake2 = lake_eval(k2 if need_k else k, lk2, cons, t_lake, now2)
        for n in suspects:
            first, second = lake[n], lake2.get(n)
            if second is None or second[3] != first[3]:
                lake[n] = second if second and second[0] != "STALE" else ("OK", "flowing", (second or first)[2], None)
            # unchanged batch id: STALE confirmed (keep the first sample's detail)
        if lk2:
            lk, now = lk2, now2

    for t in TABLES:
        st, word, detail, _ = lake[f"bronze/{t}"]
        lines.append(Line(f"bronze/{t}", st, detail + delta_detail(lk, f"bronze/{t}", now), word))
        lines.append(Line(f"silver/{t}", st, detail + delta_detail(lk, f"silver/{t}", now), word))
    st, word, detail, _ = lake["gold/agg_order_flow_1m"]
    lines.append(Line("gold/agg_order_flow_1m", st, detail, word))
    lines.append(gold_line(lk, cons, info, now))

    for line in lines:
        print(line.render())
    worst = max((SEVERITY[ln.status] for ln in lines), default=0)
    overall = [s for s, v in SEVERITY.items() if v == worst][0]
    not_ok = ",".join(ln.name.replace(" ", "_") for ln in lines if ln.status != "OK")
    print(f"status={overall} not_ok={not_ok} checked_at={utc(now)}")
    if any(ln.status in ("DOWN", "STALE") for ln in lines):
        return 1
    return 2 if any(ln.status == "UNKNOWN" for ln in lines) else 0


if __name__ == "__main__":
    sys.exit(main())
