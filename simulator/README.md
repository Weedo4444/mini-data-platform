# Simulator (Task 1)

Python 3.11 service that turns the three seed CSVs in `DATA_DIR` into PostgreSQL tables and then keeps
simulating an online shop, so Debezium (Task 2) has INSERT / UPDATE / DELETE events to capture.
Spec: `docs/specs/task-1.md`. Design: `docs/adr/0001-task-1-source-db-and-simulator.md`.

## What it does
1. Validates the configuration (env only) and logs one `config: ...` line (never the password).
2. Reads all `*.csv` in `DATA_DIR`, infers column types (int -> decimal -> boolean -> timestamp -> text,
   spec M3), detects the PK (first column) and FKs (column named like another table's PK), and orders the
   tables parent first. A contract violation exits with code 2 before the DB is touched.
3. Connects to Postgres (retry 1, 2, 4, 8, 8 ... s for about 60 s, then exit code 1).
4. `RESET_DATA=true`: drops the tables (children first) and logs `RESET_DATA=true: dropped 3 tables`.
5. Per table, in one transaction: create it if missing (identity PK, NOT NULL by evidence, FKs + FK indexes),
   load the seed if the table is empty (`loaded N rows into <table>`) or skip it
   (`seed skipped for <table>: table not empty`), then `REPLICA IDENTITY FULL` and the identity reset (ADR 3.5).
   The replica identity is checked first (`pg_class.relreplident`): if it is already `f` the simulator logs
   `replica identity already FULL for public.<table>` and runs no ALTER (no ACCESS EXCLUSIVE lock while Debezium
   streams); otherwise it runs the ALTER and logs `set replica identity FULL for public.<table> (was d)`.
6. Main loop: one weighted event per tick, one transaction per event:

| Event | Weight | Log line |
|---|---|---|
| New order | 20 % | `INSERT order 1121 customer=5 product=7 total=99.00` |
| Status advance / cancel | 65 % | `UPDATE order 1110 PAID → SHIPPED` |
| Customer change | 6 % | `UPDATE customer 5 city=Berlin (was Munich)` or `UPDATE customer 5 is_active=false` |
| Product change | 6 % | `UPDATE product 7 unit_price=25.50 (was 24.99)` or `UPDATE product 7 stock_qty=0 is_available=false` |
| Purge old cancelled order | 3 % | `PURGE order 1043 (CANCELLED, cancelled 3456789s ago)` |

Weights are decision D7 (they replace D4's 35/46/8/8/3, which let the open-order pool grow by ~10 orders/min).

Status advance picks the order **oldest first** (D7): it selects the 5 oldest open orders
(`status IN ('NEW','PAID','SHIPPED') ORDER BY order_ts, order_id LIMIT 5`, constant `rules.OLDEST_OPEN_POOL = 5`)
and picks one of them uniformly with the seeded Python RNG (so `SIM_SEED` stays reproducible). If fewer than 5 are
open it picks among those. The new status follows the lifecycle probabilities, and the UPDATE keeps the guard
`WHERE order_id = <id> AND status = <old>`, all in one transaction. Why: an order needs ~2.63 advances on average,
so 20 % new orders need ~53 % of the ticks; 65 % advances (+ purge fallbacks) drain the pool, and oldest-first
means no open order waits forever.

Fallbacks: no open order -> new order; nothing old enough to purge -> status advance.
After `SIM_MAX_EVENTS` events it logs `reached SIM_MAX_EVENTS=<N>, simulation stopped` and stays idle (no exit).

## Environment variables
An empty value counts as "not set" (compose passes unset overrides as empty strings).

| Variable | Default | Meaning |
|---|---|---|
| `POSTGRES_HOST` | `postgres` | DB host |
| `POSTGRES_PORT` | `5432` | DB port |
| `POSTGRES_DB` | `shop` | database |
| `POSTGRES_USER` | required | DB user |
| `POSTGRES_PASSWORD` | required | DB password (never logged) |
| `DATA_DIR` | `/data` | folder with the seed CSVs (mounted read-only) |
| `RESET_DATA` | `false` | `true` = drop and reload the tables on start |
| `SIM_MODE` | `normal` | `normal` (1.0 s, purge after 300 s) or `demo` (0.2 s, purge after 60 s) |
| `SIM_INTERVAL_SEC` | mode default | seconds between ticks (> 0) |
| `SIM_PURGE_AFTER_SEC` | mode default | minimum age of a cancellation before it may be purged (>= 0) |
| `SIM_MAX_EVENTS` | `0` | `0` = unlimited, `N` = stop after N events and stay idle |
| `SIM_SEED` | random | integer seed for a reproducible event sequence |

## Exit codes, signals, health
- `0` stopped by SIGTERM/SIGINT (finishes the current event first), `1` DB unavailable or connection lost
  (the restart policy retries), `2` configuration or CSV contract error (fix the input; restarting will not help).
- Heartbeat: `/tmp/heartbeat` is touched at least every second, also while sleeping and while idle. Healthcheck
  (same in the Dockerfile and in compose):
  `["CMD", "python", "-c", "import os,sys,time; sys.exit(0 if time.time()-os.path.getmtime('/tmp/heartbeat')<30 else 1)"]`
  with `interval: 15s`, `timeout: 5s`, `retries: 3`, `start_period: 90s`.
- Runs as uid 10001 (`sim`).

## How to run
With the whole stack: `docker compose up -d --build simulator` and `docker compose logs -f simulator`.

Unit tests (stdlib `unittest`, no DB needed), from the repo root:
```
python3 -m unittest discover -s simulator/tests -t .
```
