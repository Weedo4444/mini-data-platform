# Task 1 – Release report (stage 5 Release / 6 Operate)

| | |
|---|---|
| Author | `devops-engineer`, 2026-11-24 |
| Branch | `task-1-simulator-postgres` (round 1: build 8b3920a, review 44b8eb6 = APPROVE, 0 blocking / 9 nits; round 2: fixes 8fca664, re-review a6d857e = APPROVE) |
| Scope | `postgres` + `simulator` services from `docker-compose.yml` |
| Verdict | **PASS** – the clean-start test passes with no manual steps; every AC that was run passed. **Round 2 (HEAD a6d857e): PASS** – see the last section |
| Stack state at handover | **RUNNING** in normal mode (`mini-data-platform` project) so the owner can inspect it |

## Environment
| Item | Value |
|---|---|
| Host OS | Fedora Linux 45 (Workstation), kernel 7.3.4-300.fc45.x86_64, SELinux enforcing (Fedora default). Docker CE daemon runs **without** SELinux support (`docker info` security options: seccomp, cgroupns; no `/etc/docker/daemon.json`), so bind-mount labels `:z`/`:Z` are not applied on this host – see R2.7 |
| Docker Engine | 29.10.0 (user in the `docker` group, no `sudo` needed) |
| Docker Compose | v5.8.0 |
| RAM | 31 GB total, ~21 GB available during the test |
| Images | `postgres:16.16-trixie` (PostgreSQL 16.16), `mini-data-platform-simulator` built from `python:3.11.18-slim-trixie` |
| Config | owner's repo `.env` (loaded by compose only, not read by the agent). Effective simulator config from its log: `mode=normal interval=1.0s purge_after=300s max_events=0 reset_data=false seed=None` |

Before the test the machine had no containers, volumes or networks of this project, so `down -v` deleted nothing of value.

## Commands run and key output (trimmed)
`PSQL "<sql>"` below means
`docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tA -c "<sql>"'`
(the variables expand inside the container, so no credentials appear on the host).

### 1. Clean start (AC19)
```
$ docker compose down -v && docker compose up -d --build        # 14:53:39 UTC
 Volume mini-data-platform_pg_data Created
 Network mini-data-platform_platform Created
 Container mini-data-platform-postgres-1 Healthy
 Container mini-data-platform-simulator-1 Started
real 0m14.456s

$ docker compose ps                                              # ~20 s after start
mini-data-platform-postgres-1    postgres:16.16-trixie          Up 17 seconds (healthy)   127.0.0.1:5432->5432/tcp
mini-data-platform-simulator-1   mini-data-platform-simulator   Up 6 seconds (healthy)
```

### 2. Postgres CDC readiness (AC1, AC2)
```
$ PSQL "SELECT name, setting FROM pg_settings WHERE name IN ('wal_level','max_replication_slots','max_wal_senders','max_slot_wal_keep_size','TimeZone')"
max_replication_slots|10
max_slot_wal_keep_size|1024        (MB)
max_wal_senders|10
TimeZone|UTC
wal_level|logical
$ PSQL "SELECT version()"   → PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1) on x86_64-pc-linux-gnu
```

### 3. Seed load and inferred schema (AC3–AC8, M5.1)
```
$ docker compose logs simulator | grep -iE 'loaded|created table'
created table customers (customer_id INTEGER, ..., is_active BOOLEAN, signup_ts TIMESTAMPTZ)
loaded 60 rows into customers
created table products (product_id INTEGER, ..., unit_price NUMERIC(10,2), weight_kg NUMERIC(10,3), stock_qty INTEGER, is_available BOOLEAN, created_ts TIMESTAMPTZ)
loaded 40 rows into products
created table orders (order_id INTEGER, ..., total_amount NUMERIC(10,2), status TEXT, ..., is_gift BOOLEAN, order_ts TIMESTAMPTZ, updated_ts TIMESTAMPTZ)
loaded 120 rows into orders

$ PSQL "<information_schema.columns query>"   (excerpt)
orders|order_id|integer|32|0|NO|YES|BY DEFAULT        ← identity, BY DEFAULT
orders|unit_price|numeric|10|2|NO|NO|
products|weight_kg|numeric|10|3|NO|NO|
customers|city|text|||YES|NO|                         ← the only nullable column
customers|signup_ts|timestamp with time zone|||NO|NO|
$ PSQL "<table_constraints + pg_constraint>"
customers_pkey, products_pkey, orders_pkey (PRIMARY KEY ×3)
orders_customer_id_fkey  FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
orders_product_id_fkey   FOREIGN KEY (product_id) REFERENCES products(product_id)
indexes: orders_customer_id_idx, orders_product_id_idx (+ 3 pkeys)
$ PSQL "SELECT relname, relreplident FROM pg_class WHERE relname IN ('customers','products','orders')"
customers|f   orders|f   products|f                      ← REPLICA IDENTITY FULL
$ PSQL "SELECT string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema='public'"
customers,orders,products          ;  git ls-files '*.sql'  → (empty)
$ PSQL "SELECT (SELECT count(*) FROM customers), (SELECT count(*) FROM products), (SELECT count(*) FROM customers WHERE city IS NULL), (SELECT count(*) FROM customers WHERE city='')"
60|40|3|0
```

### 4. Simulation over ~3.5 min in normal mode (AC9, AC10)
```
$ PSQL "SELECT now()::time(0), relname, n_tup_ins, n_tup_upd, n_tup_del FROM pg_stat_user_tables ORDER BY relname"
14:54:16|orders|128|8|1          customers|60|1|0     products|40|4|0
14:56:21|orders|170|69|5         customers|60|12|0    products|40|10|0
14:57:36|orders|196|104|8        customers|60|18|0    products|40|15|0
$ PSQL "SELECT max(order_id) FROM orders"   → 1128, 30 s later 1140
```
INSERT, UPDATE and DELETE counters all grow; customers/products are only updated, never inserted/deleted (AC7).

### 5. Business rules (AC11, AC12, AC13, AC21)
```
$ PSQL "<AC11 query: illegal status, total <> qty*price, updated_ts < order_ts, orphan FKs>"   → 0
$ PSQL "SELECT count(*) FROM products WHERE is_available <> (stock_qty>0)"                     → 0
$ docker compose logs simulator | grep -E 'PURGE|DELETE'
PURGE order 1006 (CANCELLED, cancelled 36053470s ago)
PURGE order 1018 (CANCELLED, cancelled 35670171s ago)
... 6 lines, all old seed cancellations (age ≫ 300 s); no other DELETE lines
$ docker compose logs simulator | grep -E '→ CANCELLED' | head -3
UPDATE order 1157 NEW → CANCELLED
UPDATE order 1156 NEW → CANCELLED
UPDATE order 1142 PAID → CANCELLED
$ PSQL "SELECT order_id, status FROM orders WHERE order_id=1157"   → 1157|CANCELLED (row still exists)
$ docker compose logs simulator | grep -oE '[A-Z]+ → [A-Z]+' | sort | uniq -c      (at 14:57:36)
      3 NEW → CANCELLED
     43 NEW → PAID
      1 PAID → CANCELLED
     32 PAID → SHIPPED
     25 SHIPPED → DELIVERED
```

### 6. Idempotent restart (AC14)
```
$ PSQL "SELECT max(order_id) FROM orders"            → 1171          (14:56:32)
$ docker compose restart simulator
$ docker compose logs --since 2026-11-24T14:56:30Z simulator     (event lines removed)
received SIGTERM, stopping after the current event
stopped
config: mode=normal interval=1.0s purge_after=300s max_events=0 reset_data=false ...
seed skipped for customers: table not empty
identity public.customers_customer_id_seq set to 60 (max customer_id=60)
seed skipped for products: table not empty
seed skipped for orders: table not empty
identity public.orders_order_id_seq set to 1171 (max order_id=1171)
simulation started
$ ... | grep -m1 'INSERT order'   → INSERT order 1172 customer=8 product=30 total=64.50    (1172 > 1171)
$ PSQL "SELECT (SELECT count(*) FROM customers), (SELECT count(*) FROM products)"   → 60|40
$ docker inspect -f 'restarts={{.RestartCount}} exit={{.State.ExitCode}}' mini-data-platform-simulator-1
restarts=0 exit=0
```
Note for the analyst: the spec's AC14 command `docker compose logs simulator --since 1m | grep -m1 'INSERT order'`
also matches INSERT lines from **before** the restart when the stack has been running for less than a minute
(I got `INSERT order 1156` that way). Use `--since <restart timestamp>` instead, as above.

### 7. Unit tests
```
$ python3 -m unittest discover -s simulator/tests -t .            # host, Python 3.15.2
Ran 46 tests in 0.074s   OK
$ tar --exclude=__pycache__ -cf - simulator data | docker run --rm -i --network none mini-data-platform-simulator \
    sh -c 'mkdir -p /tmp/t && cd /tmp/t && tar xf - && python -m unittest discover -s simulator/tests -t .'
Ran 46 tests in 0.096s   OK                                       # in the image, Python 3.11.18
```
(The tests are excluded from the image by `simulator/.dockerignore`, so they are streamed in; `data/` is needed
by `test_csvmodel.SeedDataPlanTest` – without it 5 tests error with a missing-file error, which is expected.)

### 8. Other checks
- AC20: `grep -rn "change-me\|password=" simulator/ --include=*.py` → no match; all 5 simulator variables in `simulator/config.py`.
- Errors in the simulator log: `grep -ciE 'error|traceback|warning'` → 0. Restart counts: postgres 0, simulator 0.
- Named volume `mini-data-platform_pg_data`, one network `mini-data-platform_platform`, port bound to `127.0.0.1` only.
- Makefile: `make -j4 -n clean-start` now prints `reset` (down -v) strictly before `up` (nit 8).

## Acceptance criteria
| AC | Result | Evidence |
|---|---|---|
| AC1 postgres healthy, pinned image | PASS | §1 `Up (healthy)`, `postgres:16.16-trixie` |
| AC2 wal_level / slots | PASS | §2 `logical`, slots 10, senders 10, keep size 1024 MB |
| AC3 seed 60/40/120 | PASS | §3 three `loaded` lines |
| AC4 dynamic DDL, no .sql | PASS | §3 |
| AC5 inferred types | PASS | §3 integer / numeric(10,2|3) / boolean / timestamptz / text |
| AC6 PKs (+ FKs, identity) | PASS | §3 3 PKs, 2 FKs + FK indexes, `order_id` identity BY DEFAULT |
| AC7 master counts stable | PASS | §3 / §6 `60|40` (also after restart) |
| AC8 NULLs as NULL | PASS | §3 `3` NULL cities, `0` empty strings |
| AC9 INSERT/UPDATE/DELETE | PASS | §4 ins 128→196, upd 8→104, del 1→8 in ~3.5 min |
| AC10 liveness | PASS | §4 max(order_id) 1128 → 1140 in 30 s |
| AC11 no illegal states | PASS | §5 `0` |
| AC12 purge only old CANCELLED | PASS | §5 6 PURGE lines, all old seed cancellations |
| AC13 cancel = UPDATE | PASS | §5 order 1157 still `CANCELLED` |
| AC14 idempotent restart | PASS | §6 `seed skipped` ×3, first new id 1172 > 1171 |
| AC15 RESET_DATA | NOT RUN (release) | covered by data-engineer evidence in `agent-log.md`; doc warning added (nit 5) |
| AC16 SIM_MAX_EVENTS | NOT RUN (release) | data-engineer evidence in `agent-log.md` |
| AC17 demo mode | NOT RUN (release) | reviewer saw the demo config line; data-engineer counted 300 events/60 s |
| AC18 overrides / invalid config | NOT RUN (release) | reviewer: `SIM_MODE=fast` → exit 2; (a) unit-tested |
| AC19 clean start | PASS | §1, no manual steps |
| AC20 env-only config | PASS | §8 |
| AC21 allowed transitions | PASS | §5 only the 5 allowed transitions |
| REPLICA IDENTITY FULL (M5.1) | PASS | §3 `f` ×3 |
| Unit tests | PASS | §7 46/46 on host and in image |

AC15–AC18 change the running container's settings (and AC15 drops the tables); they were skipped so the stack could be
handed over in normal mode. They are covered by earlier evidence from the data-engineer and the reviewer.

## Runbook
All commands run from the repo root. They need the `docker` group or `sudo` (see README prerequisites).

| What | Command |
|---|---|
| Start / rebuild | `make up` = `docker compose up -d --build` |
| Status / health | `make ps` = `docker compose ps` (both should show `(healthy)`) |
| Logs | `make logs SVC=simulator` = `docker compose logs -f simulator`; Postgres: `docker compose logs postgres`. Logs go to Docker's json-file driver (`docker inspect -f '{{.LogPath}}' mini-data-platform-simulator-1`) |
| SQL shell | `make psql`; one-off: `docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT ..."'` |
| Restart the simulator | `docker compose restart simulator` (seed is skipped, ids continue) |
| Stop, keep data | `make down` = `docker compose down` |
| Wipe all data of this project | `make reset` = `docker compose down -v` |
| Release / clean-start test | `make clean-start` (safe with `make -j`) |
| Demo mode (faster events) | `SIM_MODE=demo docker compose up -d --force-recreate simulator`; back to normal: `docker compose up -d --force-recreate simulator` |
| Reload the seed | `RESET_DATA=true docker compose up -d --force-recreate simulator`, wait for `RESET_DATA=true: dropped 3 tables` + 3× `loaded`, then **immediately** `docker compose up -d --force-recreate simulator` (see below) |

**Troubleshooting**
- **`RESET_DATA=true` sticks** (review nit 5): the value is stored in the container. Every automatic restart
  (`unless-stopped`, e.g. after Postgres restarts and the simulator exits 1, or after a host reboot) reloads the seed
  again until the container is recreated without it. Check with `docker compose exec simulator env | grep RESET_DATA`.
  Never put `RESET_DATA=true` in `.env`. Command-line `SIM_*` overrides also stay until the next recreate.
- **Simulator restart loop, exit code 2** (`docker inspect -f '{{.State.ExitCode}} {{.RestartCount}}' mini-data-platform-simulator-1`):
  invalid configuration or CSV contract (e.g. `SIM_MODE must be one of: demo, normal`). Restarting does not help –
  read the last log lines, fix `.env` / `data/*.csv`, then `docker compose up -d --force-recreate simulator`.
  If a CSV header changed while the tables already exist, the run currently fails with exit **1** (review nit 2) –
  use the reset procedure above.
- **Exit code 1**: Postgres not reachable for ~60 s. Check `docker compose ps postgres` and `docker compose logs postgres`;
  the simulator recovers by itself through the restart policy once Postgres is healthy.
- **SELinux (Fedora)**: `Permission denied` on `/data/*.csv` means a bind mount lost its `:z` label (e.g. in a
  modified compose file) or something mounted `./data` with the private `:Z`. Keep `./data:/data:ro,z` (shared
  label, Head of Data decision 2026-11-24; was `:Z` until then). `ls -Z data/` must show
  `container_file_t:s0` without a `:cNNN,cNNN` category pair – but only when the engine has SELinux enabled
  (Podman, or Docker with `"selinux-enabled": true`). With Docker CE defaults on Fedora (as on the release host) the
  label is not applied, `ls -Z data/` shows `user_home_t` and this error cannot occur. Check denials with
  `sudo ausearch -m avc -ts recent`.
- **`port is already allocated`**: another service uses 5432 – set `POSTGRES_HOST_PORT=55432` in `.env`.
- **`required variable POSTGRES_PASSWORD is missing`**: `.env` is missing – `cp .env.example .env` and set a password.
- **`permission denied ... docker.sock`**: add the user to the `docker` group (`sudo usermod -aG docker $USER`, log out/in) or use `sudo`.
- **Disk**: `max_slot_wal_keep_size=1024MB` limits WAL kept by an inactive replication slot (matters from Task 2).

## Known limitations / open items
- **Open orders accumulate** (product question for the Head of Data / analyst, see
  [task-1-review.md](task-1-review.md#recorded-not-blocking-open-orders-accumulate-specproduct-decision-not-a-code-bug)):
  new orders arrive faster (~21/min) than they complete (~11/min). Seen here too: `NEW` grew from 7 (seed) to 37 in
  ~4 min. Not a bug against the approved spec.
- **Review nits for the data-engineer** (not release-blocking): 1 guard-miss fallback, 2 exit code for schema drift,
  3 SIGTERM during connect back-off, 4 REPLICA IDENTITY DDL on every start (relevant once Debezium streams in Task 2),
  6 document `SIM_SEED` replay, 9 UTF-8 BOM. See [task-1-review.md](task-1-review.md).
- **Nit 7 (no scripted smoke test)**: still open. Proposal: `infra/smoke_test.sh` + `make test` with the queries from
  this report, exit non-zero on failure; to be added with Task 2 so it can also check Kafka Connect.
- **Spec AC14 command** uses `--since 1m`, which can match pre-restart lines (§6). Suggest `--since <timestamp>`.
- Fixed in this release (devops-owned nits): **nit 5** (README warning + `.env.example` comment for sticky
  `RESET_DATA`), **nit 8** (`clean-start` runs `reset` and `up` as sequential sub-makes).
- The Makefile does not yet have `test` and `topics` targets; they come with the smoke test and Kafka (Tasks 2–3).

---

## Release round 2 (2026-11-24)
Requested by the Head of Data after the post-review fixes: spec D7 (new event weights, oldest-first status change),
D8 (new AC14 command), AC22; code 8fca664 (D7 + review nit 4: REPLICA IDENTITY FULL only when not already FULL);
re-review round 2 APPROVE (a6d857e). Same host and tool versions as above; same rules (repo `.env` only loaded by
compose, `PSQL` as defined above). **Verdict: PASS.** The stack is left **RUNNING in normal mode**.

### R2.1 Clean start
```
$ docker compose down -v && docker compose up -d --build              # 15:23:38 UTC
 Volume mini-data-platform_pg_data Removed ... Container mini-data-platform-simulator-1 Started
$ docker compose ps                                                    # ~20 s later
postgres    postgres:16.16-trixie          Up 16 seconds (healthy)
simulator   mini-data-platform-simulator   Up 6 seconds (healthy)
$ docker compose logs simulator | grep -iE 'config:|loaded|replica identity'
config: mode=normal interval=1.0s purge_after=300s max_events=0 reset_data=false seed=None ...
loaded 60 rows into customers
set replica identity FULL for public.customers (was d)
loaded 40 rows into products
set replica identity FULL for public.products (was d)
loaded 120 rows into orders
set replica identity FULL for public.orders (was d)
$ PSQL "SHOW wal_level" → logical ; max_replication_slots → 10 ; relreplident → f ×3
$ PSQL "<customers, products, NULL cities, PK count>" → 60|40|3|3
```

### R2.2 Open-order backlog in normal mode (D7)
`PSQL "SELECT now()::time(0), NEW, PAID, SHIPPED, NEW+PAID+SHIPPED, age of oldest open order (s), all orders FROM orders"`
(the seed has 24 open orders, the oldest from 2025):
```
time      NEW PAID SHIPPED open oldest_open_s total
15:24:04    -    -    -     17   32573274     -     ← 10 s after the seed load, seed backlog still present
15:25:18    2    2    2      6         55   132     ← all 2025 seed orders already advanced
15:26:18    2    3    0      5         15   144
15:27:18    2    0    0      2          1   154
15:28:18    2    2    1      5         35   167
15:29:18    1    1    1      3         15   182
15:30:18    0    2    0      2          5   191
15:31:18    0    1    0      1          4   203
15:32:18    1    1    0      2          3   216
```
The backlog of 24 is cleared in under 2 min (faster than the ~6 min estimate) and stays flat at 1–6 open orders for
8 min while the table keeps growing (132 → 216). The oldest open order is always < 60 s old, so the oldest orders
are served first. The round-1 accumulation (NEW 7 → 37 in 4 min) is gone.

### R2.3 AC14 – new command from the spec (D8), run exactly as written
```
$ docker compose stop simulator
$ OLD_MAX=$(PSQL "SELECT max(order_id) FROM orders")      → 1233
$ T=$(date -u +%Y-%m-%dT%H:%M:%SZ)                         → 2026-11-24T15:32:27Z
$ docker compose start simulator ; sleep 30
$ PSQL "SELECT (SELECT count(*) FROM customers), (SELECT count(*) FROM products)"   → 60|40
$ docker compose logs simulator --since "$T" | grep -E 'seed skipped|INSERT order' | head -4
seed skipped for customers: table not empty
seed skipped for products: table not empty
seed skipped for orders: table not empty
INSERT order 1234 customer=52 product=15 total=34.90       ← 1234 > OLD_MAX 1233
$ docker compose logs simulator --since "$T" | grep 'replica identity'
replica identity already FULL for public.customers
replica identity already FULL for public.products
replica identity already FULL for public.orders              ← nit 4 fixed: no DDL on restart
```
Before the restart the log shows `received SIGTERM, stopping after the current event` → `stopped`; restart count 0.

### R2.4 Other ACs (at 15:33, ~9.5 min after the start)
```
$ PSQL "SELECT n_tup_ins, n_tup_upd, n_tup_del FROM pg_stat_user_tables WHERE relname='orders'"   → 242|351|18
$ PSQL "<AC11 query>"                                                                              → 0
$ docker compose logs simulator | grep -c PURGE   → 18 (8 old seed cancellations + 10 simulator cancellations)
  e.g. PURGE order 1118 (CANCELLED, cancelled 304s ago) ; ages < 300 s: 0 ; no other DELETE lines
$ docker compose logs simulator | grep -E '→ CANCELLED' | head -2
UPDATE order 1118 NEW → CANCELLED
UPDATE order 1119 NEW → CANCELLED
$ PSQL "SELECT order_id, status FROM orders WHERE order_id=1238"   → 1238|CANCELLED
$ docker compose logs simulator | grep -oE '[A-Z]+ → [A-Z]+' | sort | uniq -c
     23 NEW → CANCELLED
    106 NEW → PAID
     10 PAID → CANCELLED
    102 PAID → SHIPPED
    112 SHIPPED → DELIVERED
$ docker compose logs simulator | grep -ciE 'error|traceback|warning'   → 0
$ python3 -m unittest discover -s simulator/tests -t .   → Ran 53 tests OK (host 3.15.2); same in the image (3.11.18): Ran 53 tests OK
```

### R2.5 Acceptance criteria (round 2)
| AC | Result | Evidence |
|---|---|---|
| AC1 healthy, pinned | PASS | R2.1 |
| AC2 wal_level / slots | PASS | R2.1 |
| AC3 seed 60/40/120 | PASS | R2.1 |
| AC5, AC6, AC8 | PASS | R2.1 (unchanged code paths; PK count 3, NULL cities 3) |
| AC7 master counts | PASS | R2.1 / R2.3 `60|40` |
| AC9 INSERT/UPDATE/DELETE | PASS | R2.4 242/351/18 |
| AC10 liveness | PASS | R2.2 total orders 132 → 216 |
| AC11 no illegal states | PASS | R2.4 `0` |
| AC12 purge only old CANCELLED | PASS | R2.4 18 purges, none younger than 300 s |
| AC13 cancel = UPDATE | PASS | R2.4 order 1238 still `CANCELLED` |
| AC14 idempotent restart (D8 command) | PASS | R2.3 `seed skipped` ×3, first id 1234 > 1233 |
| REPLICA IDENTITY (nit 4) | PASS | R2.1 `(was d)` ×3 on first start; R2.3 `already FULL` ×3 after restart |
| AC15–AC18 | NOT RUN (release) | unchanged behaviour; earlier data-engineer / reviewer evidence |
| AC19 clean start | PASS | R2.1 |
| AC21 allowed transitions | PASS | R2.4 only the 5 allowed transitions |
| AC22 open orders bounded, oldest first (demo, 10 min) | PASS (data-engineer evidence) | not re-run here: at that time `./data` used the private `:Z` label, so a parallel `-p` stack would have relabelled it and could lock the running simulator out of the CSVs (resolved later by the switch to `:z`, see R2.7; R2.7 also shows that on this host Docker does not apply the labels at all, so the risk was theoretical here). Normal-mode evidence in R2.2 supports it (open ≤ 6, oldest open < 60 s) |
| Unit tests | PASS | R2.4 53/53 host and image |

### R2.6 Changes to "Known limitations"
- **Open orders accumulate**: resolved by D7 (R2.2).
- **Review nit 4** (REPLICA IDENTITY DDL on every start): fixed (R2.3).
- **Spec AC14 command**: fixed by D8; the new command works as written (R2.3).
- Still open: nit 7 (scripted smoke test, planned for Task 2) and the remaining data-engineer nits listed in the reviews.
- ~~Operational note: do not run a second copy of this compose file (`-p other`) on the same checkout while the main
  stack runs on Fedora – both bind-mount `./data` with a private `:Z` label, and the last one to relabel wins.~~
  **Resolved** by the switch to the shared label `:z` (R2.7): parallel stacks can now read `./data` at the same time.

### R2.7 Shared SELinux label `:z` for `./data` (Head of Data decision, 2026-11-24)
Change: `docker-compose.yml` simulator mount `./data:/data:ro,Z` → `./data:/data:ro,z` (shared label, so several
containers and parallel stacks can read the CSVs; CLAUDE.md allows `:z` if shared). README and this runbook updated.
```
$ docker compose config | grep -B2 -A4 'target: /data'
      - type: bind
        source: /home/weedo/Projects/mini-data-platform/data
        target: /data
        read_only: true
        bind:
          selinux: z
$ docker compose up -d --force-recreate simulator           # on the running stack, 15:44 UTC
$ docker compose ps  → postgres Up 20 minutes (healthy); simulator Up 6 seconds (healthy)
$ docker compose exec -T simulator ls -l /data
-rw-r--r--. 1 1000 1000  4779 Nov 24 14:09 customers.csv
-rw-r--r--. 1 1000 1000 10431 Nov 24 14:09 orders.csv
-rw-r--r--. 1 1000 1000  3232 Nov 24 14:09 products.csv
$ docker compose logs --since 2m simulator → seed skipped ×3, replica identity already FULL ×3, INSERT order 1404
$ docker inspect -f '{{range .Mounts}}{{.Destination}} mode={{.Mode}}{{end}}' mini-data-platform-simulator-1 → /data mode=ro,z
$ ls -Z data/            (identical before and after the recreate)
unconfined_u:object_r:user_home_t:s0 customers.csv     (orders.csv, products.csv the same)
```
**Finding:** the expected `container_file_t:s0` label did **not** appear, and the old `:Z` never applied
`container_file_t:s0:cX,cY` either. Cause: host SELinux is `Enforcing`, but the Docker CE 29.10.0 daemon runs
without SELinux support (`docker info --format '{{json .SecurityOptions}}'` → `["name=seccomp,profile=builtin","name=cgroupns"]`,
container `ProcessLabel`/`MountLabel` empty, no `/etc/docker/daemon.json`). Docker then ignores `z`/`Z`, and the
containers are not SELinux-confined, so the CSVs are readable whatever their label is. I did not change the daemon
configuration, because it is system-wide and outside this project; that is the owner's decision.

Proof of the label semantics with an SELinux-enabled engine (rootless Podman 6.2.0, a copy of `customers.csv` in a scratch dir, `busybox:1.37.0`; the image was removed afterwards):
```
:z, two containers one after another → both read it (61 lines); ls -Z → system_u:object_r:container_file_t:s0
:Z                                    → ls -Z → system_u:object_r:container_file_t:s0:c868,c933   (private MCS pair)
another container, plain :ro, on the :Z dir → wc: /data/customers.csv: Permission denied
```
So `:z` is the correct choice for a mount that several containers share. It becomes effective as soon as the engine
enforces SELinux (Podman, or Docker with `"selinux-enabled": true`). Result: **PASS** for the compose change and the
health of the recreated simulator. The `ls -Z` check is **not applicable** on this host (the daemon has no SELinux support).

