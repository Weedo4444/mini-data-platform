# ADR 0001: Task 1 – PostgreSQL source database and Python simulator (runtime, DB settings, DDL rules, DB interaction)

- Status: accepted (pending Head of Data approval after Design)
- Date: 2026-11-24
- Task: 1
- Author: data-architect (agent), approved by: <human>

## Verdict

**APPROVED WITH SPEC FIXES.** The spec (`docs/specs/task-1.md`, blocks 1–5, D1–D6) and the data model (M1–M10) fit
the platform. Build may start once the `analyst` has made the wording fixes F1–F4 in section 7. They follow directly
from the decisions below and add no new requirements. The `data-modeler` does not need to change anything. Where
M4.3 and this ADR differ in detail (the `setval` recipe), this ADR is binding.

Decisions in this ADR:

| # | Topic | Section |
|---|---|---|
| 1 | Simulator runtime: base image, driver, dependencies, configuration | 1 |
| 2 | PostgreSQL service: image, CDC-ready settings, healthcheck, volume, port, secrets | 2 |
| 3 | DB interaction pattern: startup wait, idempotent schema, transactions, RESET_DATA, identity reset, shutdown, liveness | 3 |
| 4 | Rulings on modeler items A1–A7 | 4 |
| 5 | Rulings on analyst issues I1–I7 | 5 |

## Context

Task 1 (`docs/TASKS.md`): "Python script that reads three CSV files, creates PostgreSQL tables dynamically and inserts
data into PostgreSQL" + "Updated docker-compose.yml with PostgreSQL". The course diagram has the business system feed
PostgreSQL, and Debezium captures from it (Task 2). So Task 1 is the **source system of the whole CDC chain**.
Anything we get wrong here, such as the WAL level, replica identity, key generation or type mapping, becomes a schema
or key problem in Kafka, Schema Registry and Delta later. Those are the expensive mistakes this ADR is meant to prevent.

Constraints:
- `CLAUDE.md` baseline: `postgres:16`, Python 3.11, every tag pinned (no `:latest`), no bitnami, config only from env,
  every service has a healthcheck, `restart: unless-stopped`, named volume for state, an SELinux label on bind mounts (Fedora;
  `:z` shared / `:Z` private, see Amendment 2026-11-24), no `version:` key.
- Laptop resources: the full stack later needs 6–8 GB. Postgres and the simulator must stay small (under 300 MB RAM
  together).
- Course reference `reference/debezium-tutorial.md` runs Postgres with
  `-c wal_level=logical -c max_wal_senders=10 -c max_replication_slots=10` and a `pg_isready` healthcheck. We follow
  the lecturer's approach, with the two fixes noted below (healthcheck over TCP, WAL retention cap).
- Spec decisions: TIMESTAMPTZ/UTC (D2), seed skipped if the table has rows + `RESET_DATA` (D3), cancellation is an
  UPDATE + time-based purge DELETE (D4), `SIM_MODE` / `SIM_INTERVAL_SEC` / `SIM_MAX_EVENTS` (D5), schema `public` (D6).

## Options

### O1. Postgres driver
1. **psycopg 3 (`psycopg[binary]`)**. Pros: the actively developed line of the project. `psycopg.sql.Identifier` /
   `sql.SQL` compose identifiers safely, which the dynamic DDL in M3 requires. Native adaptation of `Decimal` →
   `numeric` and aware `datetime` → `timestamptz`. `with conn.transaction()` blocks give explicit per-event
   transactions. The binary wheel bundles libpq, so the slim image needs no `apt-get`. Cons: slightly different API
   from psycopg2 tutorials.
2. **psycopg2-binary**. Pros: many tutorials use it. Cons: maintenance-only line. Identifier composition exists
   (`psycopg2.sql`), but there is no transaction context manager with the same semantics. Nothing in it is better for us.
3. **SQLAlchemy + driver**. Pros: reflection, ORM. Cons: an extra large dependency for a ~300-line script. Dynamic DDL
   through SQLAlchemy Core types hides the exact PG types that AC5 checks.

### O2. Simulator base image
1. **`python:3.11.18-slim-trixie`** (official, Debian 13). Pros: small (~45 MB compressed), glibc, so the manylinux
   psycopg wheel works. Same Debian release as the chosen Postgres image. Cons: none relevant.
2. `python:3.11.18-alpine`. Cons: musl. Wheels exist, but this is a different libc from every other service, which
   makes debugging harder. No real size gain.
3. `python:3.11.18-slim-bookworm`. Valid fallback (Debian 12) if trixie causes problems.

### O3. Postgres image variant
1. **`postgres:16.16-trixie`**. Pros: newest 16.x patch (verified). The Debian variant ships `pgoutput` (built in) and
   the full locale set. The OS suffix pins the base, so a rebuild cannot silently switch Debian release. Cons: ~150 MB.
2. `postgres:16.16-alpine`. Pros: smaller. Cons: musl locale/collation differences. The lecturer uses `15-alpine`, but
   CLAUDE.md mandates 16. There is no CDC benefit, so we prefer Debian for identical behaviour with typical servers.
3. `postgres:16.16` (no suffix). Rejected: the suffix-less tag moves between Debian releases (it moved from bookworm to
   trixie), so it is not fully reproducible.

### O4. Business CHECK constraints in the DB (A5)
1. **None in Task 1. The simulator enforces Q4–Q12, and AC11/AC12/AC21 verify them.** Pros: the DDL stays 100 %
   generic (the KPI "no hand-written DDL"). Cons: no defence in depth against a buggy simulator.
2. An explicit constraint list in simulator config. Pros: defence in depth. Cons: per-table hand-written rules weaken
   the main proof of Task 1. The only writer is the simulator, and the ACs already catch violations.

### O5. Where CDC prerequisites are set
1. **Server settings in the compose `command:` (like the lecturer), table-level settings (`REPLICA IDENTITY FULL`) by
   the simulator after `CREATE TABLE`.** Pros: no init SQL files (AC4), visible in one place, and in place before
   Task 2. Cons: the simulator has to know one CDC detail.
2. A custom `postgresql.conf` / init scripts. Cons: more files and a bind mount. `docker-entrypoint-initdb.d` runs only
   on the first init, so it cannot self-heal an existing volume.

## Decision

### 1. Simulator runtime

| Item | Decision |
|---|---|
| Base image | `python:3.11.18-slim-trixie` |
| Driver | `psycopg[binary]==3.3.9` (psycopg 3). `psycopg2` and SQLAlchemy are **not** used |
| `simulator/requirements.txt` (exact pins) | `psycopg==3.3.9`, `psycopg-binary==3.3.9`, `typing-extensions==4.16.0` (psycopg declares `typing-extensions>=4.6` for Python < 3.13, so we pin it too for a reproducible install) |
| Other libraries | none. Stdlib only: `csv`, `decimal`, `datetime`, `random`, `logging`, `os`, `signal`, `time`, `re`. No `python-dotenv`: compose injects the env, and the code never reads `.env` files |
| Install | `pip install --no-cache-dir -r requirements.txt` in the Dockerfile, with `PIP_DISABLE_PIP_VERSION_CHECK=1` |
| Process | `ENV PYTHONUNBUFFERED=1` (log lines reach `docker compose logs` at once, which AC3/AC12/AC17 rely on). Exec-form `CMD ["python", "-m", "simulator"]` (or `main.py`), so Python is PID 1 and receives SIGTERM. Runs as a non-root user (`useradd -u 10001 sim`) |
| Configuration | **Only** `os.environ`, parsed and validated once at startup into a frozen dataclass. Defaults and validation exactly as in the spec env table. Fail fast with exit code 2 and a message naming the variable. `POSTGRES_USER` / `POSTGRES_PASSWORD` are required, with no defaults in code. The password is never logged (the `config:` line leaves it out) |
| Data | bind mount `./data:/data:ro,z` (read-only; shared SELinux label `:z`, see Amendment 2026-11-24) |
| Timezone | connection option `options="-c timezone=UTC"` in `psycopg.connect(...)` (M3). Python-side timestamps are always aware (`tzinfo=timezone.utc`) |

### 2. PostgreSQL service

| Item | Decision |
|---|---|
| Image | `postgres:16.16-trixie` |
| Server settings (compose `command:`) | `postgres -c wal_level=logical -c max_wal_senders=10 -c max_replication_slots=10 -c max_slot_wal_keep_size=1024MB -c timezone=UTC` |
| Why these values | `wal_level=logical` is needed by Debezium `pgoutput` (Task 2), and setting it now saves a restart and keeps AC2. `max_wal_senders` / `max_replication_slots` = 10, as in the lecturer's tutorial and equal to the PG 16 defaults. We need 1 slot (+1 spare for a re-registered connector); 10 costs only a few KB of shared memory. **`max_slot_wal_keep_size=1024MB` is our addition:** if the Debezium connector is stopped for a long time, its inactive slot would otherwise keep WAL forever (the PG 16 default is `-1` = unlimited) and fill the laptop disk. At ~60 DML/min the 1 GB cap is days of WAL. The cost: if the cap is hit, the slot is invalidated and Task 2 must re-snapshot (runbook item for Task 6). `timezone=UTC` makes `psql` output and `now()` UTC for every client, not only for the simulator |
| Credentials | from `.env` via compose interpolation: `POSTGRES_USER: ${POSTGRES_USER:?set in .env}`, `POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:?set in .env}`, `POSTGRES_DB: ${POSTGRES_DB:-shop}`. `:?` makes `docker compose up` fail loudly if `.env` is missing, instead of starting with an empty password. `.env.example` keeps the placeholders only |
| Healthcheck | `test: ["CMD-SHELL", "pg_isready -h 127.0.0.1 -p 5432 -U \"$${POSTGRES_USER}\" -d \"$${POSTGRES_DB}\""]`, `interval: 5s`, `timeout: 5s`, `retries: 12`, `start_period: 30s`. **`-h 127.0.0.1` is mandatory:** on the first start the official entrypoint runs a temporary init server with `listen_addresses=''` (socket only). A socket-based `pg_isready`, as in the lecturer's tutorial, can report healthy during init, just before that server restarts. Over TCP it only reports healthy once the real server is up |
| Volume | named volume `pg_data` → `/var/lib/postgresql/data` (correct `PGDATA` for the 16.x image; note that 18+ moved it to `/var/lib/postgresql`, so this path is **not** valid for a future major upgrade) |
| Port | `"127.0.0.1:${POSTGRES_HOST_PORT:-5432}:5432"`. Host access for debugging only, bound to loopback so the DB is not exposed on the LAN. Containers use `postgres:5432` on the project network |
| Restart / stop | `restart: unless-stopped`. The image's `STOPSIGNAL SIGINT` (fast shutdown) is kept. Compose `stop_grace_period: 30s` is optional |
| Network | the single project network (CLAUDE.md). No `container_name` (it is not needed and blocks parallel stacks) |
| DB user for CDC | Task 1 uses the `POSTGRES_USER` superuser created by the image. A dedicated replication role for Debezium is **proposed for Task 2** (that ADR decides). Note: with the superuser, Debezium can create the publication itself |

### 3. Simulator ↔ DB interaction pattern

**3.1 Startup wait.** Compose `depends_on: postgres: condition: service_healthy` **and** an in-code retry. Compose
ordering does not cover a later Postgres restart. Retry loop: `psycopg.connect(..., connect_timeout=5)`, exponential
backoff 1 s, 2 s, 4 s, 8 s, then 8 s steps until about 60 s have passed. Each attempt is logged at INFO, and the final
failure at ERROR, then `exit(1)` so `restart: unless-stopped` retries (spec block 2, step 1).

**3.2 Connection and transactions.** One connection per process, opened with `autocommit=True`. Every unit of work
runs inside an explicit `with conn.transaction():` block (the pattern the psycopg 3 docs recommend). A block commits on
exit and rolls back on exception. The rules:
- **One simulated event = one transaction = one commit**, so each event becomes its own Debezium transaction and its
  own CDC event(s). A "select random open order, then UPDATE" event runs its SELECT and its UPDATE in the same block.
- Status UPDATE uses the guard `… WHERE order_id = %s AND status = %s` (M5.2). `rowcount == 0` → log a WARNING and
  count the event as skipped (single writer, so it should never happen).
- Purge is one statement, with the age rule in SQL (Q10):
  `DELETE FROM orders WHERE order_id = (SELECT order_id FROM orders WHERE status = 'CANCELLED' AND updated_ts < now() - make_interval(secs => %s) ORDER BY updated_ts, order_id LIMIT 1) RETURNING order_id, updated_ts`.
  No row returned → fall back to a status advance (spec).
- New order: `INSERT … (customer_id, product_id, …) VALUES (…) RETURNING order_id`, **without** `order_id` (identity,
  A1). `order_ts = updated_ts = now()` in SQL (DB clock). `total_amount` is computed in Python as
  `(Decimal(q) * unit_price).quantize(Decimal("0.01"), ROUND_HALF_UP)`. `unit_price` is read in the same transaction.
- All values are passed as **query parameters** (`%s`). Table and column names are composed only with
  `psycopg.sql.Identifier` (identifier regex check from M3 first). DDL that cannot take parameters is built only from
  `sql.SQL` + `sql.Identifier`. Never f-strings or `%` formatting into SQL.
- Seed load: `cursor.executemany(INSERT …)` in the table's creation transaction. 220 rows is trivial, so `COPY` is not
  needed. `COPY` is allowed if the engineer prefers it.
- **Loss of the connection during the loop** (`psycopg.OperationalError`): log an ERROR and `exit(1)`. The container
  restarts and goes through the idempotent startup again (3.3), where the seed is skipped. We do not add an in-loop
  reconnect: the restart path is simpler and is tested by AC14 anyway. The `SIM_MAX_EVENTS` counter restarts with it,
  as the spec says.

**3.3 Idempotent schema creation (per table, in FK topological order from all headers, I2).**
1. Read **all** CSV headers + values first. Infer the types (M3), detect PK/FKs (M4.1/M4.2) and compute the create
   order. Cycle or invalid identifier → fail fast (exit 2) before touching the DB.
2. For each table, in **one transaction** (PG DDL is transactional, so a crash mid-way leaves nothing behind):
   - existence check `SELECT to_regclass(%s)` with `'public.<table>'`;
   - **does not exist** → `CREATE TABLE` (PK as `INTEGER|BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY`, FKs
     inline or by `ALTER TABLE … ADD FOREIGN KEY`), `CREATE INDEX <table>_<col>_idx` per FK column, load all rows, log
     `loaded N rows into <table>`;
   - **exists and empty** → load the rows, log `loaded …`. The existing schema is **not** re-inferred or compared: a
     changed CSV needs `RESET_DATA=true` (spec block 2);
   - **exists with rows** → log `seed skipped for <table>: table not empty`.
3. In every case (every start), still per table: `ALTER TABLE … REPLICA IDENTITY FULL` (idempotent and self-healing,
   because a table created by an older build or by hand gets it too; it takes a short lock once per start), then the
   identity reset (3.5).

**3.4 `RESET_DATA=true`.** Before 3.3, in one transaction: `DROP TABLE IF EXISTS <children…>, <parents…> CASCADE`
(the table names come from the CSV file names, reverse topological order; for our data `orders, products, customers`).
Log `RESET_DATA=true: dropped 3 tables`. The owned identity sequences are dropped together with the tables. Consequence
for Task 2+: if the Debezium publication was created `FOR TABLE …` (filtered), the dropped tables fall out of it. The
Task 2 ADR must say how the connector picks them up again (re-registration / `publication.autocreate.mode`). The
downstream reset rule of spec block 3 applies.

**3.5 Identity sequence reset (every start, every table with an identity PK) – binding recipe:**
```
seq    := SELECT pg_get_serial_sequence('public.<t>', '<pk>')                 -- e.g. public.orders_order_id_seq
max_id := SELECT coalesce(max(<pk>), 0) FROM <t>
last   := SELECT last_value FROM pg_sequences
          WHERE schemaname = 'public' AND sequencename = '<seq name without schema>'  -- NULL if never used
target := max(max_id, last or 0)
if target > 0: SELECT setval(seq, target, true)     -- next nextval() = target + 1
```
Run it in the same transaction as 3.3 for that table. Why not the literal M4.3 one-liner: a sequence that has never
been called has `last_value = 1` with `is_called = false`, and `setval(seq, 0)` raises an error (below `MINVALUE 1`).
The recipe above handles empty tables and unused sequences. It never moves a sequence backwards, so a purged
highest `order_id` is never re-issued (A1). `pg_sequences.last_value` may be slightly ahead of the last id handed out
(PG docs: value written to disk). That only leaves a gap in the ids, which is harmless.

**3.6 Shutdown.** Install a SIGTERM/SIGINT handler that sets a stop flag. The loop finishes or rolls back the current
transaction, closes the connection, logs `stopped`, and exits 0. Without the handler, Python running as PID 1 ignores
SIGTERM and `docker compose stop` waits 10 s and then sends SIGKILL.

**3.7 Liveness / healthcheck for the simulator** (CLAUDE.md: every service has one). The main loop touches a
heartbeat file `/tmp/heartbeat` at least every 5 s. This also happens during long `SIM_INTERVAL_SEC` waits (sleep in
slices of ≤ 1 s) and in the idle loop after `SIM_MAX_EVENTS`. Compose healthcheck:
`["CMD", "python", "-c", "import os,sys,time; sys.exit(0 if time.time()-os.path.getmtime('/tmp/heartbeat')<30 else 1)"]`,
`interval: 15s`, `timeout: 5s`, `retries: 3`, `start_period: 90s` (covers the 60 s DB wait). No extra dependency.

**3.8 Logging.** `logging` to stdout, INFO, format `%(asctime)s %(levelname)s %(message)s`, timestamps in UTC. The
message texts exactly as in spec block 5 (the ACs grep for them).

### 4. Rulings on the modeler's decisions (A1–A7)

| # | Ruling | Notes |
|---|---|---|
| A1 identity for integer PKs | **Accepted, recipe modified** | `GENERATED BY DEFAULT AS IDENTITY` on every single-column integer PK. The seed inserts explicit ids (allowed with `BY DEFAULT`), and new orders omit `order_id` and use `RETURNING`. Sequence reset per 3.5 (replaces the M4.3 one-liner). Reason: `max+1` can re-issue the id of a purged order and corrupt the CDC key history (bronze/silver/gold) |
| A2 `REPLICA IDENTITY FULL` | **Accepted** | all 3 tables, set by the simulator on every start (3.3 step 3). WAL cost is negligible at this rate. Gives full `before` images for audit, status history and purged rows |
| A3 dynamic FKs + FK indexes | **Accepted** | naming rule M4.2, `ON DELETE NO ACTION`, index `<table>_<col>_idx`, topological order from all headers |
| A4 `INTEGER` with `BIGINT` range fallback | **Accepted** | maps to Avro `int` / Spark `IntegerType`. `int → long` is a safe Avro promotion later |
| A5 business CHECKs | **Accepted: none in Task 1** (option O4.1) | DB enforces only Q1–Q3 (PK, FK, NOT NULL). The simulator enforces Q4–Q12, verified by AC11/AC12/AC21. No UNIQUE on `email`/`sku` either (M4.4). Revisit only if a review finds a rule violation |
| A6 `decimal.handling.mode` | **Proposed, to be confirmed in the Task 2 ADR** | **`double` is rejected** (money must stay exact). Preference: `string`, as in the lecturer's `reference/debezium-tutorial.md`: exact, trivial to decode in the Python consumer, cast to `DecimalType(10,2)` in silver. `precise` stays acceptable (fixed-scale NUMERIC → AVRO `decimal(10,2)` logical type), and Task 2/4 may choose it if Spark decoding is verified. Task 1 is unaffected either way, because the columns are `NUMERIC(p,s)` |
| A7 gold rules | **Proposed, to be confirmed in the Task 4/5 ADR** | agree with the direction: `fact_orders` ignores `op=d` (purge) so the cancellation rate is not understated; SCD1 dims; PII masking (drop `email` or `sha2`, names → initials) decided there |

### 5. Rulings on the analyst issues (I1–I7)

| # | Ruling | Change before build? |
|---|---|---|
| I1 `max+1` → identity | Follows from A1 | **Yes, spec fix F1** (analyst) |
| I2 FK load order | Accepted (M4.2, 3.3) | **Yes, spec fix F2** (analyst) |
| I3 `quantity` vs `_qty` | Nit. Keep `quantity` (M6 allows it) | No |
| I4 product-change bounds | Accepted. Unbounded price drift / negative stock would produce nonsense data and a possible `NUMERIC(10,2)` overflow | **Yes, spec fix F3** (analyst). The builder must not guess these rules |
| I5 purge vs cancellation-rate KPI | Accepted as direction (A7) | Non-blocking: one-sentence note in block 4 (**F4**, analyst), decided in the Task 4/5 ADR |
| I6 precision rule | Confirmed (`p = max(10, i+s)`, fail if > 38) | No |
| I7 AC5 with identity | Confirmed (`data_type` stays `integer`) | No |

## Verified versions

All checked on 2026-11-24.

| Component | Version / tag | Source (link) |
|---|---|---|
| PostgreSQL image | `postgres:16.16-trixie` (newest 16.x; no `16.17` tag exists; `docker manifest inspect` OK; Dockerfile `ENV PG_VERSION 16.16-1.pgdg13+1`, `PGDATA /var/lib/postgresql/data`, `STOPSIGNAL SIGINT`) | https://hub.docker.com/_/postgres/tags?name=16.16 , https://github.com/docker-library/postgres/blob/master/16/trixie/Dockerfile |
| Postgres entrypoint temp server | `listen_addresses=''` during init (reason for `pg_isready -h 127.0.0.1`) | https://github.com/docker-library/postgres/blob/master/16/trixie/docker-entrypoint.sh |
| PG 16 replication settings | `max_wal_senders` default 10, `max_replication_slots` default 10, `max_slot_wal_keep_size` default -1 (unlimited) | https://www.postgresql.org/docs/16/runtime-config-replication.html |
| Python image | `python:3.11.18-slim-trixie` (Dockerfile `ENV PYTHON_VERSION 3.11.18`, `FROM debian:trixie-slim`; `docker manifest inspect` OK) | https://hub.docker.com/_/python/tags?name=3.11.18 , https://github.com/docker-library/python/blob/master/3.11/slim-trixie/Dockerfile |
| psycopg | `3.3.9` (latest, released 2026-11-12, `Requires-Python >=3.10`) | https://pypi.org/project/psycopg/3.3.9/ |
| psycopg-binary | `3.3.9` (wheel `cp311-manylinux_2_17_x86_64` and `manylinux_2_28_aarch64` present) | https://pypi.org/project/psycopg-binary/3.3.9/#files |
| typing-extensions | `4.16.0` (psycopg requires `>=4.6` on Python < 3.13) | https://pypi.org/project/typing-extensions/ |
| psycopg 3 usage (transactions, `sql.Identifier`, adaptation) | 3.3 docs | https://www.psycopg.org/psycopg3/docs/basic/transactions.html , https://www.psycopg.org/psycopg3/docs/api/sql.html |

## Consequences

**Easier:**
- Task 2 can register Debezium without restarting Postgres: logical WAL, slots, full replica identity and a stable
  `order_id` key history are all in place.
- The schema is reproducible from the CSVs alone (no `.sql` files). Restarts are idempotent and crash-safe
  (transactional DDL + seed per table).
- Exact types end to end: `NUMERIC` + `Decimal`, `TIMESTAMPTZ` + UTC.

**Harder / costs:**
- The simulator carries two CDC-related details (replica identity, identity reset). Both are documented here and
  tested (M5.1 query, AC14).
- `max_slot_wal_keep_size` can invalidate a Debezium slot after a long connector outage (> ~1 GB of WAL). Recovery =
  re-snapshot (Task 2/6 runbook).
- `RESET_DATA` drops tables that a filtered publication references (Task 2 must handle this).
- Postgres 16 → 18 upgrades would change the volume path. This is out of scope and would need a new ADR.

**What builders must follow:**
- `devops-engineer`: exact tags above; Postgres `command:`, healthcheck, volume, loopback port and `:?` secrets from
  section 2; simulator `depends_on: service_healthy`, `restart: unless-stopped`, `./data:/data:ro,z`, heartbeat
  healthcheck (3.7), env passthrough with defaults (`SIM_MODE: ${SIM_MODE:-normal}`, etc.); no `version:` key, no
  `container_name`.
- `data-engineer`: requirements pins from section 1; patterns 3.1–3.8 (one transaction per event, guarded UPDATE, SQL-side
  purge rule, `sql.Identifier` only, identity recipe 3.5, SIGTERM handler, heartbeat, exit codes 1 = DB unavailable / 2 =
  config or CSV contract error).
- `code-reviewer`: block on any unpinned version, string-formatted SQL, `float` for money, naive datetimes, a
  socket-only `pg_isready`, or `max+1` id generation.

**Rollback:** every choice is local to `simulator/` and the `postgres` service. Reverting means a new ADR, then
`docker compose down -v`. Bumping a patch tag (e.g. `postgres:16.17-trixie`) needs no ADR, only a note in the next
release handover.

## 7. Required spec fixes (owner: `analyst`; data-architect does not edit the spec)

| # | Where in `docs/specs/task-1.md` | Change |
|---|---|---|
| F1 (I1) | Block 2 "Startup behaviour" step 4; simulation table row "New order" (`order_id = max + 1`); AC14 ("new orders continue from `max(order_id)+1`") | Replace with "new `order_id` = next value of the `order_id` identity (always greater than any id issued before, also after a purge)". AC14 expected output: "the first new `order_id` after the restart is greater than `max(order_id)` before the restart" |
| F2 (I2) | Block 2 "Startup behaviour" step 3 ("For each CSV") | "For each CSV, **in FK dependency order (parents first), derived from all headers before anything is created**" |
| F3 (I4) | Simulation table row "Product change" | (a) new price = old × (1 ± up to 10 %), rounded to 2 dp, **clamped to [0.5 ×, 2 ×] the seed price and ≥ 0.01**; (b) new `stock_qty` = a bounded random value ≥ 0 (analyst picks the rule, e.g. 0–500 with a deliberate share of 0 so `is_available` toggles); (c) add "stock is not decremented by orders (simplification)" |
| F4 (I5) | Block 4 "History needs" / "Gold direction" | Add: "gold `fact_orders` ignores purge deletes (`op=d`) so the cancellation rate is not understated – decided in the Task 4/5 ADR" |

## Amendment 2026-11-24 – SELinux label of the `./data` bind mount

- **Decision (Head of Data):** `./data` is mounted as `./data:/data:ro,z` (shared label) instead of `:ro,Z` (private).
- **Reason:** `:Z` gives the files a private, per-container MCS label. A second container or a parallel compose project
  that mounts `./data` relabels it and locks the first one out. The risk was first raised as a theoretical concern and
  then demonstrated with Podman (rootless, SELinux enforcing): with `:Z` a second container gets "Permission denied",
  while with `:z` both containers read the file (label `container_file_t:s0`). See `docs/handovers/task-1-release.md`
  R2.7. Future services may also need the CSVs.
- **Note on the current host:** Docker CE here runs without SELinux support (`docker info` SecurityOptions has no
  `selinux` entry), so Docker ignores both `:z` and `:Z` today. Labels apply only if the daemon has
  `"selinux-enabled": true`. That is the owner's choice and outside the project. `:z` is correct in both cases.
- **Rule:** use `:z` for any bind mount that is shared, or may later be shared, across containers. Use `:Z` only for
  a mount that is strictly private to one container.
