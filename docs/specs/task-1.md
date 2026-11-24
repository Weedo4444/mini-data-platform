# Task 1 – Simulating a business process with Python (Simulator → PostgreSQL)

| | |
|---|---|
| Author | `analyst` (stages 1 Discover, 2 Specify) |
| Status | Specify approved by Head of Data with changes (2026-11-24) – see "Decisions (Head of Data)" |
| Branch | `task-1-simulator-postgres` |
| Course guide | `docs/TASKS.md` Task 1: "Python script that reads three CSV files, creates PostgreSQL tables dynamically and inserts data into PostgreSQL" + "Updated docker-compose.yml with PostgreSQL" |
| Next stage | `data-modeler` (fill in "Data model"), then `data-architect` (ADR) |

## Discovery findings (what is in the "lake" today)

| Item | State |
|---|---|
| `data/` | Was empty. **Created by analyst:** `customers.csv` (60 rows), `products.csv` (40 rows), `orders.csv` (120 rows) |
| `simulator/`, `docker-compose.yml`, `infra/` | Do not exist – to build |
| `docs/specs/`, `docs/adr/` | No earlier specs or ADRs. This is the first spec. |
| Lake (MinIO bronze / silver / gold) | Does not exist yet (Tasks 4–5). Nothing to reuse. |
| `.env.example` | Exists: `POSTGRES_USER=app`, `POSTGRES_PASSWORD`, `POSTGRES_DB=shop` |
| Reference material | `reference/debezium-tutorial.md` uses a hand-written `demo.customers` table and `postgres` service with `wal_level=logical`. `reference/spark-minio-starschema-lab.md` uses customers + orders CSVs and a star schema (dim_customer, dim_date, fact_orders). The seed data here follows the same domain on purpose, so the later gold layer can follow the lab. |

---

## 1. Business goal and KPIs

**Problem / goal.** The platform needs a live source system so the CDC pipeline (Tasks 2–6) has real
changes to capture. Task 1 delivers a small **online shop** in PostgreSQL. It starts from 3 seed CSVs
and then keeps producing realistic business events: new orders, order status changes (including
cancellation as an UPDATE), master-data updates, and a rare "purge" that hard-deletes old cancelled orders. The task proves two things. First, a Python program can
build relational tables **dynamically from CSV headers and inferred types**, with no hand-written DDL.
Second, the database then shows a steady, explainable stream of INSERT, UPDATE and DELETE operations.

**Users / consumers.** Downstream agents and services: Debezium (Task 2), the Kafka consumer (Task 3),
and Spark (Tasks 4–5). The human (Head of Data) uses it in the project demo.

**Decisions supported.** The KPIs below are shop KPIs. Task 1 must produce data that supports them.
They are computed later in gold, not in Task 1:
- Orders per day and revenue per day (sum of `total_amount` for non-cancelled orders).
- Order funnel: share of orders in each status. Cancellation rate = CANCELLED / all orders.
- Revenue per product category and per customer country.

**Measurable outcome of Task 1:**
| KPI | Target |
|---|---|
| Tables created from CSV without hand-written DDL | 3 / 3 |
| Seed rows loaded | customers 60, products 40, orders 120 (100 %) |
| Columns whose inferred PG type matches the expected type (table in block 5) | 100 % |
| Change events produced by the simulator with default settings | ≥ 20 DML statements per minute, all 3 kinds (INSERT, UPDATE, DELETE) within 10 minutes |
| Business-rule violations (illegal status transition, orphan FK, `total_amount ≠ quantity × unit_price`, deletion of a non-cancelled or freshly cancelled order) | 0 |

---

## 2. Data needed and availability

### Sources
| Source | Owner | Location | Rows | Primary key | Availability |
|---|---|---|---|---|---|
| `customers.csv` | analyst (synthetic) | `data/customers.csv` | 60 | `customer_id` | **Have** (created in this stage) |
| `products.csv` | analyst (synthetic) | `data/products.csv` | 40 | `product_id` | **Have** |
| `orders.csv` | analyst (synthetic) | `data/orders.csv` | 120 | `order_id` | **Have** |
| PostgreSQL 16 database `${POSTGRES_DB}` (default `shop`) | devops-engineer | compose service `postgres` | – | – | **To build** |
| Simulator (Python 3.11) | data-engineer | `simulator/` | – | – | **To build** |
| Order line items (several products per order), payments, shipments | – | – | – | – | **Does not exist** (out of scope; see "Simplifications") |

### CSV format contract (what the simulator may rely on)
- UTF-8, comma separator, first line is the header, `\n` line endings, no quoted fields, no commas inside values.
- Header names are already `snake_case`. They are used as column names unchanged.
- Table name = file name without `.csv` (`customers`, `products`, `orders`).
- The first column of each file is the primary key (`<entity>_id`, integer, unique).
- Booleans are the literals `true` / `false`. Timestamps are `YYYY-MM-DD HH:MM:SS` with no zone; they are
  interpreted as **UTC** and stored as `TIMESTAMPTZ` (decision D2).
  Decimals use `.` and a fixed number of digits after it per column.
- Empty value = NULL (only in `customers.city`, 3 rows: ids 26, 37, 50).

### Columns
**customers.csv** – `customer_id` int · `first_name` text · `last_name` text · `email` text (unique) ·
`city` text (nullable) · `country` text (ISO-3166 alpha-2: PL, DE, FR, CZ, IT, NL, ES) · `is_active` boolean ·
`signup_ts` timestamp (2024-01-08 … 2025-09-28)

**products.csv** – `product_id` int · `sku` text (unique, `SKU-nnnn`) · `product_name` text · `category` text
(Electronics, Stationery, Home, Sports, Books, Grocery, Toys) · `unit_price` decimal(2 dp, EUR) ·
`weight_kg` decimal(3 dp) · `stock_qty` int · `is_available` boolean (false for 4 products: 6, 13, 25, 36) ·
`created_ts` timestamp

**orders.csv** – `order_id` int (1001–1120) · `customer_id` int → customers · `product_id` int → products ·
`quantity` int (1–10) · `unit_price` decimal(2 dp, price at order time) · `total_amount` decimal(2 dp) ·
`status` text · `payment_method` text (`card`, `blik`, `paypal`, `bank_transfer`) · `is_gift` boolean ·
`order_ts` timestamp (2025-10-01 … 2025-11-20) · `updated_ts` timestamp (time of the last status change)

Seed status distribution: DELIVERED 88 · SHIPPED 10 · PAID 7 · NEW 7 · CANCELLED 8.
The oldest orders are in final states and the newest are still open, so the simulator has work from the first tick.

### Business process – order status lifecycle

```
            pay                ship               deliver
   NEW ───────────► PAID ───────────► SHIPPED ───────────► DELIVERED (final)
    │                 │
    │ cancel          │ cancel (refund)
    ▼                 ▼
 CANCELLED (final) ◄──┘
```

Allowed transitions (any other transition is a bug):
| From | To | Probability when this order is picked |
|---|---|---|
| NEW | PAID | 85 % |
| NEW | CANCELLED | 15 % |
| PAID | SHIPPED | 92 % |
| PAID | CANCELLED | 8 % |
| SHIPPED | DELIVERED | 100 % |
| DELIVERED, CANCELLED | – | final, never updated again |

Every status change also sets `updated_ts = now()`. **Cancellation is a normal UPDATE** (`status = 'CANCELLED'`),
never a DELETE (decision D4). A cancelled order stays in the table, and therefore in the CDC history, until the purge
rule below removes it.

### Startup behaviour
1. Wait for Postgres (retry with backoff, about 60 s in total, then exit non-zero so the restart policy retries).
2. If `RESET_DATA=true`: `DROP TABLE IF EXISTS orders, products, customers CASCADE` (children first), log
   `RESET_DATA=true: dropped 3 tables`. Drop is used rather than truncate so a changed CSV header gives a fresh,
   re-inferred schema.
3. For each CSV: if the table does not exist, infer types, `CREATE TABLE`, and load all rows in one transaction.
   If the table exists **and has rows**, skip it and log `seed skipped for <table>: table not empty` (decision D3).
   If it exists but is empty, load it.
4. Start the simulation loop. New `order_id` values continue from `max(order_id) + 1`.

### Simulation behaviour (after the seed load)
One **tick** every `SIM_INTERVAL_SEC` seconds. Each tick picks **one** event by weight:

| Event | Weight | SQL | Rule |
|---|---|---|---|
| New order | 35 % | INSERT `orders` | random **active** customer and **available** product; `quantity` 1–3; `unit_price` = current `products.unit_price`; `total_amount = quantity × unit_price`; `status = NEW`; `order_ts = updated_ts = now()`; `order_id = max + 1` |
| Advance order status | 46 % | UPDATE `orders` | random order in NEW / PAID / SHIPPED; transition by the lifecycle table, **including → CANCELLED**. If no order is open, do a new order instead |
| Customer change | 8 % | UPDATE `customers` | change `city` or toggle `is_active` of a random customer |
| Product change | 8 % | UPDATE `products` | change `unit_price` by ±10 % (rounded to 2 dp) or `stock_qty`; set `is_available = (stock_qty > 0)` |
| Purge old cancelled order | 3 % | DELETE `orders` | delete **one** order with `status = 'CANCELLED' AND updated_ts < now() - SIM_PURGE_AFTER_SEC seconds` (the oldest one first). If none is eligible, do a status advance instead (so every tick is still a DML). Never delete customers or products, so no FK breaks |

Why this purge rule: it is time-based, so it does not depend on the tick rate. The default of 300 s means a fresh
cancellation always stays visible as `op=u` in CDC for at least 5 minutes before an `op=d` can follow. The 8 seed
cancellations (October/November 2025) are eligible immediately, so a DELETE appears within the first minutes of every
fresh start.

Expected rate in `normal` mode (1 tick/s): about 60 DML per minute, roughly 21 INSERT, 37 UPDATE and up to 2 DELETE
(fewer DELETEs once old cancellations are used up). Steady state: about 2–3 orders are cancelled per minute, so there is
always a pool to purge. Each event runs in its own transaction and is committed at once, so each one is a separate CDC
event.

### Run modes and limits (decision D5)
| `SIM_MODE` | Default interval | Default purge age | Use |
|---|---|---|---|
| `normal` (default) | 1.0 s (about 60 events/min) | 300 s | running the platform, Tasks 2–6 |
| `demo` | 0.2 s (about 300 events/min) | 60 s | live presentations: Kafka, Spark and Delta visibly move within seconds |

- An explicitly set `SIM_INTERVAL_SEC` or `SIM_PURGE_AFTER_SEC` **overrides** the mode default. The mode only
  changes defaults; weights and business rules are identical in both modes.
- `SIM_MAX_EVENTS` (default `0` = no limit): after N simulated events (seed rows do not count) the simulator logs
  `reached SIM_MAX_EVENTS=<N>, simulation stopped` and **stays alive idle** (sleep loop). It does not exit, because
  with `restart: unless-stopped` an exit would restart it and start another N events. The counter is per process
  run: a container restart runs another N.
- On startup the simulator logs its effective configuration in one line (without the password), e.g.
  `config: mode=demo interval=0.2s purge_after=60s max_events=0 reset_data=false seed=None`.
- Invalid values (unknown `SIM_MODE`, negative numbers, non-boolean `RESET_DATA`) fail fast with a clear error.

### Environment variables (complete list; configuration comes only from the environment)
| Variable | Default | Meaning |
|---|---|---|
| `POSTGRES_HOST` | `postgres` | DB host (compose service name) |
| `POSTGRES_PORT` | `5432` | DB port |
| `POSTGRES_DB` | `shop` | Database name (from `.env`) |
| `POSTGRES_USER` | – (required) | DB user (from `.env`) |
| `POSTGRES_PASSWORD` | – (required) | DB password (from `.env`, never in code) |
| `DATA_DIR` | `/data` | Folder with the 3 seed CSVs (bind mount `./data:/data:Z`, read-only) |
| `RESET_DATA` | `false` | `true` = drop the 3 tables and reload the seed on start. Use once, then set back to `false`; otherwise every restart resets |
| `SIM_MODE` | `normal` | `normal` or `demo` (see table above) |
| `SIM_INTERVAL_SEC` | `1.0` (normal) / `0.2` (demo) | Seconds between ticks (float, > 0) |
| `SIM_MAX_EVENTS` | `0` | `0` = no limit; `N > 0` = stop simulating after N events and stay idle |
| `SIM_PURGE_AFTER_SEC` | `300` (normal) / `60` (demo) | Minimum age of a cancellation (`now() - updated_ts`) before it may be purged |
| `SIM_SEED` | unset (random) | Integer random seed for reproducible event sequences |

### Simplifications (approved by Head of Data, decision D1)
- One product per order (no `order_items` table). The task says "three CSV files", and one product per order keeps
  3 tables while still having two FKs and a lifecycle. The cost: `orders` is not a real order header.
- One currency (EUR). No currency column.

---

## 3. Quality and sensitivity

**Known data issues (planned on purpose, to exercise the pipeline):**
- `customers.city` has 3 empty values. Type inference must ignore empties (column stays TEXT, nullable) and insert NULL.
- `customers.last_name` contains a space in one row ("de Vries"). This must not break parsing.
- `orders.unit_price` is the price **at order time**. After product price UPDATEs it will differ from
  `products.unit_price`. This is correct behaviour, not a defect. Gold must use `orders.unit_price` for revenue.
- Inactive customers (4, 18, 37, 50) and unavailable products (6, 13, 25, 36) appear in **old** orders.
  This is allowed: they became inactive or unavailable later. The simulator must not create **new** orders for them.
- Decimals must not be inferred as float/double. Money must stay exact (`NUMERIC`). Note for Task 2:
  Debezium encodes NUMERIC as bytes unless `decimal.handling.mode=string|double`. This is a known pitfall in CLAUDE.md.
- Purge DELETEs mean the current-state table loses old cancelled orders. Their history survives only in the CDC
  stream (bronze), where the earlier `op=u` (→ CANCELLED) event and the later `op=d` event are both kept.
- `RESET_DATA=true` drops and recreates the tables. Downstream (Kafka topics, bronze/silver) will still hold the old
  rows. A reset of the source therefore needs a reset of downstream too (Task 6 runbook); for a full reset use
  `docker compose down -v`.

**Type inference expectations** (rule: try int → decimal → boolean → timestamp → text over all non-empty values):
| CSV pattern | Expected PG type |
|---|---|
| only digits (ids, `quantity`, `stock_qty`) | `INTEGER` (or `BIGINT` – modeler decides) |
| digits with `.` | `NUMERIC(p,s)` with `s` = max digits after `.` (e.g. `unit_price` NUMERIC(10,2), `weight_kg` NUMERIC(10,3)) |
| `true` / `false` | `BOOLEAN` |
| `YYYY-MM-DD HH:MM:SS` | `TIMESTAMPTZ` (value read as UTC; decision D2) |
| anything else | `TEXT` |

**Personal data (GDPR):** `customers.first_name`, `last_name`, `email` are personal data, and `city` is quasi-identifying.
All values are **synthetic**. Emails use the reserved domain `example.com` (RFC 2606), so no real person is affected.
Masking option for later layers: in silver/gold, keep `customer_id` and `country` and replace `email` with
`sha2(lower(email),256)` or drop it, and drop `first_name`/`last_name` from the gold dims (or keep only initials).
Decision belongs to the architect's ADR (Task 4/5). No masking is needed in PostgreSQL (it is the operational source).

**Retention:** PostgreSQL holds the current state only. Rows deleted by the simulator are gone from PG. The CDC
history (bronze) is append-only and kept for the life of the project (no TTL). Postgres data is on a named volume and
survives `docker compose down`. It is wiped only by `down -v`.

**Access:** one DB user from `.env` (`POSTGRES_USER`). No secrets in code or in the repo (`.env` is gitignored).

---

## 4. Model suggestion (final model is the data-modeler's job)

- **Entities:** `customer` (master data), `product` (master data), `order` (transaction with lifecycle).
- **Keys:** `customers.customer_id` PK; `products.product_id` PK; `orders.order_id` PK;
  `orders.customer_id` FK → customers; `orders.product_id` FK → products. Natural unique keys: `customers.email`, `products.sku`.
- **Grain:** customers – one row per customer; products – one row per product; orders – one row per order
  (= one product line, see Simplifications).
- **History needs:** PG keeps current state (overwrite). History comes from CDC:
  bronze = every change event (append-only); silver = current state per PK (SCD1 via MERGE, deletes applied);
  order status history can be rebuilt from bronze `orders` events (`before.status → after.status`, `ts_ms`).
  Customers and products may want SCD2 in gold (price history). This is a modeler decision.
- **Gold direction (Task 5):** star schema like `reference/spark-minio-starschema-lab.md` –
  `dim_customer`, `dim_product`, `dim_date`, `fact_orders` (measures `quantity`, `total_amount`; degenerate
  dimension `status`), plus aggregates for the KPIs in block 1.
- **Notes for modeler/architect:** PK detection rule for dynamic DDL (first column). Whether FK constraints are
  created dynamically (needs a rule, e.g. `<x>_id` column matching another table's PK). Whether `order_id` uses an
  identity/sequence (then the sequence must be advanced past 1120 after the seed load) or `max+1` in the simulator.
  `REPLICA IDENTITY FULL` on tables so DELETE/UPDATE events carry the full `before` image (Task 2 needs it for
  auditable bronze). This could be set by the simulator right after CREATE TABLE.

## Data model

<!-- To be filled in by data-modeler. -->

---

## 5. Acceptance and operations

Service names assumed: `postgres`, `simulator` (final names come from devops-engineer; the commands change to match).
`PSQL` below means `docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc`.

| # | Criterion | Command | Expected output |
|---|---|---|---|
| AC1 | Postgres runs and is healthy, pinned image `postgres:16.x` (no `:latest`, no bitnami) | `docker compose ps postgres` | state `running (healthy)`; image tag pinned |
| AC2 | Postgres is ready for CDC (saves a restart in Task 2) | `PSQL "SHOW wal_level"` | `logical` |
| AC3 | Simulator starts after postgres is healthy and loads all 3 CSVs | `docker compose logs simulator \| grep -i loaded` | 3 lines, e.g. `loaded 60 rows into customers`, `loaded 40 rows into products`, `loaded 120 rows into orders` |
| AC4 | Tables created dynamically (no `.sql` DDL files in repo) | `PSQL "SELECT string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema='public'"` and `git ls-files '*.sql'` | `customers,orders,products`; no DDL file creating these tables |
| AC5 | Types inferred correctly | `PSQL "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema='public' ORDER BY 1, ordinal_position"` | `*_id`, `quantity`, `stock_qty` → `integer`/`bigint`; `unit_price`, `total_amount`, `weight_kg` → `numeric`; `is_active`, `is_available`, `is_gift` → `boolean`; `*_ts` → `timestamp with time zone`; other columns → `text` |
| AC6 | Primary keys exist on all 3 tables | `PSQL "SELECT count(*) FROM information_schema.table_constraints WHERE table_schema='public' AND constraint_type='PRIMARY KEY'"` | `3` |
| AC7 | Seed loaded completely (master tables are never inserted into or deleted from by the simulator, so their counts are stable; `orders` is covered by AC3) | `PSQL "SELECT (SELECT count(*) FROM customers), (SELECT count(*) FROM products)"` | `60\|40` (the simulator never inserts/deletes customers or products) |
| AC8 | NULLs loaded as NULL, not empty strings | `PSQL "SELECT count(*) FROM customers WHERE city IS NULL"` | `3` |
| AC9 | Simulation produces all three DML kinds (DELETE from purging the 8 old seed cancellations) | default settings, wait 5 min, then `PSQL "SELECT n_tup_ins, n_tup_upd, n_tup_del FROM pg_stat_user_tables WHERE relname='orders'"` | `n_tup_ins > 120`, `n_tup_upd > 0`, `n_tup_del > 0` |
| AC10 | Orders keep changing (liveness) | `PSQL "SELECT max(order_id) FROM orders"` twice, 30 s apart | second value > first |
| AC11 | No illegal states / broken rules | `PSQL "SELECT count(*) FROM orders WHERE status NOT IN ('NEW','PAID','SHIPPED','DELIVERED','CANCELLED') OR total_amount <> quantity*unit_price OR updated_ts < order_ts OR customer_id NOT IN (SELECT customer_id FROM customers) OR product_id NOT IN (SELECT product_id FROM products)"` | `0` |
| AC12 | Only **old** CANCELLED orders are deleted (purge rule) | `docker compose logs simulator \| grep PURGE` | every line looks like `PURGE order <id> (CANCELLED, cancelled <age>s ago)` with `<age> ≥ SIM_PURGE_AFTER_SEC` (300 by default); there are no other DELETE lines |
| AC13 | Cancellation is an UPDATE, not a DELETE | `docker compose logs simulator \| grep -E '→ CANCELLED' \| head -3`, then for one of those ids `PSQL "SELECT status FROM orders WHERE order_id=<id>"` within 5 min | log lines `UPDATE order <id> NEW → CANCELLED` (or `PAID → CANCELLED`); query returns `CANCELLED` (the row still exists) |
| AC14 | Idempotent restart: no duplicate seed load, no crash | `docker compose restart simulator`, then AC7 + `docker compose logs simulator --tail 20` | still `60\|40`; log has `seed skipped for <table>: table not empty` for all 3 tables; new orders continue from `max(order_id)+1` |
| AC15 | `RESET_DATA=true` reloads the seed | `PSQL "UPDATE customers SET city='RESET-CHECK' WHERE customer_id=1"`; `RESET_DATA=true docker compose up -d --force-recreate simulator`; then `docker compose logs simulator \| grep -E 'dropped\|loaded'` and `PSQL "SELECT count(*) FROM customers WHERE city='RESET-CHECK'"`; afterwards recreate without the variable | log has `RESET_DATA=true: dropped 3 tables` and the 3 `loaded …` lines; query returns `0` |
| AC16 | `SIM_MAX_EVENTS` limits the run and does not cause a restart loop | `SIM_MAX_EVENTS=50 docker compose up -d --force-recreate simulator`; wait 90 s; `docker compose logs simulator \| grep 'reached SIM_MAX_EVENTS'`; `docker compose ps simulator`; `PSQL "SELECT sum(n_tup_ins+n_tup_upd+n_tup_del) FROM pg_stat_user_tables"` twice, 30 s apart | one line `reached SIM_MAX_EVENTS=50, simulation stopped`; container `running` (restart count unchanged); the two sums are equal |
| AC17 | Demo mode is faster | `SIM_MODE=demo docker compose up -d --force-recreate simulator`; wait 70 s; `docker compose logs simulator \| grep config:` and `docker compose logs --since 60s simulator \| grep -cE 'INSERT\|UPDATE\|PURGE'` | config line shows `mode=demo interval=0.2s purge_after=60s`; count ≥ 200 (nominal about 300; normal mode gives about 60) |
| AC18 | Explicit values override mode defaults; invalid config fails fast | (a) `SIM_MODE=demo SIM_INTERVAL_SEC=0.5 docker compose up -d --force-recreate simulator` → config line; (b) `SIM_MODE=fast docker compose run --rm simulator` | (a) `mode=demo interval=0.5s purge_after=60s`; (b) exits non-zero with an error naming `SIM_MODE` and the allowed values |
| AC19 | Clean start works | `docker compose down -v && docker compose up -d --build`, then AC1–AC10 | all pass with no manual steps |
| AC20 | Config only via env, no secrets in code; all variables in the env table are read | `grep -rn "change-me\|password=" simulator/`; `grep -c "SIM_MODE\|SIM_INTERVAL_SEC\|SIM_MAX_EVENTS\|SIM_PURGE_AFTER_SEC\|RESET_DATA" simulator/*.py` | no hard-coded credentials; all 5 simulator variables present |
| AC21 | Status transitions follow the lifecycle | `docker compose logs simulator \| grep -oE '[A-Z]+ → [A-Z]+' \| sort \| uniq -c` | only `NEW → PAID`, `NEW → CANCELLED`, `PAID → SHIPPED`, `PAID → CANCELLED`, `SHIPPED → DELIVERED` |

Note for devops-engineer: AC15–AC18 assume that compose passes the simulator variables with interpolation from the
shell or `.env`, e.g. `SIM_MODE: ${SIM_MODE:-normal}`, `RESET_DATA: ${RESET_DATA:-false}`.

**Operations / refresh:**
- Latency: a simulated event is committed in PG within 1 s of being generated (it is a single transaction).
- Rate: `normal` mode gives about 60 events/min (orders grow by about 30k rows/day if left running; this is acceptable,
  since PG and the lake stay well under 1 GB per day). `demo` mode gives about 300 events/min, for presentations only.
  `SIM_MAX_EVENTS` caps a run. All of these are set via env (see the env table in block 2).
- Availability: `restart: unless-stopped` on both services. The simulator retries the DB connection with backoff
  (Postgres may start slower than the simulator) instead of crashing.
- Logs: one line per event (`INSERT order 1121 customer=5 product=7 total=99.00`, `UPDATE order 1110 PAID → SHIPPED`,
  `UPDATE order 1112 NEW → CANCELLED`, `PURGE order 1043 (CANCELLED, cancelled 3456789s ago)`), plus one `config:`
  line at start and `seed skipped …` / `loaded …` / `dropped …` lines. INFO level, to stdout.
- Alerts: none in Task 1 (no monitoring stack). The human checks `docker compose ps` and the logs.

---

## Definition of ready (checklist)

- [x] Block 1 Business goal and KPIs – filled, measurable targets
- [x] Block 2 Data needed and availability – sources, have / to build / missing, lifecycle and rates
- [x] Block 3 Quality and sensitivity – known issues, PII + masking option, retention, access
- [x] Block 4 Model suggestion – entities, keys, grain, history
- [x] Block 5 Acceptance and operations – 21 testable criteria with commands, refresh/latency
- [x] Source data exists in `data/` (3 CSVs, FKs checked: all `orders.customer_id` ∈ 1–60, all `orders.product_id` ∈ 1–40)
- [x] Nothing contradicts `docs/TASKS.md` or `CLAUDE.md`
- [x] Open questions answered by Head of Data (see "Decisions (Head of Data)", 2026-11-24)
- [ ] `## Data model` section filled by data-modeler
- [ ] ADR for Task 1 decisions by data-architect

---

## Decisions (Head of Data) – 2026-11-24

| # | Question | Decision | Where applied |
|---|---|---|---|
| D1 | Business domain and simplifications | **Approved as proposed:** online shop, one product per order (no `order_items`), single currency EUR | Block 2 "Simplifications" |
| D2 | `TIMESTAMP` vs `TIMESTAMPTZ` | **Approved as proposed:** `TIMESTAMPTZ`; CSV values without a zone are read as UTC | Block 2 CSV contract, block 3 type table, AC5 |
| D3 | Restart behaviour | **Approved with an addition:** skip the seed load for any table that already has rows. **New:** `RESET_DATA` (default `false`); `true` drops the 3 tables and reloads the seed CSVs | Block 2 "Startup behaviour", env table, AC14, AC15 |
| D4 | Hard DELETE of cancelled orders | **Changed:** cancellation is a normal UPDATE `status='CANCELLED'` and stays in history. Separately and rarely, a **purge** event hard-deletes one cancelled order older than `SIM_PURGE_AFTER_SEC` (default 300 s; 60 s in demo). Weights changed: status advance 46 %, product change 8 %, purge 3 % (was delete 5 %) | Block 2 lifecycle, simulation table, AC12, AC13 |
| D5 | Simulation pace and limits | **Changed:** pace and limit set via env – `SIM_INTERVAL_SEC` (default 1), `SIM_MAX_EVENTS` (default 0 = no limit; on reaching it the simulator stays idle and does not exit), `SIM_MODE=normal\|demo` (demo: 0.2 s interval, 60 s purge age; explicit values override) | Block 2 "Run modes and limits", env table, AC16–AC18 |
| D6 | Postgres schema | **Approved as proposed:** `public` | AC4–AC6 |

## Open questions

None for the Head of Data. Technical points left to design (block 4 notes): PK and FK detection rule for the dynamic
DDL, `order_id` sequence vs `max+1`, `INTEGER` vs `BIGINT`, and `REPLICA IDENTITY FULL` → `data-modeler` / `data-architect`.
