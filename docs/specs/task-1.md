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
3. For each CSV, **in FK dependency order (parents first), derived from all headers before anything is created**
   (so `customers` and `products` come before `orders`, never alphabetical order): if the table does not exist, infer types, `CREATE TABLE`, and load all rows in one transaction.
   If the table exists **and has rows**, skip it and log `seed skipped for <table>: table not empty` (decision D3).
   If it exists but is empty, load it.
4. Start the simulation loop. New `order_id` = next value of the `order_id` identity (always greater than any id
   issued before, also after a purge; ADR 0001).

### Simulation behaviour (after the seed load)
One **tick** every `SIM_INTERVAL_SEC` seconds. Each tick picks **one** event by weight:

| Event | Weight | SQL | Rule |
|---|---|---|---|
| New order | 20 % | INSERT `orders` | random **active** customer and **available** product; `quantity` 1–3; `unit_price` = current `products.unit_price`; `total_amount = quantity × unit_price`; `status = NEW`; `order_ts = updated_ts = now()`; `order_id` = next value of the `order_id` identity (always greater than any id issued before, also after a purge) |
| Advance order status | 65 % | UPDATE `orders` | pick an open order **oldest-first** (rule below); transition by the lifecycle table, **including → CANCELLED**. If no order is open, do a new order instead |
| Customer change | 6 % | UPDATE `customers` | change `city` or toggle `is_active` of a random customer |
| Product change | 6 % | UPDATE `products` | random product, 50/50 one of: (a) **price**: new `unit_price` = old × (1 ± up to 10 %), rounded to 2 dp, **clamped to [0.5 ×, 2 ×] the seed price and ≥ 0.01**; (b) **stock**: new `stock_qty` = 0 with 20 % probability, otherwise a uniform random integer 1–500, and `is_available = (stock_qty > 0)` in the same UPDATE (the 20 % zero share makes `is_available` toggle both ways). Stock is **not decremented by orders** (simplification) |
| Purge old cancelled order | 3 % | DELETE `orders` | delete **one** order with `status = 'CANCELLED' AND updated_ts < now() - SIM_PURGE_AFTER_SEC seconds` (the oldest one first). If none is eligible, do a status advance instead (so every tick is still a DML). Never delete customers or products, so no FK breaks |

Why this purge rule: it is time-based, so it does not depend on the tick rate. The default of 300 s means a fresh
cancellation always stays visible as `op=u` in CDC for at least 5 minutes before an `op=d` can follow. The 8 seed
cancellations (October/November 2025) are eligible immediately, so a DELETE appears within the first minutes of every
fresh start.

**Oldest-first rule for "Advance order status" (decision D7).** Each status tick runs
`SELECT order_id FROM orders WHERE status IN ('NEW','PAID','SHIPPED') ORDER BY order_ts, order_id LIMIT 5`
and picks **one of these (at most) 5 rows uniformly at random** with the simulator's RNG (seeded by `SIM_SEED` when
set). The window size K = 5 is a constant in code, not an env variable. Why K = 5 and not strict FIFO (K = 1): with
strict FIFO one order would run NEW → PAID → SHIPPED → DELIVERED in consecutive status ticks. A small window
interleaves a few orders and keeps the CDC stream realistic, while the backlog still cannot age: the oldest open
order is always among the candidates. `ORDER BY order_ts, order_id` gives a total order, so for the same DB state and
the same seed the choice is reproducible.

**Steady-state arithmetic (why the weights keep up).** Average status changes an order needs before it is final, from
the lifecycle probabilities:
- NEW → CANCELLED: 0.15 × 1 = 0.150
- NEW → PAID → CANCELLED: 0.85 × 0.08 × 2 = 0.136
- NEW → PAID → SHIPPED → DELIVERED: 0.85 × 0.92 × 3 = 2.346
- **Total ≈ 2.63 status changes per order.**

| | `normal` (1 tick/s, 60 ticks/min) | `demo` (0.2 s, 300 ticks/min) |
|---|---|---|
| New orders (20 %) | 12 /min | 60 /min |
| Status changes needed (× 2.63) | 31.6 /min | 158 /min |
| Status changes available (65 %) | 39 /min | 195 /min |
| Spare capacity | +7.4 /min (about 23 %) | +37 /min (about 23 %) |
| Customer + product changes (6 % + 6 %) | 7.2 /min | 36 /min |
| Purge attempts (3 %) | 1.8 /min | 9 /min |
| Cancellations produced (0.218 per order) | about 2.6 /min | about 13 /min |

Capacity is greater than demand, so there is **no residual drift**: the open backlog (NEW + PAID + SHIPPED) drains to a
small level and then fluctuates around it. When it is empty, a status tick falls back to a new order. That pushes the
real mix slightly above the nominal 20 %: in the worst case about 14 new orders and 37 status changes per minute in
normal mode, and about 70 and 185 in demo. The 24 open seed orders (10 SHIPPED, 7 PAID, 7 NEW) need about
10 × 1 + 7 × 1.92 + 7 × 2.63 ≈ 42 status changes. The backlog only shrinks at the spare rate, so it is cleared after
about 42 / 7.4 ≈ 6 min in normal mode and about 42 / 37 ≈ 1–2 min in demo. Cancellations (about 2.6/min) outnumber purge attempts (1.8/min), so after the first
`SIM_PURGE_AFTER_SEC` there is always an eligible order to purge. CANCELLED rows still build up slowly, by about
0.8/min in normal mode.
For comparison, the previous weights (35 % new, 46 % status) needed 55 status changes/min but had only 28, so about
10 open orders/min would have piled up without limit. That is the reason for D7.

Expected DML in `normal` mode: about 60 per minute, roughly 12–14 INSERT, 44–46 UPDATE (status, customer and product
changes) and about 1.8 DELETE. In `demo` mode: about 300 per minute, roughly 60–70 INSERT, about 220–230 UPDATE and
about 9 DELETE. Each event runs in its own transaction and is committed at once, so each one is a separate CDC event.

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
| `DATA_DIR` | `/data` | Folder with the 3 seed CSVs (bind mount `./data:/data:ro,z` – read-only, shared SELinux label, D9) |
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
  dimension `status`), plus aggregates for the KPIs in block 1. Gold `fact_orders` ignores purge deletes (`op=d`) so
  the cancellation rate is not understated – decided in the Task 4/5 ADR.
- **Notes for modeler/architect:** PK detection rule for dynamic DDL (first column). Whether FK constraints are
  created dynamically (needs a rule, e.g. `<x>_id` column matching another table's PK). `order_id` key generation:
  decided in ADR 0001 – identity column, advanced past the seed maximum (1120) after the load.
  `REPLICA IDENTITY FULL` on tables so DELETE/UPDATE events carry the full `before` image (Task 2 needs it for
  auditable bronze). This could be set by the simulator right after CREATE TABLE.

## Data model

| | |
|---|---|
| Author | `data-modeler` (stage 3 Design – model), 2026-11-24 |
| Inputs | Blocks 1–5 and decisions D1–D6 above; `data/*.csv` (checked: 60 / 40 / 120 rows, NULLs only in `customers.city` ids 26, 37, 50; widest decimals `weight_kg` 12.500 and `unit_price`/`total_amount` 229.00); `reference/spark-minio-starschema-lab.md` |
| Scope | Binding for Task 1 (PostgreSQL). The lake part (bronze/silver/gold) is a **direction** that Tasks 2–5 refine. |
| Marker | **→ ADR** = needs the data-architect's decision in an ADR before build |

### M1. Logical model

```
 customers 1 ───< 0..n orders >─── 1 products
 (master data)     (transaction,      (master data)
                    lifecycle)
```

| Entity | Table | Kind | Grain (one row = …) | Natural / business key | History in PG |
|---|---|---|---|---|---|
| Customer | `customers` | master data | one customer | `email` | overwrite (current state only) |
| Product | `products` | master data | one product (SKU) | `sku` | overwrite |
| Order | `orders` | transaction with lifecycle | one order = one product line (D1) | `order_id` (no other natural key) | overwrite of `status` / `updated_ts`; rare hard DELETE (purge) |

| Relationship | Cardinality | Mandatory | Rule |
|---|---|---|---|
| customer places order | customers 1 : 0..n orders | an order **must** have a customer; a customer may have no orders | `orders.customer_id` NOT NULL, FK |
| product is ordered in order | products 1 : 0..n orders | an order **must** have exactly one product | `orders.product_id` NOT NULL, FK |

Derived attributes that are **stored** (snapshot at order time, not normalised away on purpose):
`orders.unit_price` (price at order time; differs from `products.unit_price` after price updates) and
`orders.total_amount` (= `quantity × unit_price`). Storing them is correct for a transaction table: the order
must not change when the product price changes later.

### M2. Physical model – PostgreSQL 16, schema `public` (D6)

All three tables are created by the simulator from the CSV header + inference rules in M3. The table below is the
**expected result** of those rules (AC5 checks it). Spark types are the target types in silver/gold (Tasks 4–5).

**`customers`** – PK `customer_id`

| # | Column | PG type | Null | Key | Spark type (silver) | Notes |
|---|---|---|---|---|---|---|
| 1 | `customer_id` | `INTEGER` (identity, see M4.3) | NOT NULL | PK | `IntegerType` | |
| 2 | `first_name` | `TEXT` | NOT NULL | | `StringType` | PII |
| 3 | `last_name` | `TEXT` | NOT NULL | | `StringType` | PII; contains spaces ("de Vries") |
| 4 | `email` | `TEXT` | NOT NULL | natural key (not enforced, M4.4) | `StringType` | PII |
| 5 | `city` | `TEXT` | **NULL** | | `StringType` | the only nullable column (3 NULLs) |
| 6 | `country` | `TEXT` | NOT NULL | | `StringType` | ISO-3166 alpha-2, upper case |
| 7 | `is_active` | `BOOLEAN` | NOT NULL | | `BooleanType` | |
| 8 | `signup_ts` | `TIMESTAMPTZ` | NOT NULL | | `TimestampType` (UTC) | |

**`products`** – PK `product_id`

| # | Column | PG type | Null | Key | Spark type (silver) | Notes |
|---|---|---|---|---|---|---|
| 1 | `product_id` | `INTEGER` (identity) | NOT NULL | PK | `IntegerType` | |
| 2 | `sku` | `TEXT` | NOT NULL | natural key (not enforced) | `StringType` | `SKU-nnnn` |
| 3 | `product_name` | `TEXT` | NOT NULL | | `StringType` | |
| 4 | `category` | `TEXT` | NOT NULL | | `StringType` | 7 values, Title case |
| 5 | `unit_price` | `NUMERIC(10,2)` | NOT NULL | | `DecimalType(10,2)` | current list price, EUR |
| 6 | `weight_kg` | `NUMERIC(10,3)` | NOT NULL | | `DecimalType(10,3)` | |
| 7 | `stock_qty` | `INTEGER` | NOT NULL | | `IntegerType` | |
| 8 | `is_available` | `BOOLEAN` | NOT NULL | | `BooleanType` | rule: `= (stock_qty > 0)` |
| 9 | `created_ts` | `TIMESTAMPTZ` | NOT NULL | | `TimestampType` | |

**`orders`** – PK `order_id`; FK `customer_id` → `customers(customer_id)`; FK `product_id` → `products(product_id)`

| # | Column | PG type | Null | Key | Spark type (silver) | Notes |
|---|---|---|---|---|---|---|
| 1 | `order_id` | `INTEGER` (identity) | NOT NULL | PK | `IntegerType` | |
| 2 | `customer_id` | `INTEGER` | NOT NULL | FK | `IntegerType` | indexed (M4.2) |
| 3 | `product_id` | `INTEGER` | NOT NULL | FK | `IntegerType` | indexed |
| 4 | `quantity` | `INTEGER` | NOT NULL | | `IntegerType` | 1–10 seed, 1–3 simulated |
| 5 | `unit_price` | `NUMERIC(10,2)` | NOT NULL | | `DecimalType(10,2)` | price at order time |
| 6 | `total_amount` | `NUMERIC(10,2)` | NOT NULL | | `DecimalType(10,2)` | `quantity × unit_price` |
| 7 | `status` | `TEXT` | NOT NULL | | `StringType` | NEW / PAID / SHIPPED / DELIVERED / CANCELLED |
| 8 | `payment_method` | `TEXT` | NOT NULL | | `StringType` | card / blik / paypal / bank_transfer |
| 9 | `is_gift` | `BOOLEAN` | NOT NULL | | `BooleanType` | |
| 10 | `order_ts` | `TIMESTAMPTZ` | NOT NULL | | `TimestampType` | never changes |
| 11 | `updated_ts` | `TIMESTAMPTZ` | NOT NULL | | `TimestampType` | last status change |

Table storage settings set by the simulator right after `CREATE TABLE` (same transaction):
`ALTER TABLE <t> REPLICA IDENTITY FULL` (M5.1, **→ ADR**) and one index per detected FK column (M4.2).

**`INTEGER` vs `BIGINT` – decision: `INTEGER`, with automatic fallback to `BIGINT` by value range.**
Reasons: at about 30k orders/day `INTEGER` (max 2,147,483,647) lasts for about 190 years. `INTEGER` maps to Avro `int`
and Spark `IntegerType` with no conversion. If an ID ever has to widen, `int → long` is a **safe** Avro promotion
(M9), so we do not need `BIGINT` "just in case". The rule in M3 still picks `BIGINT` for any column whose values do not
fit into 32 bits, so the inference stays generic.

### M3. Type-inference rules (the simulator must implement these generically)

**Input normalisation (before any check)**
1. Read the file with the `csv` module (not `str.split`), so a future quoted field does not break parsing.
2. Each raw value is used **as is** (no trimming of inner spaces). The empty string `""` is **missing** → Python `None` →
   SQL `NULL`. No other NULL marker (`NULL`, `NA`, `null`) is recognised. Such text stays text, so we never guess.
3. Inference looks only at **non-empty** values of a column, over **all** rows of the file (not a sample: the files are small,
   and a sample could miss a decimal or a NULL).

**Per-column decision: the first candidate in this order that matches ALL non-empty values wins**

| Order | Candidate | Match (full-string regex / parse) | Resulting PG type |
|---|---|---|---|
| 1 | integer | `^-?(0\|[1-9][0-9]*)$` (no leading zeros, so codes like `007` stay text) | `INTEGER` if every value is in `[-2^31, 2^31-1]`; else `BIGINT` if within 64 bits; else `NUMERIC(p,0)` |
| 2 | decimal | `^-?[0-9]+\.[0-9]+$` **or** the integer pattern (a column with `5` and `4.50` is decimal) | `NUMERIC(p,s)`, see below |
| 3 | boolean | `true` or `false`, case-insensitive | `BOOLEAN` |
| 4 | timestamp | `^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$` **and** `datetime.strptime(v, "%Y-%m-%d %H:%M:%S")` succeeds (rejects `2025-02-30`) | `TIMESTAMPTZ` |
| 5 | text | anything else | `TEXT` (never `VARCHAR(n)`: a length guessed from seed data would break later UPDATEs) |

Order matters: `0/1` columns become `INTEGER`, not `BOOLEAN`, and an all-integer column is never widened to `NUMERIC`.

**Mixed values** (no candidate 1–4 matches every value, e.g. `12`, `abc`) → `TEXT`. The simulator logs one `WARNING
column <table>.<col> has mixed values, inferred TEXT`. It never fails and never silently drops rows.

**All values empty** → `TEXT NULL` (no evidence for another type).

**Decimal precision and scale**
- `s` = the maximum number of digits after `.` over all values (`unit_price` → 2, `weight_kg` → 3, `total_amount` → 2).
- `i` = the maximum number of digits before `.` (without sign).
- `p = max(10, i + s)`. The floor of 10 gives headroom for simulated growth (prices × quantities) without depending
  on the seed's widest value. This gives `NUMERIC(10,2)` and `NUMERIC(10,3)` for our files, as in block 3.
- If `p > 38`, fail fast with an error naming the column: Spark `DecimalType` supports at most 38 digits.
- Never infer `REAL` / `DOUBLE PRECISION` (block 3: money must stay exact).
- Values with fewer digits than `s` are fine: `NUMERIC` pads them (`4.5` → `4.50`).

**Nullability**
- Column with at least one empty value → `NULL` allowed.
- Column with no empty values → `NOT NULL`. This is on purpose: a NOT NULL column gives a non-optional field in the
  Debezium AVRO schema, so downstream types are stricter. The risk (a future empty value in such a column fails the
  insert) is acceptable, because the simulator writes only values that the rules in M10 produce.
- The PK column is always `NOT NULL`. If the PK column contains an empty value, fail fast.

**Value conversion on insert** (the inferred type also drives the Python value, so PG never re-parses strings in a
different way):
`INTEGER/BIGINT` → `int`; `NUMERIC` → `decimal.Decimal(v)` (never `float`); `BOOLEAN` → `v.lower() == "true"`;
`TIMESTAMPTZ` → `datetime.strptime(...).replace(tzinfo=timezone.utc)` (aware datetime, D2); `TEXT` → `str`.
In addition, set the DB session time zone to UTC (`SET TIME ZONE 'UTC'`, or `options=-c timezone=UTC` in the
connection). Then `now()` and any naive literal are also UTC, whatever the server default is.

**Identifiers**: column and table names are taken from the header / file name. They must match
`^[a-z_][a-z0-9_]*$` (block 2 contract), otherwise fail fast. They are always passed as quoted identifiers
(`psycopg.sql.Identifier`), never through string formatting.

### M4. Key rules

**M4.1 Primary key detection.** The **first column** of each CSV is the PK (block 2 contract). The simulator checks
that the name is `<table singular>_id` (`customers` → `customer_id`). If it is not, it logs a WARNING and still uses
the first column. The values must be unique and non-empty: the load fails in its transaction if they are not, and the
PK constraint itself also rejects duplicates. Composite keys are not supported (not needed).

**M4.2 Foreign keys – created dynamically by naming convention.**
- Rule: a non-PK column named `X` becomes an FK to table `T` if `X` is the PK column of `T` in the **same load set**
  and both inferred types are integer. In our data this gives exactly `orders.customer_id → customers` and
  `orders.product_id → products`.
- Action: `ON DELETE NO ACTION` (default). The simulator never deletes parents, so an accidental parent delete must fail
  loudly and not cascade into orders.
- Plus one B-tree index per FK column (`<table>_<column>_idx`). PG does not index FK columns automatically. The index
  keeps FK checks and the simulator's "random order of a customer/product" lookups cheap as `orders` grows by 30k
  rows/day.
- **Load / create order = topological order of the FK graph**, derived from **all headers first** (read all 3
  headers before creating anything). Parents come first: `customers`, `products`, then `orders`. Alphabetical order
  (`customers, orders, products`) would fail on the FK to `products`. A cycle → fail fast. `RESET_DATA` drops in
  reverse order (block 2 uses `CASCADE`, which is also fine).
- Why dynamic FKs and not "no FKs": AC11 tests orphan FKs, and real constraints make the DB enforce that rule for free.
  The cost is one naming rule, which our headers already follow.

**M4.3 New `order_id` values – recommendation: identity column, not `max + 1`.** **→ ADR**
- DDL rule: every single-column integer PK is created as `GENERATED BY DEFAULT AS IDENTITY`. `BY DEFAULT` (not
  `ALWAYS`) lets the seed load insert the CSV ids explicitly.
- After the seed step, on **every** start, the simulator runs
  `SELECT setval(pg_get_serial_sequence('<t>','<pk>'), GREATEST((SELECT coalesce(max(<pk>),0) FROM <t>), <last_value of the sequence>))`.
  This advances the sequence past 1120 and never moves it backwards.
- New orders: `INSERT … RETURNING order_id` without an `order_id` value.
- Why it matters for CDC: `max + 1` **re-uses an id** when the highest order was purged (CANCELLED, then purged before a
  newer order exists; most likely after a restart following a long stop). Downstream the same key would then mean two
  different business orders: bronze history mixes them, the silver MERGE resurrects a deleted key, and the gold fact
  overwrites a cancelled order with a new one. A sequence never re-issues a value. Gaps after rollbacks are harmless.
- `RESET_DATA`: `DROP TABLE` also drops the owned sequence. Recreate + `setval` puts it back to 1120. The downstream
  reset rule from block 3 applies in any case (ids 1121+ will be issued again).
- Note: PG 16 logical decoding does not stream sequence changes, so the sequence produces no CDC events. Only the rows
  do.
- Single writer: with only one simulator process, `max + 1` would have no race condition. The re-use problem above is
  still enough reason to prefer identity.
- Spec wording impact: see "Issues for the analyst" I1.

**M4.4 Natural keys (`customers.email`, `products.sku`)** are **not** enforced with `UNIQUE` in Task 1. A generic rule
cannot tell "unique by business rule" from "unique by chance in 60 rows" (e.g. `signup_ts`). The simulator never inserts
customers or products and never changes `email` / `sku`, so uniqueness from the seed cannot break. The gold dims treat
them as attributes. (Optional hardening via an explicit, documented list of unique columns in simulator config → ADR,
low priority.)

### M5. History and CDC rules

**M5.1 `REPLICA IDENTITY FULL` on all 3 tables** – recommended, set by the simulator right after `CREATE TABLE`.
**→ ADR** (shared with Task 2).
- With the default identity, an UPDATE's `before` is NULL and a DELETE's `before` has only the PK. With `FULL`, both carry
  the whole old row. That makes it possible to (a) rebuild the status history `before.status → after.status` from bronze
  alone, (b) see old vs new price/city, and (c) keep the content of a purged order in its `op=d` event (audit).
- Cost: larger WAL per UPDATE/DELETE. At about 60 DML/min with rows under 200 bytes this is negligible.
- Check after creation: `SELECT relname, relreplident FROM pg_class WHERE relname IN ('customers','products','orders')` → `f` for all three.

**M5.2 `updated_ts` maintenance**
- Only `orders` has `updated_ts`. The simulator sets it **explicitly in the same statement** as the status change, using
  the DB clock: `UPDATE orders SET status = $new, updated_ts = now() WHERE order_id = $id AND status = $old`. The
  `AND status = $old` guard makes the transition atomic: 0 rows updated → log and skip, never a wrong transition.
- No trigger. A trigger would be hand-written DDL (against the "no DDL" goal), and only the simulator writes anyway.
- INSERT sets `order_ts = updated_ts = now()`. The DB clock is used for both, so `updated_ts ≥ order_ts` (AC11) holds
  even if the host and container clocks differ.
- `CANCELLED` and `DELIVERED` are final. So for a cancelled order `updated_ts` = cancellation time and never changes
  again, which makes it a valid basis for the purge age (block 2).
- `customers` and `products` have no `updated_ts` (not in the CSV, and columns come only from the header). Their change
  time downstream is the Debezium `source.ts_ms` (commit time). That is enough for SCD and auditing.

**M5.3 Each event type as row changes** (`op` = Debezium operation code; `before` assumes REPLICA IDENTITY FULL)

| Event | Table | SQL | `op` | `before` | `after` | Columns changed |
|---|---|---|---|---|---|---|
| Seed load | all 3 | INSERT (one transaction per table) | `c` (or `r` if the Task 2 snapshot runs after the load) | null | full row | – |
| New order | orders | INSERT | `c` | null | full row, `status=NEW`, `order_ts = updated_ts` | – |
| Status advance / cancel | orders | UPDATE | `u` | full old row | full new row | `status`, `updated_ts` only |
| Customer change | customers | UPDATE | `u` | full old row | full new row | `city` **or** `is_active` |
| Product change | products | UPDATE | `u` | full old row | full new row | `unit_price` **or** (`stock_qty` + `is_available`) |
| Purge | orders | DELETE | `d` (+ tombstone with null value, if enabled in Task 2) | full old row (`status=CANCELLED`) | null | – |

Not produced (by design): DELETE of customers/products, UPDATE of a PK, UPDATE of `order_ts`, `quantity`, `unit_price`,
`total_amount`, `customer_id`, `product_id` (an order line is immutable except for its lifecycle).

**M5.4 History rule per layer**

| Layer | `customers` | `products` | `orders` |
|---|---|---|---|
| PostgreSQL | overwrite (current state) | overwrite | overwrite + hard delete on purge |
| bronze | append-only event log | append-only event log | append-only event log |
| silver | SCD1 (MERGE by PK, delete applied) | SCD1 | SCD1 (MERGE by PK, delete applied) |
| gold | SCD1 dim (M8) | SCD1 dim | accumulating-snapshot fact, **purge ignored** (M8) |

### M6. Naming standard

| Object | Rule | Examples |
|---|---|---|
| Everything | `snake_case`, lower case ASCII, no quotes needed, English | `payment_method` |
| PG tables (source) | plural noun = CSV file name | `customers`, `orders` |
| Primary key | `<entity singular>_id` | `customer_id`, `order_id` |
| Foreign key | same name as the referenced PK | `orders.customer_id` |
| Timestamps | suffix `_ts`, always `TIMESTAMPTZ` / UTC. `_at` is not used | `order_ts`, `updated_ts`, `signup_ts` |
| Dates (gold) | suffix `_date`; date keys `_date_key` (int `yyyymmdd`) | `order_date`, `order_date_key` |
| Booleans | prefix `is_` | `is_active`, `is_gift` |
| Stock-like counters | suffix `_qty` | `stock_qty` |
| Line measure | `quantity` is allowed as the single line quantity of an order (see I3) | `orders.quantity` |
| Money | `unit_price` (per unit), `<x>_amount` (computed totals); currency implicit EUR (D1) | `total_amount` |
| Physical units | unit suffix | `weight_kg` |
| Enumerations | `TEXT` values. Status is UPPER case, other codes as in the seed (documented, not changed) | `status='PAID'`, `payment_method='card'` |
| Indexes / constraints | `<table>_<column>_idx`, `<table>_pkey` (PG default), `<table>_<column>_fkey` (PG default) | `orders_customer_id_idx` |
| Technical CDC columns (bronze/silver) | prefix `cdc_` or `ingest_`, no leading underscore | `cdc_op`, `cdc_source_ts`, `cdc_lsn`, `ingest_ts` |
| Lake paths | `s3a://lake/<layer>/<table>`; gold uses `dim_<entity>`, `fact_<process>`, `agg_<topic>` (singular) | `gold/dim_customer`, `gold/fact_orders` |

`fact_orders` keeps the plural name of the reference lab on purpose, so the project matches the course material.

### M7. Source-to-target mapping

Topic names assume the Debezium default `<topic.prefix>.public.<table>`, with the prefix decided in Task 2 (e.g.
`shop`). Debezium/AVRO types assume the M2 model. Lake columns are the silver names; gold usage is in M8.

| CSV column | PG column / type | Debezium AVRO type (Task 2) | Silver (Spark) | Gold usage |
|---|---|---|---|---|
| customers.customer_id | customers.customer_id INTEGER PK | `int` (also in the key schema) | IntegerType | `dim_customer.customer_key` |
| customers.first_name, last_name | TEXT | `string` | StringType | `dim_customer.customer_name` = `concat_ws(' ', …)` or initials (masking → ADR Task 4/5) |
| customers.email | TEXT | `string` | StringType (optionally `sha2(lower(email),256)`) | not in gold (or hashed) |
| customers.city | TEXT NULL | `["null","string"]` | StringType nullable | `dim_customer.city` (NULL → `'Unknown'` in gold) |
| customers.country | TEXT | `string` | StringType, `upper()` | `dim_customer.country` |
| customers.is_active | BOOLEAN | `boolean` | BooleanType | `dim_customer.is_active` |
| customers.signup_ts | TIMESTAMPTZ | `string` (`io.debezium.time.ZonedTimestamp`, ISO-8601) | `to_timestamp` → TimestampType | `dim_customer.signup_date` |
| products.product_id | INTEGER PK | `int` | IntegerType | `dim_product.product_key` |
| products.sku, product_name, category | TEXT | `string` | StringType | `dim_product.*` |
| products.unit_price | NUMERIC(10,2) | depends on `decimal.handling.mode` **→ ADR Task 2**: `precise` → `bytes` + logicalType `decimal(10,2)`; `string` → `string` | DecimalType(10,2) (cast if string) | `dim_product.list_price` (current; **not** used for revenue) |
| products.weight_kg | NUMERIC(10,3) | as above, `decimal(10,3)` | DecimalType(10,3) | `dim_product.weight_kg` |
| products.stock_qty | INTEGER | `int` | IntegerType | not in gold (operational) |
| products.is_available | BOOLEAN | `boolean` | BooleanType | `dim_product.is_available` |
| products.created_ts | TIMESTAMPTZ | ZonedTimestamp `string` | TimestampType | – |
| orders.order_id | INTEGER PK | `int` | IntegerType | `fact_orders.order_id` (degenerate dimension) |
| orders.customer_id / product_id | INTEGER FK | `int` | IntegerType | `fact_orders.customer_key` / `product_key` |
| orders.quantity | INTEGER | `int` | IntegerType | measure `quantity` |
| orders.unit_price / total_amount | NUMERIC(10,2) | as products.unit_price | DecimalType(10,2) | measures `unit_price`, `total_amount`; `revenue_amount` = `total_amount` if status ≠ CANCELLED else 0 |
| orders.status | TEXT | `string` | StringType | degenerate `status`, `is_cancelled` flag |
| orders.payment_method | TEXT | `string` | StringType | degenerate `payment_method` |
| orders.is_gift | BOOLEAN | `boolean` | BooleanType | flag |
| orders.order_ts | TIMESTAMPTZ | ZonedTimestamp `string` | TimestampType | `order_ts`, `order_date_key` = `yyyyMMdd(order_ts UTC)` |
| orders.updated_ts | TIMESTAMPTZ | ZonedTimestamp `string` | TimestampType | `status_ts` (last change) |
| (envelope) `op`, `ts_ms`, `source.ts_ms`, `source.lsn`, `source.txId` | – | Debezium envelope | bronze: `cdc_op`, `cdc_ts`, `cdc_source_ts`, `cdc_lsn`, `cdc_tx_id`; silver keeps `cdc_op`, `cdc_source_ts`, `cdc_lsn` for ordering | – |

Decimal note for the architect (**→ ADR Task 2**): the CLAUDE.md pitfall (bytes-encoded decimals) is about
**unconstrained** `NUMERIC`, which Debezium sends as a `VariableScaleDecimal` struct. Our columns have a fixed
`(p,s)`, so `precise` produces a standard AVRO `decimal(10,2)` logical type that Spark `from_avro` and fastavro decode
exactly. Both `precise` and `string` are acceptable. **`double` is not acceptable** for money (block 3).

**Lake placement (direction for Tasks 4–5)**

| Layer | Objects | Why |
|---|---|---|
| `bronze/customers`, `bronze/products`, `bronze/orders` | one row per Kafka message: `cdc_op`, `before` (struct), `after` (struct), `cdc_source_ts`, `cdc_lsn`, `cdc_tx_id`, Kafka `topic/partition/offset`, `ingest_ts`. Append-only, partitioned by `ingest_date` | Raw and auditable: keeps `op` (CLAUDE.md), keeps purged orders and full status history, and is replayable when silver/gold logic changes |
| `silver/customers`, `silver/products`, `silver/orders` | current row per PK with the M2 types, MERGE in `foreachBatch` (latest per key by `cdc_lsn`; `d` → delete; out-of-order guard: update only if incoming `cdc_lsn` > stored) | Clean typed current state = a mirror of PG; easy to check against PG |
| `gold/dim_customer`, `gold/dim_product`, `gold/dim_date`, `gold/fact_orders`, `gold/fact_order_status_change` (optional), `gold/agg_daily_sales` | star schema + KPI aggregate (M8) | Business-facing; the KPIs of block 1 |

### M8. Gold star schema (consistent with `reference/spark-minio-starschema-lab.md`)

The lab uses `dim_customer` (key = `customer_id` as `customer_key`), `dim_date` (`date_key` = `yyyyMMdd` int, `year`,
`month`) and `fact_orders` (`order_id`, `customer_key`, `date_key`, amount). This model keeps those names and keys and
adds `dim_product`.

```
            dim_date ─┐
                      │ order_date_key
 dim_customer ── customer_key ── fact_orders ── product_key ── dim_product
                                   (order_id, status, payment_method = degenerate dims)
```

| Table | Grain | Key | Columns | History |
|---|---|---|---|---|
| `dim_customer` | one row per customer | `customer_key` (= `customer_id`, as in the lab) | `customer_name` (or initials, masking → ADR), `city` (NULL → `Unknown`), `country`, `is_active`, `signup_date` | **SCD1** |
| `dim_product` | one row per product | `product_key` (= `product_id`) | `sku`, `product_name`, `category`, `list_price`, `weight_kg`, `is_available` | **SCD1** |
| `dim_date` | one row per calendar day (UTC) | `date_key` int `yyyyMMdd` | `date`, `year`, `quarter`, `month`, `day`, `day_of_week`, `is_weekend` | static. Generated for a fixed range (2024-01-01 … 2027-12-31), not derived from orders as in the lab, so a streaming fact never points to a missing date |
| `fact_orders` | one row per order (accumulating snapshot) | `order_id` | `customer_key`, `product_key`, `order_date_key`, `order_ts`, `status_ts`, `status`, `payment_method`, `is_gift`, `is_cancelled`, `quantity`, `unit_price`, `total_amount`, `revenue_amount` | MERGE on `order_id`; **`op=d` (purge) is ignored** |
| `fact_order_status_change` (optional) | one row per status transition | (`order_id`, `cdc_lsn`) | `from_status`, `to_status`, `change_ts`, `change_date_key` | append-only from bronze `orders` `op=u` |
| `agg_daily_sales` | one row per `order_date_key` | `order_date_key` | `orders_cnt`, `cancelled_cnt`, `cancellation_rate`, `revenue_amount` | recomputed |

Modelling decisions:
- **SCD1, not SCD2, for both dims.** The KPIs group by `category` and `country`, and the simulator never changes either
  of them (it only changes `city`, `is_active`, `unit_price`, `stock_qty`, `is_available`). So SCD1 gives historically
  correct KPIs. Revenue uses `orders.unit_price` (stored on the fact), so a price history in `dim_product` is not
  needed for revenue. An SCD2 price history can be built later from bronze `products` (`valid_from = cdc_source_ts`)
  if wanted. Natural ids used as dim keys (as in the lab) are fine for SCD1. An SCD2 version would need a surrogate key.
- **Purge is housekeeping, not a business event.** Silver mirrors PG (the delete is applied). If gold were rebuilt only
  from silver `orders`, purged cancellations would disappear and the **cancellation rate (block 1 KPI) would be
  understated**. So `fact_orders` applies `c`/`u`/`r` and ignores `d` (or rebuilds from bronze). **→ ADR (Task 4/5).**

### M9. AVRO schema evolution (Schema Registry, default compatibility `BACKWARD`)

Schemas are derived by Debezium from the PG table, so a schema change happens only when the table DDL changes. In this
project that means `RESET_DATA=true` with a changed CSV, or a manual `ALTER`. Subjects: `<topic>-key`, `<topic>-value`.

| Change in PG | AVRO effect | BACKWARD-safe? |
|---|---|---|
| Add a **nullable** column | new optional field `["null", T]` with default `null` | **Yes** |
| Add a **NOT NULL** column without a DB default (what M3 infers for a fully populated new CSV column) | new required field without a default | **No** – registration fails, the connector stops |
| Drop a column | field removed | Yes under BACKWARD (readers ignore it), but downstream code that selects it breaks |
| NOT NULL → nullable | `T` → `["null", T]` | Yes |
| nullable → NOT NULL | `["null", T]` → `T` | No |
| `INTEGER` → `BIGINT` | `int` → `long` (AVRO promotion) | Yes |
| `BIGINT` → `INTEGER`, `NUMERIC` → `TEXT`, any other type change | incompatible type | No |
| `NUMERIC(10,2)` → `NUMERIC(12,2)` (precision) or scale change | decimal logical-type params change | No (treat as breaking; with `string` mode it is invisible to AVRO but still changes values) |
| Rename a column / table | drop + add / new topic | No (new subject) |

Rule: a schema change goes together with the downstream reset described in block 3 (delete topics + subjects, bronze/
silver/gold paths **and** their checkpoints). This avoids the NOT NULL trap above. Safe in-place evolution is limited to
"add a nullable column".

### M10. Data-quality rules and who enforces them

| # | Rule | Enforced by DB (Task 1) | Enforced by simulator | Verified by |
|---|---|---|---|---|
| Q1 | PK unique and not null | **yes** (PK) | – | AC6 |
| Q2 | `orders.customer_id`, `orders.product_id` exist in the parents | **yes** (FK, M4.2) | picks existing ids | AC11 |
| Q3 | Mandatory columns not null | **yes** (NOT NULL from inference) | – | AC8 (the only NULLs are in `city`) |
| Q4 | `status ∈ {NEW, PAID, SHIPPED, DELIVERED, CANCELLED}` | optional CHECK **→ ADR** | yes (constants) | AC11 |
| Q5 | Allowed transitions only (lifecycle table) | not expressible as CHECK (needs a trigger, rejected) | yes (transition map + `AND status = $old` guard) | AC21 |
| Q6 | `total_amount = quantity × unit_price` | optional CHECK **→ ADR** | yes, computed in `Decimal` and rounded to 2 dp (`quantize`, ROUND_HALF_UP) | AC11 |
| Q7 | `quantity > 0`, `unit_price > 0`, `total_amount > 0` | optional CHECK **→ ADR** | yes | – |
| Q8 | `updated_ts ≥ order_ts` | optional CHECK **→ ADR** | yes (DB `now()`) | AC11 |
| Q9 | New orders only for `is_active` customers and `is_available` products | no (point-in-time rule, not a row invariant) | yes | log review |
| Q10 | Purge deletes only `CANCELLED` with `updated_ts < now() - SIM_PURGE_AFTER_SEC` | no | yes (condition in the DELETE's `WHERE`, not only in Python) | AC12 |
| Q11 | `is_available = (stock_qty > 0)` | optional CHECK **→ ADR** | yes (set in the same UPDATE) | – |
| Q12 | `stock_qty ≥ 0`, `products.unit_price ≥ 0.01` | optional CHECK **→ ADR** | yes (clamp, see I4) | – |
| Q13 | `email`, `sku` unique | no (M4.4) | never changed / inserted | – |
| Q14 | Seed CSV conforms to the contract (header names, PK not empty/unique, types) | partly (PK) | yes, fail fast on load | AC3, AC5 |

Recommendation for the ADR: in Task 1 the DB enforces only the **structural** rules (Q1–Q3), which come out of the
generic DDL. Business rules (Q4–Q12) are enforced by the simulator and verified by AC11/AC12/AC21. Business CHECKs
would need a hand-written per-table rule list, which weakens the "no hand-written DDL" proof (KPI block 1). If the
architect wants defence in depth, they should be a small, explicit, documented constraint list applied after the
generic create (still no `.sql` files, AC4).

### Issues for the analyst (approved blocks not changed; to fix or confirm)

| # | Severity | Where | Issue | Proposal |
|---|---|---|---|---|
| I1 | medium (depends on the ADR) | Block 2 "Startup" step 4, simulation table "New order", AC14 | The spec says `order_id = max + 1`. M4.3 recommends an identity sequence because `max + 1` can re-use the id of a purged order. | If the ADR accepts identity: change the wording to "next value of the `order_id` identity (always greater than any id issued before)". AC14 stays testable: the first new id is > the `max(order_id)` before the restart. |
| I2 | medium | Block 2 "Startup" step 3 ("For each CSV") | Iterating the files alphabetically (`customers, orders, products`) fails on the FK to `products`. | State: "in FK dependency order (parents first), derived from the headers" (M4.2). |
| I3 | nit | `orders.quantity` | Breaks the `_qty` suffix used for `stock_qty`. | Keep `quantity` (clear business term, matches the KPI text). The naming standard M6 allows it as the line measure. No CSV change. |
| I4 | low | Simulation table "Product change" | (a) ±10 % price changes are an unbounded random walk: about 60 price changes per product per day let prices drift far from realistic values within days. (b) The size of the `stock_qty` change is not specified and could go negative. (c) New orders do not decrease stock (fine, but say so). | (a) Clamp the price to `[0.5 ×, 2 ×]` of the seed price and `≥ 0.01`. (b) The new stock is a random value in 0–500 (or ±delta clamped at 0). (c) Add a sentence "stock is not decremented by orders (simplification)". |
| I5 | low (affects Task 5) | Block 4 "silver … deletes applied" + block 1 KPI "cancellation rate" | If gold is built from silver only, purged cancellations disappear and the cancellation rate is understated. | Add to block 4: gold `fact_orders` ignores purge deletes (M8), **→ ADR Task 4/5**. |
| I6 | info | Block 3 type table | Precision rule: `p = max(10, i + s)` is now defined in M3. AC5 is unchanged. | None (confirm). |
| I7 | info | AC5 | The identity column does not change `data_type` (`integer`). AC5 still passes. | None. |

### Decisions for the data-architect (→ ADR)

| # | Topic | Modeler recommendation |
|---|---|---|
| A1 | `order_id` generation | identity `GENERATED BY DEFAULT` on integer PKs + `setval(GREATEST(max, last_value))` on start (M4.3) |
| A2 | `REPLICA IDENTITY FULL` | yes, all 3 tables, set by the simulator after CREATE (M5.1) |
| A3 | Dynamic FKs + FK indexes | yes, by the naming rule in M4.2, `ON DELETE NO ACTION` |
| A4 | `INTEGER` vs `BIGINT` | `INTEGER` with range fallback (M2/M3) |
| A5 | Business CHECK constraints | not in Task 1; simulator-enforced (M10). Optional explicit list if defence in depth is wanted |
| A6 | `decimal.handling.mode` (Task 2) | `precise` or `string`, never `double` (M7 note) |
| A7 | Gold: purge handling, SCD1 dims, masking of PII in `dim_customer` (Task 4/5) | ignore `op=d` in `fact_orders`; SCD1; drop email and use initials |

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
| AC14 | Idempotent restart: no duplicate seed load, no crash, ids keep increasing | Restart as stop + start, so nothing is written between the snapshot and the restart: `docker compose stop simulator`; `OLD_MAX=$(PSQL "SELECT max(order_id) FROM orders")`; `T=$(date -u +%Y-%m-%dT%H:%M:%SZ)`; `docker compose start simulator`; `sleep 30`; then AC7 + `docker compose logs simulator --since "$T" \| grep -E 'seed skipped\|INSERT order' \| head -4` | still `60\|40`; the first 3 lines are `seed skipped for <table>: table not empty` (one per table); the first `INSERT order <id>` line has `<id> > $OLD_MAX`. Lines from before the restart cannot match, because `--since "$T"` starts after the old process stopped (D8) |
| AC15 | `RESET_DATA=true` reloads the seed | `PSQL "UPDATE customers SET city='RESET-CHECK' WHERE customer_id=1"`; `RESET_DATA=true docker compose up -d --force-recreate simulator`; then `docker compose logs simulator \| grep -E 'dropped\|loaded'` and `PSQL "SELECT count(*) FROM customers WHERE city='RESET-CHECK'"`; afterwards recreate without the variable | log has `RESET_DATA=true: dropped 3 tables` and the 3 `loaded …` lines; query returns `0` |
| AC16 | `SIM_MAX_EVENTS` limits the run and does not cause a restart loop | `SIM_MAX_EVENTS=50 docker compose up -d --force-recreate simulator`; wait 90 s; `docker compose logs simulator \| grep 'reached SIM_MAX_EVENTS'`; `docker compose ps simulator`; `PSQL "SELECT sum(n_tup_ins+n_tup_upd+n_tup_del) FROM pg_stat_user_tables"` twice, 30 s apart | one line `reached SIM_MAX_EVENTS=50, simulation stopped`; container `running` (restart count unchanged); the two sums are equal |
| AC17 | Demo mode is faster | `SIM_MODE=demo docker compose up -d --force-recreate simulator`; wait 70 s; `docker compose logs simulator \| grep config:` and `docker compose logs --since 60s simulator \| grep -cE 'INSERT\|UPDATE\|PURGE'` | config line shows `mode=demo interval=0.2s purge_after=60s`; count ≥ 200 (nominal about 300; normal mode gives about 60) |
| AC18 | Explicit values override mode defaults; invalid config fails fast | (a) `SIM_MODE=demo SIM_INTERVAL_SEC=0.5 docker compose up -d --force-recreate simulator` → config line; (b) `SIM_MODE=fast docker compose run --rm simulator` | (a) `mode=demo interval=0.5s purge_after=60s`; (b) exits non-zero with an error naming `SIM_MODE` and the allowed values |
| AC19 | Clean start works | `docker compose down -v && docker compose up -d --build`, then AC1–AC10 | all pass with no manual steps |
| AC20 | Config only via env, no secrets in code; all variables in the env table are read | `grep -rn "change-me\|password=" simulator/`; `grep -c "SIM_MODE\|SIM_INTERVAL_SEC\|SIM_MAX_EVENTS\|SIM_PURGE_AFTER_SEC\|RESET_DATA" simulator/*.py` | no hard-coded credentials; all 5 simulator variables present |
| AC21 | Status transitions follow the lifecycle | `docker compose logs simulator \| grep -oE '[A-Z]+ → [A-Z]+' \| sort \| uniq -c` | only `NEW → PAID`, `NEW → CANCELLED`, `PAID → SHIPPED`, `PAID → CANCELLED`, `SHIPPED → DELIVERED` |
| AC22 | Open orders do not grow without bound; the oldest are served first (D7) | `SIM_MODE=demo docker compose up -d --force-recreate simulator`; wait 10 min; `PSQL "SELECT count(*), coalesce(extract(epoch FROM now() - min(order_ts))::int, 0) FROM orders WHERE status IN ('NEW','PAID','SHIPPED')"`; afterwards recreate without `SIM_MODE` | open count `< 60` (expected: a handful; with the old 35/46 weights it would be about 500 after 10 min of demo); oldest open order age `< 300` s (all 24 seed open orders from 2025 have been advanced) |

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
- [x] Block 5 Acceptance and operations – 22 testable criteria with commands, refresh/latency
- [x] Source data exists in `data/` (3 CSVs, FKs checked: all `orders.customer_id` ∈ 1–60, all `orders.product_id` ∈ 1–40)
- [x] Nothing contradicts `docs/TASKS.md` or `CLAUDE.md`
- [x] Open questions answered by Head of Data (see "Decisions (Head of Data)", 2026-11-24)
- [x] `## Data model` section filled by data-modeler (2026-11-24; 7 issues for the analyst, 7 decisions for the architect)
- [ ] ADR for Task 1 decisions by data-architect

---

## Decisions (Head of Data) – 2026-11-24

| # | Question | Decision | Where applied |
|---|---|---|---|
| D1 | Business domain and simplifications | **Approved as proposed:** online shop, one product per order (no `order_items`), single currency EUR | Block 2 "Simplifications" |
| D2 | `TIMESTAMP` vs `TIMESTAMPTZ` | **Approved as proposed:** `TIMESTAMPTZ`; CSV values without a zone are read as UTC | Block 2 CSV contract, block 3 type table, AC5 |
| D3 | Restart behaviour | **Approved with an addition:** skip the seed load for any table that already has rows. **New:** `RESET_DATA` (default `false`); `true` drops the 3 tables and reloads the seed CSVs | Block 2 "Startup behaviour", env table, AC14, AC15 |
| D4 | Hard DELETE of cancelled orders | **Changed:** cancellation is a normal UPDATE `status='CANCELLED'` and stays in history. Separately and rarely, a **purge** event hard-deletes one cancelled order older than `SIM_PURGE_AFTER_SEC` (default 300 s; 60 s in demo). Weights changed: status advance 46 %, product change 8 %, purge 3 % (was delete 5 %). *Weights superseded by D7.* | Block 2 lifecycle, simulation table, AC12, AC13 |
| D5 | Simulation pace and limits | **Changed:** pace and limit set via env – `SIM_INTERVAL_SEC` (default 1), `SIM_MAX_EVENTS` (default 0 = no limit; on reaching it the simulator stays idle and does not exit), `SIM_MODE=normal\|demo` (demo: 0.2 s interval, 60 s purge age; explicit values override) | Block 2 "Run modes and limits", env table, AC16–AC18 |
| D6 | Postgres schema | **Approved as proposed:** `public` | AC4–AC6 |
| D7 (2026-11-24, after the Task 1 release) | Status changes could not keep up with new orders (35/46 weights: needed 55 status changes/min, had 28) | **Changed:** weights are now new order 20 %, status change 65 %, customer change 6 %, product change 6 %, purge 3 % (supersedes the weights in D4). Status change is **oldest-first**: pick uniformly (seeded RNG) among the 5 oldest open orders by `order_ts, order_id`. Capacity is 39 against a need of 31.6 status changes/min, so there is no drift | Block 2 simulation table, oldest-first rule, steady-state arithmetic; AC22 |
| D8 (2026-11-24, after the Task 1 release) | AC14 picked up pre-restart inserts via `--since 1m` | **Changed:** AC14 captures a timestamp right before the restart and uses `docker compose logs --since "$T"`. The restart is done as stop + start, so the `max(order_id)` snapshot and `$T` are both taken while the simulator is stopped | AC14 |
| D9 (2026-11-24) | SELinux label for the `./data` bind mount | **Changed:** the `./data` bind mount uses the shared SELinux label `:z` (`./data:/data:ro,z`), because several containers or stacks may read the CSVs; see the ADR 0001 amendment | Env table (`DATA_DIR`) |

## Open questions

None for the Head of Data. Technical points left to design (block 4 notes): PK and FK detection rule for the dynamic
DDL, `INTEGER` vs `BIGINT`, and `REPLICA IDENTITY FULL` → `data-modeler` / `data-architect`. `order_id` generation is
decided (identity, ADR 0001).
