# Task 7 – Dashboard: Streamlit on the gold layer (read-only, auto-refresh)

| | |
|---|---|
| Author | `analyst` (stages 1 Discover, 2 Specify), 2026-12-06 |
| Status | **READY** – the Head of Data answered Q1–Q9 on 2026-12-06: all as recommended (Q1 a, Q2 a, Q3 a, Q4 a, Q5 a, Q6 a, Q7 b, Q8 a, Q9 a), plus two additions: the Q4 panel is named **"Status distribution"** (not "funnel"), and the Q9 page shows the **data date range** (new F14, M11). See "Head of Data decisions" |
| Branch | `task-7-dashboard` (from `main` 94de93a; Tasks 1–6 merged and released) |
| Course guide | `docs/TASKS.md` Task 7: "Streamlit service `dashboard` (127.0.0.1:8501) reading gold Delta tables from MinIO via the `deltalake` library with a dedicated read-only MinIO access key. Shows: KPI tiles (revenue, orders, avg order value, cancellation rate), revenue over time, revenue by product category and customer country (fact_orders joined with dims), live order flow per minute, status funnel, data freshness. Auto-refresh. Part of docker compose, healthcheck, pinned versions, README section, smoke test section. No changes to Tasks 1–6 data contracts." |
| CLAUDE.md DoD | Task 7 text (same as above) + conventions: pinned image and package versions (never `:latest`, never bitnami), healthcheck, `restart: unless-stopped`, one network, loopback host port, config only from env, no secrets in git/logs, `:z`/`:Z` on bind mounts, Python 3.11 with type hints |
| Lectures | `reference/lecture-02-*` slide 16 "Flow B: reports and dashboards" (Connect → Metrics → Visualise → Validate → Release; "KPIs as agreed in the spec, one definition each"; "reconcile numbers, user acceptance test"; review checks "metric equals spec, filters, access, load time"; gate "peer and business sign-off"), slide 11 definition of ready (5 blocks) |
| Depends on | Task 5 gold contract (`docs/specs/task-5.md` `## Data model` L6–L9, L11), Task 4 S9 (`agg_order_flow_1m`), Task 1 block 1 KPI definitions, Task 6 conventions and tooling (`make env`, `make check`/`compose_check.py`, `make status`, `make test`, CI, `infra/fingerprint.sh`, B1 = random MinIO access keys), ADR 0005 §2 (MinIO users/policies via `minio-init`), ADR 0005 probe D13 (`deltalake` 1.6.6 reads our tables) |
| Wording note | The course guide's "status funnel" is satisfied by the **Status distribution** panel (M10): it shows the current status of every order, not transitions (Head of Data, Q4 addition). The UI language is **English** |
| Next stage | `data-modeler` (`## Data model`: metric layer = one definition per KPI on gold columns, freshness signals, read set) → `data-architect` (ADR 0007: image, versions, read path, MinIO policy, refresh/caching, health, test mechanism) |

## Discovery findings (what is in the lake today, what must be built)

Method: read `CLAUDE.md`, `docs/TASKS.md`, specs task-1/4/5/6 (gold contract, S9, Task 6 F1/F7/F13 and D1), ADR 0005/0006
(relevant sections), `spark/app/gold.py`, `spark/app/aggregate.py`, `spark/app/config.py`, `docker-compose.yml`,
`infra/minio/minio-init.sh` + `lake-rw-policy.json`, `infra/make_env.py`, `.env.example`, `Makefile`,
`infra/smoke_test.sh`, README "Reading data from MinIO" / "Upgrading", the Task 6 release report and
`reference/lecture-02-*`. `.env` was not read. Nothing was started, stopped or changed.

| Item | State | Consequence for Task 7 |
|---|---|---|
| Gold star schema `gold/{dim_customer, dim_product, dim_date, fact_orders, agg_daily_sales}` | **Have.** Gold batch service, full overwrite of each table every `GOLD_INTERVAL_SEC` (300 s), one Delta commit per table, write order dims → fact → agg (L9). Unknown members `-1` in both dims. `dim_customer` is masked (initials, no email) | Every order-based KPI can be computed from `fact_orders` (+ dims) **without a contract change** (block 2 metric table) |
| `gold/agg_order_flow_1m` | **Have.** Written by the **streaming** job, append-only, exactly-once, one row per **closed** 1-min window of commit time that had ≥ 1 non-snapshot orders event; final ≈ `window_end` + 2 min watermark + ≤ 2 triggers (≈ 3 min behind real time); minutes without events have **no row** | "Live order flow per minute" = this table; the page must fill empty minutes with 0 and say that the newest minute is ~3 min old |
| Revenue / cancellation definitions | **Have, binding.** Task 1 block 1: revenue = sum of `total_amount` of non-cancelled orders; cancellation rate = CANCELLED / all orders. Gold L7: `revenue_amount` = `total_amount` if `status <> 'CANCELLED'` else 0; purged orders stay in `fact_orders` (`is_purged`, always CANCELLED) so the rate is not understated | The dashboard reuses these definitions verbatim; "avg order value" is **not defined anywhere yet** (Q2) |
| Freshness signals inside gold | **Partly.** No gold table has a "loaded at" column except `agg_order_flow_1m.ingest_ts`. Available without a change: the Delta log commit timestamp of every table (`_delta_log`, readable with `deltalake` `history()`), `fact_orders.status_ts` / `order_ts` (data time), `agg_order_flow_1m.window_end` / `ingest_ts` | Freshness is computable without a contract change (M8, Q5) |
| `deltalake` (delta-rs) | **Tested once on the host** (ADR 0005 D13, README §5): `deltalake==1.6.6` reads every Spark-written table (protocol reader 1 / writer 2) with S3 options `AWS_ENDPOINT_URL`, `AWS_ALLOW_HTTP`; **known issue:** the `to_pyarrow_*` read paths abort the interpreter **at exit** (exit 134); `QueryBuilder` (DataFusion SQL) exits cleanly | The architect must pick a read path that does not crash a long-running server or its shutdown, and re-check the version (R1) |
| MinIO identities | **Have:** root user (console, `minio-init`, `make lake-ls`), Spark user `SPARK_S3_ACCESS_KEY` with policy `lake-rw` (read/write/delete on the whole bucket), both created idempotently by `minio-init`; access keys randomised by `make env` because of CVE-2026-41145 / -40344 (Task 6 B1) | **To build:** a third, **read-only** user for the dashboard and its policy, created by `minio-init` the same way. Reusing the Spark key would violate the task ("dedicated read-only key") |
| `.env` handling | `make env` creates `.env` with 5 generated values and **never touches an existing `.env`**; compose uses `${VAR:?…}` for required keys | New required keys for the dashboard make **every** `docker compose` command fail on an existing `.env` until the keys are added → upgrade path needed (Q7) |
| Compose / conventions | 12 services (10 long-running + 2 one-shots), anchor `x-service-defaults` (network `platform`, `restart: unless-stopped`, json-file 10m×3), `mem_limit` everywhere, project images `:1.0.0`, `compose_check.py` enforces it in `make check` + CI | The new `dashboard` service must pass the same check (13 services) |
| Memory | Task 6 release: stack simultaneous max 4 272 MiB with a gold run active; limit in T4-AC17/T5-AC21 = 6 144 MiB, both count **every** service of the project automatically | ≈ 1.8 GiB headroom; the dashboard must stay well inside it (N4) |
| `make status` | Generic over all compose services (health/restarts/OOM) plus pipeline freshness lines | The dashboard appears automatically as a service line; no new freshness line is required (Q8) |
| Smoke test | `infra/smoke_test.sh` (`make test`, ~9–12 min): Task 2–5 sections; a **quiet window** (simulator stopped) followed by one gold one-shot, in which T5-AC11/T5-AC12 reconcile gold with PostgreSQL exactly; T5-AC22 checks logs for secrets/PII | The `T7-` section reuses the quiet window (no extra simulator stop) for the number reconciliation |
| Dashboard code, image, service, README section, unit tests, CI job | **Does not exist** | **To build** |
| Data that does not exist in gold | per-order status **history** (when an order was paid/shipped), payment date, currency, cost/margin, sessions/visits | Not needed if Q2/Q3/Q4 follow the recommendations; otherwise out of scope (a contract change, see "Out of scope") |

---

## 1. Business goal and KPIs

**Business question.** "How is the shop doing right now, and can I trust the number?" Tasks 1–6 built a pipeline that
turns every change in the shop database into a reconciled star schema in the lake, but the only ways to see the result
are SQL one-liners (`make spark-sql`) and the MinIO console. Task 7 adds the **consumer end** of the platform (lecture 2,
Flow B): a self-refreshing **Streamlit dashboard** that reads **only the gold layer** with a **dedicated read-only
key**, shows the agreed shop KPIs with **one definition each**, shows the near-real-time order flow, and says how
fresh every number is. It proves that gold is a usable data product (contract → metric → visual → reconciled
number) and that a consumer can be given least-privilege access to it without touching Tasks 1–6.

**Users.** The Head of Data in the demo (opens `http://localhost:8501`, watches orders arrive and the KPIs move after
the next gold run); a grader / newcomer after "Deploy from scratch"; the team (freshness panel as a second operations
view next to `make status`). Single user machine, loopback only, no login (same access model as the MinIO console,
ADR 0002 §10).

**Decisions supported.** Is revenue growing; which product categories and customer countries drive it; are orders
being cancelled more often; does the order lifecycle flow (orders stuck in NEW/PAID); is the pipeline delivering
(freshness).

**Measurable outcome of Task 7:**

| KPI | Target | Checked by |
|---|---|---|
| Dashboard reachable after `docker compose up -d` with no manual step | service `dashboard` `(healthy)`, `GET http://127.0.0.1:8501/_stcore/health` = `ok`; host port bound to `127.0.0.1` only | T7-AC1, T7-AC2 |
| Least privilege | the dashboard key can list/read `gold/` and **nothing else**; any write/delete is denied; the root and Spark keys are not in the container | T7-AC4, T7-AC5 |
| Numbers equal the spec and the trusted source | on a quiet stack every KPI shown = the same KPI computed with Spark SQL on gold **exactly** (to the cent / 4 dp), and revenue / order count = PostgreSQL (via T5-AC12) | T7-AC7 |
| All required panels present | KPI tiles (4), revenue over time, revenue by category, revenue by country, order flow per minute, status distribution, data freshness, data date range | T7-AC8 |
| Robust on an empty / partial lake | right after a clean start (no gold yet) the page renders, shows "waiting for the first gold run" per panel, no traceback, service stays healthy | T7-AC9 |
| Auto-refresh | the page re-reads gold every `DASHBOARD_REFRESH_SEC` (default 30 s) without a click; a new gold run is visible ≤ refresh interval after its commit | T7-AC10 |
| Load time | first render ≤ 10 s, each refresh ≤ 5 s on the release stack (N2) | T7-AC11 |
| No regression, no contract change | `make test` ALL PASS incl. the new `T7-` section; Task 6 fingerprints B0 = B1; E0 diff empty | T7-AC14, T7-AC15 |
| Conventions | 13/13 services pass `make check`; CI green incl. the dashboard unit tests | T7-AC3, T7-AC13 |

---

## 2. Data needed and availability

### Read set (gold only; paths under `s3a://lake/` = `s3://lake/` for delta-rs)

| Table | Columns the dashboard needs (all exist today) | Writer, cadence | Availability |
|---|---|---|---|
| `gold/fact_orders` | `order_id`, `customer_key`, `product_key`, `order_date_key`, `order_ts`, `status_ts`, `status`, `is_cancelled`, `is_purged`, `total_amount`, `revenue_amount` | gold batch, full overwrite every ~300 s | **Have** |
| `gold/dim_product` | `product_key`, `category` (incl. `-1` → `Unknown`) | gold batch | **Have** |
| `gold/dim_customer` | `customer_key`, `country` (incl. `-1` → `Unknown`). **Not** `customer_name`, `city` (not needed, keep PII-adjacent columns off the screen) | gold batch | **Have** |
| `gold/dim_date` | `date_key`, `calendar_date` (zero-revenue days on the time axis) | gold batch | **Have** |
| `gold/agg_daily_sales` | `order_date_key`, `orders_cnt`, `cancelled_cnt`, `revenue_amount` – only if Q3 = b | gold batch | **Have** |
| `gold/agg_order_flow_1m` | `window_start`, `window_end`, `new_orders_cnt`, `new_orders_amount`, `to_paid_cnt`, `to_shipped_cnt`, `to_delivered_cnt`, `to_cancelled_cnt`, `purged_cnt`, `events_cnt`, `ingest_ts` | **streaming** job, append per closed window | **Have** |
| Delta log of each table read | latest version, commit `timestamp`, `operation` (`deltalake` `DeltaTable.version()` / `history()`) | – | **Have** (metadata, not a contract column) |
| `bronze/*`, `silver/*`, PostgreSQL, Kafka | **never read** by the dashboard (gold-only consumer; silver holds raw PII) | – | not needed |

### Metric definitions (one definition each; binding wording to be confirmed by the data-modeler)

Notation: `F` = the `fact_orders` snapshot read in this refresh. All times UTC. Amounts are `decimal` in gold; the page
rounds to 2 dp for display only (sums are exact before rounding).

| # | Metric (panel) | Definition on existing gold columns | Notes |
|---|---|---|---|
| M1 | **Revenue** (tile) | `sum(F.revenue_amount)` = sum of `total_amount` of all orders whose current `status <> 'CANCELLED'` | Task 1 block 1 + L7. Counts **NEW, PAID, SHIPPED, DELIVERED** (an unpaid NEW order counts – existing gold definition; Q1 = a, decided). Tile subtitle: "non-cancelled orders, incl. unpaid NEW". Purged orders are CANCELLED → contribute 0 |
| M2 | **Orders** (tile) | `count(*)` over `F` = every order ever created in the current key generation, incl. cancelled and purged | Same base as `agg_daily_sales.orders_cnt` summed |
| M3 | **Avg order value** (tile) | `M1 / count(*) FILTER (WHERE NOT is_cancelled)`; shown as `–` when the denominator is 0 | Was not defined in Tasks 1–6; **Q2 = a, decided**: revenue per non-cancelled order, so cancelled orders do not dilute it |
| M4 | **Cancellation rate** (tile) | `count(*) FILTER (WHERE is_cancelled) / count(*)` over `F`, shown as % with 2 dp; `–` when `count(*) = 0` | Task 1 block 1, purged included (A7). Equals `sum(cancelled_cnt)/sum(orders_cnt)` of `agg_daily_sales` – **not** the average of the daily `cancellation_rate` values |
| M5 | **Revenue over time** (line/bar chart) | per UTC day of `order_date_key`: `sum(revenue_amount)`; days in `dim_date` between the first and the last order day with no order shown as 0 | Revenue is attributed to the **order date**, not a payment date (none exists in gold). Source = `F` (**Q3 = a, decided**: same snapshot as the tiles, so the totals always add up); `agg_daily_sales.revenue_amount` is the cross-check in T7-AC7 (identical per day on a quiet stack, T5-AC12) |
| M6 | **Revenue by product category** (bar) | `F ⋈ dim_product ON product_key`, `sum(revenue_amount)` group by `category`, descending | Unknown member shown as `Unknown` (should be 0 rows on a quiet stack, L8). A fact key missing in the dim snapshot of this refresh (read race, R3) is also shown as `Unknown`, never dropped |
| M7 | **Revenue by customer country** (bar) | `F ⋈ dim_customer ON customer_key`, `sum(revenue_amount)` group by `country`, descending | same `Unknown` rule as M6 |
| M8 | **Data freshness** (panel) | per table read: (a) **gold batch** = age of the newest Delta commit of `fact_orders` (`now − commit timestamp`), status OK if ≤ `2 × GOLD_INTERVAL_SEC + 60 s` (= the gold healthcheck threshold, 660 s by default) else STALE; (b) **order flow** = age of `max(window_end)` of `agg_order_flow_1m` plus the age of its newest commit (= `max(ingest_ts)`); (c) **data time** = newest `status_ts` in `F`; (d) the page's own "last refreshed at" | A quiet source (simulator stopped) makes (b) and (c) old without a pipeline fault; the page must word it neutrally ("no new order events since …"), not as an error (Task 6 D2 principle). **Q5 = a, decided**; exact wording → modeler |
| M9 | **Live order flow per minute** (chart) | rows of `agg_order_flow_1m` with `window_start ≥ now − 60 min` (window configurable): `new_orders_cnt` per minute (primary series); optional series `to_paid_cnt`, `to_shipped_cnt`, `to_delivered_cnt`, `to_cancelled_cnt`; missing minutes in the range filled with 0 | Newest closed window is ≈ 3 min old by design (watermark 2 min). `new_orders_amount` is **gross** order value (incl. later-cancelled), never labelled "revenue" (Task 4 S2 naming) |
| M10 | **Status distribution** (bar chart; satisfies the course guide's "status funnel") | `count(*)` of `F` grouped by current `status`, in lifecycle order `NEW, PAID, SHIPPED, DELIVERED, CANCELLED`, plus share of `count(*)`; a status with 0 orders is shown as 0 | Task 1 block 1 "share of orders in each status". Shows the **current state**, not transitions, hence not called a funnel (Q4 a + addition). A cumulative "reached at least stage X" view is **not exactly computable** from gold |
| M11 | **Data date range** (caption above the tiles, Q9 addition) | `from` = `min(F.order_ts)`, `to` = `max(F.order_ts)` (UTC, shown as date + time); plus "data time up to" = `max(F.status_ts)` (same value as M8 c) and the number of order days `count(DISTINCT order_date_key)` | "All time" means **since the last clean start** (current key generation: seed orders from 2025-10 + simulated ones). The caption states that, e.g. "Data from 2025-10-01 00:00 to 2026-12-06 14:03 UTC (since the last clean start)". Empty `F` → "no orders yet" |

**Not computable from gold without a change to Tasks 1–6 contracts** (out of scope, Q4 = a decided): a true
stage-conversion view (transitions between statuses) that counts orders cancelled **after** PAID as having reached PAID (`fact_orders` keeps only
the current status; the transition history is in bronze, which the dashboard must not read; the per-minute transition
counts in `agg_order_flow_1m` exist only since the stream started, not for the seed's 120 orders), revenue by
**payment** date, currency.

### Functional requirements

| # | Requirement |
|---|---|
| F1 | **Service `dashboard`** in `docker-compose.yml`: Streamlit app from a new directory `dashboard/` (Dockerfile, `requirements.txt` fully pinned with hashes or a lock, app code, tests); image `mini-data-platform-dashboard:<explicit tag>` (platform release tag per ADR 0007, e.g. `1.1.0`); base image pinned (digest preferred, like the MinIO build); never `:latest`, never bitnami. Anchor `x-service-defaults` (network `platform`, `restart: unless-stopped`, log rotation), explicit `mem_limit` (N4), non-root user, no named volume (stateless), no bind mount (code baked into the image). Host port `127.0.0.1:${DASHBOARD_HOST_PORT:-8501}:8501`. `depends_on`: `minio` healthy and `minio-init` completed successfully (the key must exist); **not** on `gold`/`spark` (the page must start on an empty lake, F6). |
| F2 | **Healthcheck** on Streamlit's own endpoint `/_stcore/health` (expects `ok`) from inside the container, with `start_period`/`start_interval` like the other services. It proves the web server is up; lake reachability is shown on the page, not in the healthcheck (Q8). |
| F3 | **Read-only MinIO identity.** `minio-init` (idempotent, same style as the Spark user) creates (1) a policy (name per ADR, e.g. `lake-gold-ro`) that allows only `s3:GetBucketLocation`, `s3:ListBucket` (restricted with an `s3:prefix` condition to `gold/` – Q6) on the bucket and `s3:GetObject` on `<bucket>/gold/*`; **no** `PutObject`, `DeleteObject`, multipart or admin action; (2) the user `DASHBOARD_S3_ACCESS_KEY` / `DASHBOARD_S3_SECRET_KEY`, policy attached. Validation like the Spark key (secret ≥ 8, access key ≥ 3, different from the root user **and** the Spark key; exit 2 naming the variable). Log lines name the access key ID and policy only. The dashboard container gets **only** these two values (as `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` or as the ADR names them) – never the root or Spark credentials. |
| F4 | **Secrets via `.env` only.** `.env.example` gets a dashboard section with placeholders (`DASHBOARD_S3_ACCESS_KEY=dashboard-ro`, `DASHBOARD_S3_SECRET_KEY=change-me-dashboard`, `DASHBOARD_HOST_PORT=8501`, optional `DASHBOARD_REFRESH_SEC`, `DASHBOARD_FLOW_MINUTES`). `make env` generates both new values for a **new** `.env` (access key `dash-` + 14, secret 32 characters, alphanumerics – Task 6 F1 rules; 7 generated values in total). **Existing `.env` (Q7 = b, decided):** `make env` on an existing `.env` **appends** every generated key that is missing (here the two dashboard keys, random values by the same rules) at the end of the file, never changes, reorders or removes an existing line, keeps mode `600`, prints only the appended key **names** (e.g. `make env: .env exists, appended: DASHBOARD_S3_ACCESS_KEY DASHBOARD_S3_SECRET_KEY`), and appends nothing when all keys are present (idempotent). This is a deliberate small change of Task 6 F1 ("never touches an existing `.env`" becomes "never changes an existing line"), recorded in ADR 0007; the README also documents a manual `>>` one-liner as the alternative. Compose uses `${DASHBOARD_S3_…:?…run make env}` like the other secrets. |
| F5 | **Panels and metrics** exactly as M1–M11, with titles and a one-line definition under each tile/chart (the definition is part of the spec, "one definition each"). UI language **English**; panel titles: "Revenue", "Orders", "Avg order value", "Cancellation rate", "Revenue over time", "Revenue by product category", "Revenue by customer country", "Live order flow per minute", "Status distribution", "Data freshness" (never "funnel": the panel shows the current state, not transitions; it satisfies the course guide's "status funnel"). Layout: data date range caption (M11) → tiles row → revenue over time → category / country side by side → order flow → status distribution → freshness (final layout = UAT with the Head of Data). Tiles are all-time = since the last clean start (Q9 = a). Amounts with 2 dp and thousands separator, no currency symbol (Q9 = a). All times shown in UTC with the "UTC" label. |
| F6 | **Empty, missing and partial gold.** If a table is missing (clean start, after `make spark-reset`) or empty, each affected panel shows an info box ("Waiting for the first gold run – gold is rebuilt every ~5 min" / "No closed order-flow window yet"), the other panels still render, the healthcheck stays `ok`, the log has one WARNING per refresh **at most** per missing table (no traceback), and the page recovers on the next refresh once the table exists. If MinIO is unreachable or the key is rejected: one error banner ("lake not reachable / access denied", exception **class** only), the last successfully loaded numbers are **not** shown as current (either hidden or clearly marked with their age), and the app keeps running. |
| F7 | **Auto-refresh** every `DASHBOARD_REFRESH_SEC` (default 30, integer ≥ 10) without user interaction, keeping the scroll position (Streamlit fragment / rerun mechanism → ADR). Reads are **cached per table version** (re-download only when the Delta version changed; a version check per refresh is cheap) and shared across browser sessions, so N open tabs do not multiply the load on MinIO. |
| F8 | **Strictly read-only.** The app never writes to the lake (also enforced by F3), never runs `OPTIMIZE`/`VACUUM`/checkpoint writes, never creates a table. It reads a consistent snapshot **per table** (one Delta version per table per refresh) and shows those versions in the freshness panel. |
| F9 | **Non-interactive metrics probe** (for tests): an entry point in the dashboard image (name per ADR, e.g. `python -m dashboard.probe`) that computes M1–M11 through **the same functions** the page uses and prints them as one JSON object (values, table versions, freshness ages), exit 0 on success, exit 0 with `"status":"waiting"` per missing table, non-zero on access errors. No PII, no secret in the output. Used by the smoke test (T7-AC7) and the release. |
| F10 | **Unit tests** (offline, no stack): the metric functions M1–M11 on small fixture tables (incl. empty tables, the date range of a one-order table, a fact key missing in a dim, a day without orders, a gap minute in the order flow, all-cancelled day, decimal exactness), the config parser and the missing-table handling. Make target `make dashboard-test` (in a container of the dashboard image, no host Python), included in `make unit-test` and a CI job. |
| F11 | **README** section "Dashboard": URL, what each panel shows with its definition (M1–M11), that "all time" = since the last clean start, freshness meaning and the ~3 min order-flow delay, the ~5 min gold lag, the read-only key and how to rotate it, behaviour on an empty lake, troubleshooting (blank page, access denied, stale), and the screenshot or ASCII sketch (optional). Also: service row in "Architecture", port row, `.env` keys, "Upgrading an existing stack" (Q7), Known limitations (no login, single node, gold-only), Status: Task 7 ticked with a link to the release report. |
| F12 | **Smoke test section `T7-`** in `infra/smoke_test.sh` (block 5, T7-AC16): runs inside the existing Task 5 quiet window / after the gold one-shot, adds ≤ 90 s to `make test`, never stops a service other than what the quiet window already stops. |
| F13 | **Scope guard: no change to Tasks 1–6 data contracts** (Task 6 `## Data model` D1 C1–C8: PG tables, topics, subjects, connector config, Delta paths/schemas/properties, checkpoints, consumer output). Allowed changes outside `dashboard/`: `docker-compose.yml` (new service; `minio-init` gets the two dashboard variables), `infra/minio/minio-init.sh` + a new policy file, `infra/make_env.py` + `.env.example` (new keys), `Makefile`, `infra/smoke_test.sh`, `infra/compose_check.py` only if a new rule is needed, `.github/workflows/ci.yml`, README, docs. Anything else goes back to the analyst as an issue first. |
| F14 | **Data date range on the page** (Head of Data, Q9 addition). Above the KPI tiles the page shows M11: "Data from `<min order_ts>` to `<max order_ts>` UTC (since the last clean start)", plus "data time up to `<max status_ts>`", from the same `fact_orders` snapshot as the tiles, so the reader knows what "all time" covers. While `fact_orders` is missing or empty it shows "no orders yet" instead (F6). The probe (F9) prints the same values. |

### Out of scope

Login / user management on the page (loopback only, accepted risk); filters and drill-down beyond what UAT asks for
(e.g. a date-range filter is a nice-to-have, Q9); writing back to the lake; reading bronze/silver/PostgreSQL/Kafka;
new gold tables or columns (e.g. an hourly aggregate, a payment-date column, a status-history fact) – those are
contract changes for a later task; alerting; TLS; multi-user scaling; mobile layout.

---

## 3. Quality and sensitivity

**Known data issues and how the dashboard must treat them.**
- **Cross-table read race.** Gold writes 5 tables as 5 separate commits (dims → fact → agg); the dashboard reads them
  one by one. A refresh can see a new fact with older dims (a new customer/product key not yet in the dim snapshot) or
  `agg_daily_sales` from the previous run. Rule: join with **left joins**, a missing dim key → `Unknown` (never a
  dropped fact, never a crash); tiles and breakdowns come from the **same** `fact_orders` snapshot, so tiles, chart
  totals and breakdown totals always add up (Q3 a). Transient for ≤ one refresh.
- **Gold lag.** Gold is up to one interval (~5 min) + run time behind silver; the order flow is ≈ 3 min behind real time
  and contains **no row** for quiet minutes. Both are stated on the page (F5, M8, M9).
- **Quiet source ≠ failure** (Task 6 D2): with the simulator stopped or `SIM_MAX_EVENTS` reached the order flow and the
  data time stop moving while gold still commits every 5 min. The freshness panel distinguishes "gold job alive"
  (commit age) from "new business events" (data time).
- **Unknown members (`-1`)** are expected to be 0 facts on a quiet stack (T5-AC11) but may appear transiently; shown as
  `Unknown`.
- **Key generations after `RESET_DATA`** (Task 5 Known limitation): gold may contain stale rows; the dashboard shows gold
  as is (no own correction).
- **Decimal exactness.** Gold amounts are `decimal(10,2)` / `decimal(20,2)`. Sums must be exact to the cent: either sum
  as decimal (`Decimal`/Arrow decimal) or prove that the float path rounds to the same cent value (T7-AC7 compares to
  the cent). The cancellation rate is computed from counts, not from averaging `agg_daily_sales.cancellation_rate`.
- **`deltalake` exit abort** (ADR 0005 D13): the pyarrow read path aborts at interpreter exit in 1.6.x/1.7.0. A server
  that aborts on SIGTERM gives exit 134 on every `docker compose stop` and may leave the healthcheck/restart logic
  confused → R1, architect probe.
- **Many small files / VACUUM.** Gold tables are rewritten every 5 min; old files stay until the manual
  `make lake-optimize` (`VACUUM`, 7-day retention). Reading the latest version is unaffected; the `_delta_log` grows
  (checkpoint every 10 commits keeps the version lookup cheap).

**Personal data (GDPR).** The dashboard reads gold only: `dim_customer` is already masked (initials, no email); the
page shows **aggregates only** (no per-customer or per-order list, no `customer_name`, no `city`). Policy scope gold-only
(Q6 a) keeps raw silver/bronze PII unreachable even if the code had a bug. Logs and the probe output contain no row
values except aggregates and never `@example.com` addresses or surnames (T7-AC12, same check as T5-AC22). Streamlit's
usage statistics (telemetry to the vendor) must be **disabled** (`browser.gatherUsageStats=false`), and the page must
not load assets from external CDNs (offline-capable, no data leaves the machine).

**Secrets and access.** New secret: `DASHBOARD_S3_SECRET_KEY` (+ access key treated like a secret per Task 6 B1). Only
in `.env` (gitignored) and the `dashboard` + `minio-init` container env; never in git, logs, page, probe output or
README (placeholders only). The dashboard key is **read-only**, so the MinIO CVEs (write with a known access key, no
secret) do not give it write power: a key without write permission cannot be used for writes (to be confirmed by
T7-AC4's denied `PutObject`). The page has no login: port bound to `127.0.0.1` only (accepted risk, same as the MinIO
console and Spark UI). Rotation: change the values in `.env`, `docker compose up -d minio-init dashboard` (same
pattern as the Spark key; the old user is removed by hand, README).

**Retention.** The dashboard stores nothing (stateless, no volume); in-memory cache only. Container log rotated
(10 MB × 3) by the anchor. No new data in the lake.

---

## 4. Model suggestion (final model is the data-modeler's job)

- **No new physical entity, table, column, topic or subject.** The modeler is asked to define the **metric layer**
  ("semantic layer" in lecture 2, slide 16): one binding definition per KPI M1–M11 on the existing gold columns, incl.
  null/zero handling, rounding, display units and which statuses count. The definitions in block 2 follow the Head of
  Data decisions of 2026-12-06 (Q1–Q9).
- **Grain per panel:** tiles and data date range = whole `fact_orders` snapshot (all time = since the last clean
  start, Q9); revenue over time = UTC day (`order_date_key`); category / country = one row per `category` / `country`;
  order flow = 1-min window (`window_start`); status distribution = one row per status (5, fixed order); freshness =
  one row per table read.
- **Keys and joins:** `fact_orders.product_key = dim_product.product_key`, `fact_orders.customer_key =
  dim_customer.customer_key` (left joins, `-1`/missing → `Unknown`), `fact_orders.order_date_key = dim_date.date_key`
  (calendar for zero days).
- **History:** none needed; current snapshot per refresh. Optional: show the Delta version per table (lineage) in the
  freshness panel.
- **Freshness signals (operational, never stored):** modeler defines the signals and thresholds of M8 (commit age vs.
  data time, the OK/STALE/"quiet" wording) consistent with Task 6 `## Data model` D2 and the gold healthcheck
  threshold.
- **No-contract-change statement** for Task 7 (like Task 6 D1) with the static and runtime evidence (E0 diff +
  `infra/fingerprint.sh` B0/B1), so the reviewer can check it.

## Data model

_To be completed by the `data-modeler` (stage 3 Design – model): metric layer (binding definitions of M1–M11),
freshness signals and thresholds, read set and joins, no-contract-change statement and its evidence._

---

## 5. Acceptance and operations

### Non-functional requirements

| # | Requirement |
|---|---|
| N1 | **Refresh:** auto-refresh every `DASHBOARD_REFRESH_SEC` (default 30 s, min 10 s). Effective latency to the business event: order flow ≈ 3 min + refresh; gold KPIs ≤ `GOLD_INTERVAL_SEC` + run time + refresh (≈ 6 min). |
| N2 | **Load time** (lecture 2 review check): first full render ≤ 10 s, a refresh with unchanged table versions ≤ 2 s, a refresh after a new gold run ≤ 5 s, measured by the probe (T7-AC11) on the release stack. |
| N3 | **Start-up:** after `docker compose up -d` the service is `healthy` ≤ 60 s after `minio-init` completed; it does not wait for gold. |
| N4 | **Memory:** explicit `mem_limit` (≤ 512 MiB; value from a measured peak, ADR 0007); peak < 90 % of it (B3 rule of Task 6); whole stack still ≤ 6 144 MiB simultaneous (T4-AC17 / T5-AC21, which count the new service automatically). |
| N5 | **Security:** loopback port, read-only gold-scoped key, non-root container, no telemetry, no secrets/PII in logs, pinned dependencies (hash-checked install). |
| N6 | **Reliability:** survives `restart minio`, `make spark-reset`, `make lake-optimize`, `make gold`, a gold run in progress and a Docker daemon restart (Task 6 F6) without a manual step; recovers on the next refresh. |
| N7 | **Configuration** only from env (`DASHBOARD_*`, S3 endpoint/bucket/region); invalid values → exit 2 with the variable name (like the Spark config). |

### Acceptance criteria

Helpers: `DC="docker compose"`; `RO() { $DC run --rm --no-deps -T --entrypoint sh minio-init -c 'mc alias set ro
http://minio:9000 "$DASHBOARD_S3_ACCESS_KEY" "$DASHBOARD_S3_SECRET_KEY" >/dev/null && '"$1"; }` (exact helper → ADR;
`minio-init` already gets the dashboard variables per F3); `PROBE() { $DC exec -T dashboard <probe command per ADR>; }`;
`SQL` = `make spark-sql Q=…`.

| # | Criterion | Command | Expected |
|---|---|---|---|
| T7-AC1 | Service up and healthy from a clean start | `make clean-start`; then `$DC ps dashboard`; `curl -fsS http://127.0.0.1:8501/_stcore/health` | `dashboard … (healthy)` ≤ 60 s after `minio-init` exited 0; curl prints `ok` |
| T7-AC2 | Loopback only, pinned | `$DC port dashboard 8501`; `$DC config --images \| grep dashboard`; `grep -E '^[a-zA-Z0-9_.-]+(\[.*\])?==' dashboard/requirements*.txt \| wc -l` = number of requirement lines | `127.0.0.1:8501`; image `mini-data-platform-dashboard:<tag>` (no `latest`); every Python dependency pinned `==` (with hashes per ADR); base image pinned |
| T7-AC3 | Conventions | `make check` | `services=13 bad=0`, `check: ALL OK` |
| T7-AC4 | Dashboard key is read-only and gold-only | `RO 'mc ls ro/lake/gold/'`; `RO 'mc cat ro/lake/gold/fact_orders/_delta_log/00000000000000000000.json \| head -c 1'`; `RO 'echo x \| mc pipe ro/lake/gold/t7-write-test'`; `RO 'mc rm ro/lake/gold/fact_orders/_delta_log/00000000000000000000.json'`; `RO 'mc ls ro/lake/silver/'`; `RO 'mc ls ro/lake/bronze/'`; `RO 'mc cat ro/lake/silver/customers/_delta_log/00000000000000000000.json'` | list and read under `gold/` succeed; write and delete fail with `Access Denied` (and `mc ls local/lake/gold/t7-write-test` with the root alias shows nothing); every `silver/` / `bronze/` access is denied (Q6 a) |
| T7-AC5 | Only the dashboard key in the container | `$DC exec -T dashboard env \| cut -d= -f1 \| sort`; compare values by hash only | no `MINIO_ROOT_*`, no `SPARK_S3_*`; the S3 key ID in the container = `DASHBOARD_S3_ACCESS_KEY`; `mc admin user info local <dashboard key>` (root alias) shows only the read-only policy |
| T7-AC6 | `minio-init` idempotent with the new user | `$DC up -d minio-init` twice; `$DC logs minio-init \| tail` | exit 0 both times; lines `policy <ro policy> created/updated`, `user <dashboard key> created/updated`, `… attached`/`already attached`; no secret in the log |
| T7-AC7 | **Numbers reconcile** (quiet stack, after a gold run) | `PROBE` vs. `SQL` on gold: `SELECT sum(revenue_amount), count(*), count_if(NOT is_cancelled), count_if(is_cancelled) FROM delta.\`s3a://lake/gold/fact_orders\``; per category / per country with the README join; per status; last 60 `agg_order_flow_1m` windows; T5-AC12 for gold = PG | M1 equal to the cent; M2 equal; M3 = M1 / non-cancelled count rounded to 2 dp; M4 = cancelled/all to 4 dp; M5 day sums = `agg_daily_sales.revenue_amount` per day and Σ = M1; M6 and M7 group sums equal and Σ = M1; M10 (status distribution) counts equal, Σ = M2; M9 window rows equal, gap minutes 0; **M11** `from`/`to` = `SELECT min(order_ts), max(order_ts), max(status_ts) FROM delta.\`s3a://lake/gold/fact_orders\`` exactly (µs, UTC); versions in the probe = latest Delta versions |
| T7-AC8 | All panels present with the defined titles | headless render (Streamlit `AppTest` in the image, or equivalent per ADR) on the live lake | the data date range caption (M11, "Data from … to … UTC (since the last clean start)") above 4 metric tiles (Revenue, Orders, Avg order value, Cancellation rate), the charts "Revenue over time", "Revenue by product category", "Revenue by customer country", "Live order flow per minute", "Status distribution" and the "Data freshness" table are present; the word "funnel" appears nowhere in the UI; UI text is English; no exception element; each tile and the date range show the same values as `PROBE` |
| T7-AC9 | Empty / missing gold | (a) unit tests for missing/empty tables; (b) on `make clean-start`: render (AppTest or browser) within the first 2 min, before the first gold run; (c) `make spark-reset` while the page is open | (a) pass; (b)+(c) every gold panel shows the waiting message and the date range caption says "no orders yet", no traceback, `$DC ps dashboard` stays `healthy`, ≤ 1 WARNING per missing table per refresh in `$DC logs dashboard`; after the next gold run the numbers appear without a restart |
| T7-AC10 | Auto-refresh | open the page (browser or AppTest session), note `fact_orders` version and "last refreshed"; run `make gold`; wait `DASHBOARD_REFRESH_SEC` + 5 s | without a click the version shown increases and "last refreshed" moves; one INFO line per refresh in the log with table versions and `duration_ms` (wording → modeler/ADR) |
| T7-AC11 | Load time and memory | probe timing (or log `duration_ms`) over 10 refreshes; `make test` memory sampler | first render ≤ 10 s, refresh ≤ 5 s (N2); dashboard peak < 90 % of `mem_limit` (B3 rule); T4-AC17 and T5-AC21 PASS with the dashboard included |
| T7-AC12 | No secret, no PII in logs or output | after `make test`: dashboard + minio-init logs and the probe JSON searched for the dashboard secret, root password, Spark secret, `@example.com`, 5 surnames from PG (T5-AC22 method); `git grep` of the dashboard secret | 0 hits everywhere; `git_files=0` |
| T7-AC13 | Unit tests and CI | `make dashboard-test`; `make unit-test`; CI run on the Task 7 PR | all pass; `unit-test:` summary includes `dashboard=0`; CI jobs green incl. the dashboard tests |
| T7-AC14 | No data-contract change | E0: `git diff --stat main -- simulator consumer spark/app spark/conf spark/jars.lock connect/shop-postgres-cdc.json data` ; `infra/fingerprint.sh` before (B0, Task 6 stack) and after (B1, Task 7 stack), `diff` | empty diff; fingerprints identical (C1–C6) |
| T7-AC15 | No regression | `make test` | `SMOKE TEST: ALL PASS` (all Task 2–6 checks + the T7 section) |
| T7-AC16 | **Smoke-test section** | `make test` output, `T7-` lines | PASS lines for at least: `T7-AC1` (healthy + `ok`), `T7-AC2` (loopback binding), `T7-AC4` (read-only: gold read OK, write/delete/silver denied), `T7-AC7` (probe = gold SQL on the quiet stack: M1, M2, M4, M6/M7 sums, M10 status distribution, M11 date range), `T7-AC12` (logs clean); section adds ≤ 90 s to `make test` |
| T7-AC17 | Reliability | `$DC restart minio`; `make lake-optimize`; Docker daemon restart (Head of Data runs it, as Task 6 AC6) | dashboard healthy again ≤ 2 min each time with no command typed; numbers return on the next refresh; no restart loop (`RestartCount` stable after recovery) |
| T7-AC18 | `.env` and upgrade | fresh: `make env` in an empty dir; existing (Q7 = b): copy of a Task 6 `.env` (5 generated keys, no dashboard keys) → `sha256sum` of its lines, `make env`, then `make env` again | fresh `.env` has 7 generated keys, no placeholder, none printed; on the existing file the first run prints `appended: DASHBOARD_S3_ACCESS_KEY DASHBOARD_S3_SECRET_KEY` (names only), every original line is byte-identical and in place (the old content is an exact prefix of the new file), mode stays `600`; the second run appends nothing; afterwards `docker compose up -d` creates the user (no clean start needed) |
| T7-AC19 | README | follow README "Dashboard" and the upgrade note verbatim | every command runs and prints the documented result; panel definitions = M1–M11; "all time = since the last clean start" stated |
| T7-AC20 | **User acceptance** (lecture 2 Flow B gate) | Head of Data opens `http://localhost:8501` during the demo | sign-off recorded in `docs/handovers/task-7-release.md`: layout, labels, definitions accepted |

### Operations

- **Run:** part of `docker compose up -d` / `make up`; `make logs SVC=dashboard`; `make status` shows its health line.
- **Refresh / latency expectations:** page 30 s; order flow ≈ 3 min behind; gold KPIs ≤ ~6 min behind PostgreSQL.
- **Failure modes (README Operations rows):** blank page or `connection refused` → `docker compose ps dashboard`, logs;
  "access denied" banner → `minio-init` log, key in `.env`, `docker compose up -d minio-init dashboard`; "waiting for
  first gold run" longer than 12 min after start → `make gold-logs`; freshness STALE → `make status`, gold service.
- **Release evidence:** `docs/handovers/task-7-release.md` with T7-AC1…AC20 results, probe JSON (aggregates only),
  memory peak, screenshots or AppTest output, fingerprint diff.

### Risks

| # | Risk | Impact | Mitigation |
|---|---|---|---|
| R1 | `deltalake` pyarrow read path aborts at interpreter exit (ADR 0005 D13); version drift (1.6.6 vs. newer) | exit 134 on every stop, possible restart noise; a newer version may change APIs | architect probes the read path in a long-running Streamlit process and on SIGTERM; pin the version that passes; `QueryBuilder` path as fallback |
| R2 | Streamlit reruns the script per browser session; N tabs × refresh = N × reads | MinIO / memory load | cache per table version, shared across sessions (F7) |
| R3 | Cross-table read race during a gold run | momentary `Unknown` or agg ≠ fact | left joins + single fact snapshot (block 3), documented |
| R4 | New required `.env` keys break every compose command on existing stacks | upgrade friction | `make env` appends the missing keys (Q7 = b, F4), README note, clear `:?` message |
| R5 | A prefix-scoped `ListBucket` condition is not honoured as expected by MinIO or delta-rs needs more actions (e.g. `GetBucketLocation`, `HeadObject` = `GetObject`) | dashboard cannot read, or policy too broad | architect probes the exact minimal action set against the pinned MinIO release (T7-AC4) |
| R6 | Smoke test cannot see a Streamlit page without a browser (the script only runs per session) | panels untested in `make test` | probe (F9) for numbers + AppTest for panel presence (T7-AC8), UAT for the look |
| R7 | Memory headroom (≈ 1.8 GiB) | stack > 6 GiB | `mem_limit` ≤ 512 MiB, measured |

---

## Head of Data decisions (2026-12-06)

The Head of Data accepted every recommendation (relayed by the orchestrator, 2026-12-06), with two additions:

| # | Decision | Addition / consequence in this spec |
|---|---|---|
| Q1 | **(a)** revenue = all non-cancelled orders (NEW, PAID, SHIPPED, DELIVERED) | M1 |
| Q2 | **(a)** avg order value = revenue / non-cancelled orders | M3 |
| Q3 | **(a)** revenue over time from `fact_orders`; `agg_daily_sales` as cross-check | M5, T7-AC7 |
| Q4 | **(a)** current-status distribution | **Addition:** the panel is named **"Status distribution"**, not "funnel", because it shows the current state, not transitions. Every funnel mention in M10, F5, block 4 and the ACs was renamed. The course guide's "status funnel" wording is satisfied by this panel. The UI is in **English** (a Polish label "Rozkład statusów" would only apply to a Polish UI, which this spec does not use) |
| Q5 | **(a)** gold STALE after `2 × GOLD_INTERVAL_SEC + 60 s`; order flow worded neutrally; data time + last refreshed | M8 |
| Q6 | **(a)** read-only key scoped to `gold/` | F3, T7-AC4 |
| Q7 | **(b)** `make env` appends missing generated keys to an existing `.env` (never changes an existing line) | F4, R4, T7-AC18; ADR 0007 records the change of Task 6 F1 |
| Q8 | **(a)** healthcheck = Streamlit server only | F2 |
| Q9 | **(a)** all-time tiles, no currency symbol, UTC | **Addition:** "all time" means "since the last clean start", so the page must show the data date range (min–max order time, data time, from–to): new **F14** and metric **M11**, covered by T7-AC7, T7-AC8, T7-AC9, T7-AC16, T7-AC19 |

## Open questions for the Head of Data (answered 2026-12-06, kept for the record)

| # | Question | Options | Recommendation |
|---|---|---|---|
| Q1 | **Revenue** – which statuses count? | (a) the existing gold definition: all non-cancelled orders (NEW, PAID, SHIPPED, DELIVERED) = `sum(revenue_amount)`; (b) only paid ones (PAID, SHIPPED, DELIVERED) – computable from `fact_orders.status`, but then the dashboard number ≠ `agg_daily_sales.revenue_amount` and ≠ Task 1's definition | **(a)** – one definition across Task 1, gold and the dashboard; the tile subtitle says "non-cancelled orders, incl. unpaid NEW" |
| Q2 | **Avg order value** denominator | (a) revenue / non-cancelled orders; (b) revenue / all orders (incl. cancelled) | **(a)** – cancelled orders have revenue 0 and would dilute the value |
| Q3 | Source of "revenue over time" | (a) `fact_orders` grouped by `order_date_key` (same snapshot as the tiles, always adds up); (b) `agg_daily_sales` (the purpose-built gold aggregate; may lag the fact by one run for a few seconds) | **(a)** for the chart, with `agg_daily_sales` used in T7-AC7 as the cross-check (equal per day on a quiet stack) |
| Q4 | **Status panel** type (course guide: "status funnel") | (a) current-status distribution in lifecycle order (exact from gold, Task 1 "share of orders in each status"); (b) cumulative "reached at least" funnel as a lower bound (cancelled orders cannot be placed, labelled as approximate); (c) exact stage conversion – needs a new gold table from bronze = **a Tasks 1–6 contract change**, out of scope | **(a)** |
| Q5 | **Freshness** – what does "fresh" mean on the page? | (a) gold batch = newest `fact_orders` commit age, STALE after `2 × GOLD_INTERVAL_SEC + 60 s` (gold healthcheck rule); order flow = age of the newest window, shown neutrally as "no new order events since …" (never STALE alone, Task 6 D2); plus data time and "last refreshed"; (b) one simple age per table with a fixed threshold | **(a)** |
| Q6 | Scope of the read-only key | (a) `gold/` prefix only (list + get); (b) whole bucket read-only | **(a)** – least privilege; keeps raw PII in silver/bronze out of reach of the dashboard |
| Q7 | How does an **existing** `.env` get the two new keys? | (a) README one-liner that appends random values (`>>`), `make env` unchanged; (b) `make env` additionally **appends** missing generated keys to an existing `.env` (never changes or removes a line, prints key names only) – a small change of Task 6 F1 ("never touches an existing `.env`"), needs an ADR note | **(b)** – one command for every owner, keeps the never-overwrite guarantee for existing lines; (a) stays documented as the manual alternative |
| Q8 | Healthcheck scope | (a) Streamlit server only (`/_stcore/health`); lake problems shown on the page and by `make status`; (b) also fail when the lake is unreachable | **(a)** – Docker does not restart unhealthy containers anyway (Task 6 F5), and a lake outage must not hide the page that explains it |
| Q9 | Time scope and units of the tiles | (a) all time (current key generation, incl. the seed from 2025-10), no currency symbol, UTC; optional sidebar date-range filter only if time allows; (b) "today" tiles with an all-time comparison; (c) a mandatory date-range filter | **(a)** – matches gold as built and keeps T7-AC7 a 1:1 reconciliation; a filter can follow after UAT |

## Definition of ready

- [x] 1. Business goal and KPIs
- [x] 2. Data needed and availability (read set, metric definitions M1–M11, F1–F14, out of scope)
- [x] 3. Quality and sensitivity
- [x] 4. Model suggestion
- [x] 5. Acceptance and operations (N1–N7, T7-AC1…AC20 incl. smoke-test section T7-AC16, risks)
- [x] Head of Data answers Q1–Q9 (2026-12-06, all as recommended + the Q4 and Q9 additions) → **READY for design**
- [ ] `## Data model` (data-modeler)
- [ ] ADR 0007 (data-architect): base image + Streamlit/`deltalake`/pyarrow/pandas versions verified and pinned, read path (R1), MinIO read-only policy (R5), refresh + caching mechanism, probe/AppTest test mechanism, `mem_limit`, image tag, `.env` upgrade mechanism (Q7)
- [ ] Design approved by the Head of Data
