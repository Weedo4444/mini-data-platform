# Task 5 – MinIO + Delta Lake: bronze / silver / gold in `s3a://lake`, and how to read it

| | |
|---|---|
| Author | `analyst` (stages 1 Discover, 2 Specify), 2026-11-27 |
| Status | **READY** – Head of Data answered Q1–Q10 on 2026-11-27: (a) for Q1, Q3–Q9; **Q2 = (b)** (gold = periodic batch job, ~5 min); **Q10 = (a) + README "Known limitations"** (see "Head of Data decisions") |
| Branch | `task-5-delta-lake` |
| Course guide | `docs/TASKS.md` Task 5: "MinIO configured in docker-compose.yml", "Spark job that writes processed data to MinIO in Delta format", "Documentation on how to retrieve data from MinIO" |
| CLAUDE.md DoD | "Spark writes Delta tables to `s3a://lake/...`; README explains how to read them" + target lake layout (`bronze/<table>` raw CDC append-only keeping `op`; `silver/<table>` current state per PK via MERGE in `foreachBatch`; `gold/` star schema or business aggregates like `reference/spark-minio-starschema-lab.md`) + pitfalls: checkpoints one dir per query **stored in MinIO**, delete table path and checkpoint together; pinned tags, never `:latest`, never bitnami; `delta-spark_2.12:3.2.x`, `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262` matching Spark 3.5 |
| Depends on | Task 4 merged to `main` (release PASS, `docs/handovers/task-4-release.md`); `docs/specs/task-4.md` `## Data model` S1–S13 (binding output contracts; **S11.2 = Task 5 placement direction**); ADR 0004 (§1 Task 5 jar versions, §4 writer/path map, §5 delivery guarantees, §14 A1–A3); Task 1 `## Data model` M6 (naming), M8 (gold star schema), ADR 0001 A7 (gold ignores purges, SCD1 dims, PII masking); Task 2 decision D7 (masking in silver/gold) |
| Next stage | `data-modeler` (fill in `## Data model`: silver/gold contracts, MERGE rules, source-to-target) → `data-architect` (ADR 0005: MinIO image + init, s3a/Delta config, checkpoint location, idempotent writes, gold batch service and its schedule, memory) |

## Discovery findings (what is in the "lake" today)

| Item | State | Consequence for Task 5 |
|---|---|---|
| Spark job (`spark/app/`, service `spark`) | **Have.** One Structured Streaming driver in `local[2]`, 5 queries: `changes_customers`, `changes_products`, `changes_orders` (Kafka → decode → validate → typed + enriched change rows), `order_flow_1m` (persisted aggregate) and `order_flow_1m_console` (demo). Released PASS AC1–AC23 | Task 5 is a **delta on this job**, not a rewrite: source, decoding, validation, casts, enrichment and aggregation stay as they are (Task 4 F10 / S11.2 / ADR 0004 MA5) |
| Output location and format | **Have, but local Parquet.** `LAKE_ROOT=/data/lake` on the named volume `spark_data`: `changes/{customers,products,orders}/ingest_date=…/` (append-only, partitioned by `ingest_date`), `quarantine/<table>/` (only when something was quarantined), `agg/order_flow_1m/` (unpartitioned). `SPARK_OUTPUT_FORMAT` accepts only `parquet` (`spark/app/config.py`) | Bronze already exists **in shape** (= `changes/<table>`: raw `before`/`after`, `cdc_op`, `cdc_source`, Kafka coordinates, schema ids, plus typed columns) but **not in MinIO and not in Delta**. Must move to `s3a://lake/bronze/<table>` in Delta |
| Checkpoints | **Have, but local.** `CHECKPOINT_ROOT=/data/checkpoints/<query name>`, one per query, same volume as the output | CLAUDE.md requires them **in MinIO** → move to an `s3a://` location (exact bucket/prefix → ADR 0005) |
| Writer abstraction | **Have.** `spark/app/writer.py`: one `LakeWriter` with root, format and the path map `changes/{table}`, `quarantine/{table}`, `agg/order_flow_1m`; every persisted write goes through it (`append`, `coalesce(1)`, `partitionBy`). `ensure_dir` already uses the Hadoop FS API (works for `s3a://`) | Task 5 changes the map (`bronze/…`, `gold/agg_order_flow_1m`), root and format, and **adds** the silver MERGE and gold writes in the same handlers (S11.2) |
| Order-flow source | **Have.** `order_flow_1m*` read the **files** of `changes/orders` with an explicit schema (incl. `ingest_date`, ADR 0004 A2) | Becomes a **Delta streaming source** on `bronze/orders` (the Delta log carries the schema, so the A2 class of bug goes away) |
| Delivery guarantee | **At-least-once**, ≤ 1 byte-identical batch per query after a hard kill (ADR 0004 §5, O7); readers use `SELECT DISTINCT`. Explicitly deferred: "Task 5 closes the gap with Delta `txnAppId`/`txnVersion`" | Exactly-once (idempotent) Delta writes are a **Task 5 requirement** (F7) |
| Silver (current state per PK) | **Does not exist.** Only *derived* by replay in the ACs (Task 3 K10 rule). Direction exists: S11.2 (MERGE per micro-batch, latest per PK by `kafka_offset`, LSN guard, `d` → DELETE, SCD1) | **To build** |
| Gold (star schema / aggregates) | **Does not exist.** Model direction exists: Task 1 M8 (`dim_customer`, `dim_product`, `dim_date` fixed range 2024-01-01…2027-12-31, `fact_orders` accumulating snapshot ignoring purges, optional `fact_order_status_change`, `agg_daily_sales`), S11.2 (`gold/agg_order_flow_1m`) | **To build** (content → Q1, build mode → Q2) |
| MinIO, bucket `lake`, init | **Does not exist.** `.env.example` already has placeholders `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `S3_BUCKET=lake` ("Task 5, not used yet"). No `minio` service, no `minio_data` volume, no init job | **To build**: `minio` service + one-shot init (bucket creation) in compose, like `connect-init` |
| MinIO image | **Risk.** CLAUDE.md baseline says `minio/minio` + `minio/mc`. Third-party reports say MinIO stopped publishing free community images in Oct 2025 (source-only since then); the last official image tag is reported as `RELEASE.2025-09-07T16-13-09Z` and Docker Hub `minio/minio` may no longer be pullable *(verify)* | Image source and pin → **Q8** + ADR 0005. Same spirit as the "never bitnami" rule: no unmaintained or unpinned image by accident. **Resolved (ADR 0005 §1, 2026-11-27):** official images confirmed not pullable; MinIO server + mc are built from pinned upstream source (Q8 = c) |
| Spark jars for Task 5 | **Noted, not installed** (ADR 0004 §1): `io.delta:delta-spark_2.12:3.2.1` + `io.delta:delta-storage:3.2.1`, `org.apache.hadoop:hadoop-aws:3.3.4` (= image Hadoop 3.3.4), `com.amazonaws:aws-java-sdk-bundle:1.12.262` | ADR 0005 adds them to `spark/jars.lock` with checksums (baked, no `--packages`) |
| Reading the output | **Have (Parquet only).** `make spark-sql Q='… parquet.\`/data/lake/…\`'`; spec helper `SQL` (one-shot `compose run`, never `exec` into the job – Task 3 F10 lesson). README "Reading data from MinIO" = placeholder "_To be completed in Task 5._" | Extend to Delta on `s3a://` (needs Delta SQL extensions + s3a credentials in the one-shot container) and write the README section |
| Memory | Measured (Task 4 release): spark peak 1340 MiB = 65.5 % of `mem_limit: 2g`; whole stack max simultaneous 3027 MiB over 7 services. ADR 0004 A3 lesson: s3a + Delta add threads and buffers, size from a measured `docker stats` peak | MinIO + heavier Spark must still fit the 6–8 GB laptop budget (N4) |
| Host ports in use | 5432, 9092, 8081 (SR), 8083 (Connect), 4040 (Spark UI), all `127.0.0.1` | MinIO S3 API `127.0.0.1:9000`, console `127.0.0.1:9001` are free (lab uses the same) |
| `make test` / Makefile | **Have.** Task 2/3/4 sections (`T4-AC3/4/5/6/8/10/17`), `spark-sql`, `spark-reset` (deletes `/data/lake`, `/data/checkpoints`), `test-ac13` | The `T4-` checks and `spark-reset`/`spark-sql` must follow the new location; add a `T5-` section |
| Reference `reference/spark-minio-starschema-lab.md` | Batch job, `local[*]`, `minio/minio:RELEASE.2024-12-07T00-00-00Z`, s3a config from env (`fs.s3a.endpoint`, `path.style.access=true`, `connection.ssl.enabled=false`), bucket created **by hand** in the console, `dim_customer` (`customer_key`, `customer_name`, lower `email`, upper `country`), `dim_date` (`date_key` yyyyMMdd), `fact_orders`, written as **Parquet** to `silver/star/` | We follow its s3a settings, names and keys (already adopted in Task 1 M8). Differences on purpose: Delta not Parquet, star schema in **gold** (CLAUDE.md layout), bucket created **automatically** (CLAUDE.md Task 6 rule), pinned image, credentials from `.env`, PII masked in gold (D7/A7) |

---

## 1. Business goal and KPIs

**Problem / goal.** Since Task 4 the platform turns every change in the shop database into typed, validated change
rows and a per-minute order flow, but they live as loose Parquet files on a local Docker volume: there is no data
lake, no "current state" table, no business-facing model, and after a hard crash a batch can be written twice. Task 5
adds the **storage layer** of the platform: a **MinIO** object store with the bucket `lake`, into which the Spark job
writes **Delta Lake** tables in three layers – **bronze** (the raw, append-only CDC log per table, keeping `op`),
**silver** (the current state per primary key, kept in sync by a `MERGE` per micro-batch, including deletes) and
**gold** (a star schema and KPI aggregates in the spirit of the course's star-schema lab, rebuilt by a **periodic
Spark batch job about every 5 minutes**, like the lab's batch job; Q2 = b). Writes become idempotent
(exactly-once per micro-batch), checkpoints move into MinIO, and the README explains how anyone can find and read
the tables (MinIO console, `mc`, Spark SQL / PySpark, optionally Python `deltalake`). Task 5 proves that the
platform delivers analysable, reconcilable data end to end: a change in PostgreSQL shows up in bronze and silver in
MinIO within seconds and in gold within one batch cycle (minutes), and silver equals PostgreSQL exactly.

**Users / consumers.** The Head of Data in the demo ("an order is paid in Postgres → the silver row changes and the
gold daily revenue moves after the next gold run, visible in the MinIO console and with one SQL command"); analysts and BI tools reading
gold; the team when debugging (bronze = audit trail); Task 6 (clean-start automation, reliability); `make test`.

**Decisions supported.** The shop KPIs from Task 1 block 1 become available as gold tables: orders per day and
revenue per day (non-cancelled), order funnel (share per status) and cancellation rate, revenue per product category
and per customer country (fact + dims), plus the near-real-time order flow per minute (from Task 4).

**Measurable outcome of Task 5:**

| KPI | Target | Checked by |
|---|---|---|
| MinIO runs as a compose service, healthy, pinned; bucket `lake` exists after a clean start with no manual step | 1 `minio` service `(healthy)`, init job `Exited (0)`, `lake` listed by `mc ls` | AC1, AC4, AC17 |
| Spark writes Delta on MinIO | 100 % of persisted outputs are Delta tables under `s3a://lake/` (each has `_delta_log/`); 0 outputs left on the local volume | AC2, AC5, AC6 |
| Bronze completeness (Kafka → bronze) | per CDC topic: 0 offset gaps, 0 duplicates (also after a hard kill), op counts = Task 3 consumer reference; bronze history contains only append commits | AC7, AC8, AC15 |
| Silver = PostgreSQL (current state) | per table: row count, PK set checksum, `sum(total_amount)` and µs timestamp checksum **exactly** equal to PG; 0 duplicate PKs; purged / deleted rows absent | AC9, AC10 |
| Gold correctness | 0 orphan foreign keys in the fact; dims = silver counts; `agg_daily_sales` total revenue = PG `sum(total_amount)` of non-cancelled orders exactly; total orders = PG orders + purged orders; `agg_order_flow_1m` = JFLOW reference | AC11, AC12, AC13 |
| Exactly-once | after a hard kill of the streaming job: 0 duplicate rows in bronze, 0 windows twice in `gold/agg_order_flow_1m` **without** `DISTINCT` (Task 4 left this open); after a kill of the gold batch run: the next run produces the same gold as an uninterrupted run | AC15 |
| Freshness (PG commit → row) | bronze and silver p95 ≤ 30 s; gold batch tables: a run starts every ~5 min (`GOLD_INTERVAL` default 300 s), gold age ≤ 10 min at any time (Q2 = b) | AC14 |
| Documentation | README "Reading data from MinIO": every command in it runs verbatim on the release stack and prints the documented result; README "Known limitations" states the `RESET_DATA` limitation and the `down -v` clean-start procedure | AC20, AC26 |
| Manual steps after `docker compose down -v && docker compose up -d --build` | 0; first bronze rows ≤ 5 min, silver ≤ 7 min, gold ≤ 12 min after `up` returns | AC17 |

---

## 2. Data needed and availability

### Sources and components

| Item | Owner | Location | Availability |
|---|---|---|---|
| Typed, validated, enriched change rows per table (bronze shape) incl. raw envelope, `cdc_op`, `cdc_lsn`, Kafka coordinates | data-engineer (Task 4) | `spark/app/transform.py` → `changes_<table>` queries; contract `docs/specs/task-4.md` S3/S4 | **Have** (location/format to change) |
| Quarantine rows | Task 4 | `quarantine/<table>`; contract S6 | **Have** (location/format to change) |
| Order-flow aggregate | Task 4 | `agg/order_flow_1m`; contract S9 | **Have** (location/format/source to change) |
| Writer with path map, root, format | Task 4 | `spark/app/writer.py` | **Have** – to extend |
| Task 5 jar versions | data-architect (ADR 0004 §1) | ADR text only | **Have** (noted) – to install |
| Gold model direction (M8, A7) and silver direction (S11.2) | data-modeler (Task 1, Task 4) | `docs/specs/task-1.md`, `docs/specs/task-4.md` | **Have** (direction) – to finalise in `## Data model` |
| PostgreSQL current state (reconciliation reference) | Task 1 | `postgres` | **Have** |
| Consumer JSON reference (`CONSUME`, `JSTAT`, `JGEN_START`), `JFLOW` | Task 3/4 | spec helpers | **Have** |
| MinIO service, named volume, healthcheck, loopback ports | devops-engineer | `docker-compose.yml` | **To build** |
| Init job: bucket `lake` (idempotent), optional Spark access key/policy (Q7) | devops-engineer | `docker-compose.yml`, `infra/` | **To build** |
| Spark image with Delta + s3a jars (checksummed), Delta SQL extensions + s3a config | devops-engineer per ADR 0005 | `spark/Dockerfile`, `spark/jars.lock`, `spark/conf/` | **To build** |
| Delta writers for bronze, silver MERGE, idempotent writes, Delta source for the order flow (streaming job) | data-engineer | `spark/app/*.py` | **To build** |
| Gold batch job (silver/bronze Delta → gold star schema + `agg_daily_sales`) and its periodic service | data-engineer (job) / devops-engineer (service) per ADR 0005 | `spark/` (e.g. `spark/app/gold*.py`), `docker-compose.yml` | **To build** |
| Silver and gold contracts, MERGE rules, source-to-target | data-modeler | this spec, `## Data model` | **To build** |
| README "Reading data from MinIO", Makefile targets, `T5-` section of `make test` | devops-engineer / data-engineer | `README.md`, `Makefile`, `infra/smoke_test.sh` | **To build** |
| Source data for anything else (e.g. currency, customer segments) | – | – | **Does not exist** – not needed; gold uses only the three shop tables |

### Functional requirements

| # | Requirement |
|---|---|
| F1 | **MinIO in compose.** A `minio` service built **from pinned upstream source** (Q8 = c, ADR 0005 §1: `infra/minio/Dockerfile`, server `RELEASE.2025-10-15T17-29-55Z`, client `RELEASE.2025-08-13T08-35-41Z`, commit asserts, local image `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z`; never `:latest`, never bitnami, no registry `minio/minio`), `server /data --console-address ":9001"`, named volume `minio_data`, healthcheck (e.g. `/minio/health/live` or `/minio/health/ready`), `restart: unless-stopped`, network `platform`, explicit `mem_limit`, log rotation, S3 API on `127.0.0.1:${MINIO_API_HOST_PORT:-9000}`, console on `127.0.0.1:${MINIO_CONSOLE_HOST_PORT:-9001}`. Root credentials from `.env` with `:?` (compose fails loudly without them); `.env.example` keeps placeholders only. |
| F2 | **Bucket created automatically.** A one-shot init service (pattern of `connect-init`: `depends_on` minio healthy, exits 0, `restart: on-failure:N`) creates the bucket `${S3_BUCKET:-lake}` idempotently (`mc mb --ignore-existing`), and – Q7 = (a) – the policy `lake-rw` and the Spark user `SPARK_S3_ACCESS_KEY` limited to that bucket (`mc admin`, ADR 0005 §2; the 2025 console has no user/policy screens). No manual console step (unlike the lab). A second `up` on an existing volume also exits 0. `spark` and `gold` start only after the init job completed (`depends_on: minio-init: service_completed_successfully`, ADR 0005). |
| F3 | **Spark → MinIO via s3a.** Jars per ADR 0004 §1 / ADR 0005 baked into the image with checksums: `delta-spark_2.12:3.2.x` + `delta-storage` (same version), `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262` (compatibility re-verified in the official docs and recorded). s3a settings as in the lab: endpoint `http://minio:9000`, `path.style.access=true`, `connection.ssl.enabled=false`; credentials **only** from environment variables (never in code, never in `spark-defaults.conf` in git, never in the start-up log line). Delta session settings (`spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`, `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`) apply to the job **and** to one-shot `spark-sql` runs. |
| F4 | **Bronze** = `s3a://lake/bronze/<table>` (`customers`, `products`, `orders`): the Task 4 change rows **unchanged** (same columns, order, partitioning by `ingest_date`, S3/S4), written as Delta, **append-only** (no UPDATE/DELETE/MERGE on bronze, ever), keeping `cdc_op`, `before`, `after`, `cdc_source`, Kafka coordinates (CLAUDE.md). Quarantine = `s3a://lake/bronze/quarantine/<table>` (S11.2; not under a `_` prefix). |
| F5 | **Silver** = `s3a://lake/silver/<table>`: current state per PK, maintained by a Delta `MERGE` in the `foreachBatch` handler of the **same** micro-batch that wrote bronze (S11.2). Per batch: reduce to the latest change per PK (by `kafka_offset`, ties impossible within one partition), then `MERGE` on the PK per the **binding rule `## Data model` L5**: a matched row is replaced only when the source is newer by guard **G1** (`s.cdc_lsn > t.cdc_lsn`) **or G2** (target is a snapshot row, source is a streamed change after it: `t.cdc_is_snapshot AND NOT s.cdc_is_snapshot AND s.kafka_offset > t.kafka_offset` – covers transactions straddling the snapshot point, Task 2 E7) → `d` = **DELETE**, else UPDATE; not matched and `op <> 'd'` → INSERT; not matched and `d` → ignore. Silver therefore carries the lineage block of L5 **including `cdc_is_snapshot`**. Columns, cleaning (`upper(country)` etc.) and masking per `## Data model` and Q4/Q5. SCD1 (no history in silver; history is in bronze). Quarantined rows never reach silver. |
| F6 | **Gold** = `s3a://lake/gold/…`: star schema and aggregates per Q1 (a): `dim_customer`, `dim_product`, `dim_date`, `fact_orders`, `agg_daily_sales`, and the Task 4 order flow moved to `gold/agg_order_flow_1m` (F8). Names/keys per Task 1 M8 and the lab (`customer_key`, `product_key`, `date_key` int `yyyyMMdd`). Rules carried over: `fact_orders` = accumulating snapshot keyed by `order_id`, **purges (`op=d`) ignored** (ADR 0001 A7, so the cancellation rate is not understated – purged orders come from bronze, because silver has deleted them); `revenue_amount` = `total_amount` if status ≠ `CANCELLED` else 0; `dim_date` generated for a fixed range so a fact never points to a missing date; SCD1 dims; PII masked in `dim_customer` (Q4 a). |
| F6a | **Gold is a periodic batch job (Q2 = b), not part of the streaming job.** A separate Spark **batch** application (same `spark` image, own compose service, e.g. `gold`; lab style `spark-submit`/`python3 -m …` with `local[*]`-type master) that, every `GOLD_INTERVAL_SEC` (default **300 s**), reads the current **silver** Delta tables (and bronze `orders` for purged orders) by snapshot (no streaming, no checkpoint), builds the gold tables of F6 except `agg_order_flow_1m`, and writes them as Delta. Requirements: (1) **idempotent and atomic per table** – each run produces the same result for the same input (full overwrite or MERGE, ADR 0005), and a run killed midway leaves every gold table at its previous committed version, the next run repairs it; (2) a run never overlaps with the previous run; (3) the long-running form has `restart: unless-stopped`, a healthcheck that fails when no successful run finished for > 2 intervals, and one log line per run (`gold run … tables=… rows=… duration_ms=… version=…`, wording by modeler); (4) a one-shot form for tests and demos: `make gold` = stop the `gold` service, one run as a one-shot, always start the service again (single writer per gold table, ADR 0005 §4/§6); exit 0 on success **and on a skipped run** (told apart by its WARNING line), non-zero on failure; (5) a gold run that finds silver empty or missing (clean start) logs a WARNING and exits/continues without failing the service; (6) whether the service is a loop inside one Python process (one JVM kept alive) or a loop that starts a fresh `spark-submit` per run (JVM only during the run, lower memory between runs) is an ADR 0005 decision – the Head of Data's reason for (b) is **less memory risk**, so the ADR must justify its choice with a measured peak (AC21). |
| F7 | **Exactly-once writes in the streaming job.** Every Delta write in a `foreachBatch` handler (bronze, quarantine, silver, `agg_order_flow_1m`) is idempotent per (query, batch id): Delta `txnAppId` = a stable id per query/target (not the random query run id), `txnVersion` = `batchId` (or an equivalent mechanism chosen in ADR 0005). A re-run of a batch after a crash produces **no** second commit. The silver MERGE is also idempotent by construction (LSN guard). Graceful stop keeps the Task 4 drain behaviour. The gold batch job's idempotency is F6a (1). |
| F8 | **Order flow on Delta (stays streaming).** `order_flow_1m` and `order_flow_1m_console` stay in the streaming job (they are Task 4 stateful streaming queries with a watermark; a 5-min batch would not fit the per-minute grain). They read `bronze/orders` as a **Delta streaming source** (no explicit file schema) and write `gold/agg_order_flow_1m` (append of closed windows, Task 4 S9 unchanged). This is the **only** gold table written by the streaming job; the gold batch job never writes it. |
| F9 | **Checkpoints in MinIO.** One checkpoint directory per streaming query on `s3a://` (bucket/prefix → ADR 0005, e.g. `s3a://lake/_checkpoints/<query name>`; a leading `_` hides it from table listings), never shared, never inside a table directory. The gold batch job has no checkpoint. The local `spark_data` volume no longer holds output or checkpoints (it may be removed or kept for scratch/tmp – ADR). Unit of reset = all queries + all lake tables (bronze, silver, gold), deleted **together** (F11); gold is rebuilt by the next gold run. |
| F10 | **How to read the lake (README "Reading data from MinIO").** At least: (1) MinIO console `http://localhost:9001` – login, browse `lake/bronze|silver|gold`, what `_delta_log/` and `part-*.parquet` are, and why raw Parquet files must not be read without the Delta log (removed files, uncommitted files); (2) `mc ls` / `mc tree` via a one-shot container (no host install); (3) Spark SQL one-shot (`make spark-sql Q='SELECT … FROM delta.\`s3a://lake/silver/orders\`'`) incl. `DESCRIBE HISTORY` and time travel (`VERSION AS OF`); (4) an interactive PySpark shell in a one-shot container with the Delta/s3a config; (5) optionally Python `deltalake` (delta-rs) from the host with the S3 storage options (Q6). For each: the exact command and an example output. Plus a table catalogue: every table, layer, grain, key, partitioning, one-line meaning. |
| F11 | **Operations glue.** Makefile: `spark-reset` now stops the streaming job **and** the gold service, deletes the lake tables (bronze, silver, gold) **and** checkpoints in MinIO together (not the bucket, not other prefixes), then restarts both (the stream re-reads Kafka from `earliest`); `gold` = one gold run now (one-shot); `spark-sql` reads Delta on s3a; new `mc` helper target (e.g. `make lake-ls`); manual maintenance `lake-optimize` (Q9 a); `make test` gets a `T5-` section; the `T4-` checks keep their assertions but read the new Delta paths. `.env.example`: MinIO section (ports, credential placeholders, Spark access key per Q7 a), `GOLD_INTERVAL_SEC`. README: Task 5 section, ports table, RAM, "Reading data from MinIO", and a **"Known limitations"** section (F14). |
| F12 | **Configuration only from environment variables** (CLAUDE.md), for the streaming job **and** the gold job. `LAKE_ROOT=s3a://lake` and `CHECKPOINT_ROOT` (s3a) stay required for the stream; the gold job needs `LAKE_ROOT` and the S3 settings; new S3 endpoint/credential variables and `GOLD_INTERVAL_SEC` (names → ADR 0005). Missing credentials → exit 2 naming the variable. Secrets are never logged: the Task 4 start-up line logs the whole config ("no secrets in Task 4") → it must redact credentials from now on, and the gold job's start line likewise (AC22). |
| F14 | **README "Known limitations" (Q10 decision).** A section named "Known limitations" that states at least: (1) `RESET_DATA=true` drops and re-seeds the source tables without emitting CDC deletes and restarts the identity keys, so silver and gold keep stale rows of the previous key generation and no longer equal PostgreSQL; `make spark-reset` does **not** fix this while Kafka (7-day retention) still holds the old generation; (2) the supported way back to a consistent lake is the **clean-start procedure** `docker compose down -v && docker compose up -d --build` (wipes Postgres, Kafka, MinIO and all checkpoints; everything is rebuilt from the seed CSVs), with the exact commands and the expected time until healthy; (3) gold lags silver by up to one batch interval (~5 min, Q2 b); (4) `make spark-reset` loses bronze history older than Kafka retention (7 days). Task 4 limitations already in the README may move into this section. |
| F13 | **Tasks 1–3 untouched**; Task 4 behaviour unchanged except location, format, the order-flow source and idempotency. No change to the simulator, Postgres, connector, topics, subjects, broker/SR settings or the consumer. A needed change goes back to the analyst as an issue first. |

### Expected layout (illustration; binding names come from the data-modeler / ADR 0005)

```
lake/
  bronze/customers/  _delta_log/  ingest_date=2026-11-27/part-….snappy.parquet
  bronze/products/   bronze/orders/
  bronze/quarantine/<table>/            (only after the first quarantined row)
  silver/customers/  silver/products/  silver/orders/
  gold/dim_customer/  gold/dim_product/  gold/dim_date/  gold/fact_orders/
  gold/agg_daily_sales/                  (gold batch job, every ~5 min)
  gold/agg_order_flow_1m/                (streaming job, F8)
  _checkpoints/changes_customers/ … /order_flow_1m/ …   (location per ADR 0005)
```

---

## 3. Quality and sensitivity

**Known data issues and how Task 5 must treat them:**
- **Out-of-order and re-sent events** (Task 2 E7). Within a topic Kafka order = commit order; Debezium re-sends after a
  Connect crash carry the same `cdc_lsn`. Silver must apply only newer changes (LSN guard) and reduce each batch to one
  row per PK before `MERGE` (Delta fails a MERGE when several source rows match one target row).
- **Snapshot rows (`r`)** carry the snapshot LSN (Task 2 E7 caveat, S11.2): a guard that compares LSNs must not let a
  re-snapshot overwrite newer state or be skipped wrongly → modeler defines the rule, unit test required (AC23).
- **Deletes.** Orders purges (`d`, always a `CANCELLED` order older than `SIM_PURGE_AFTER_SEC`) and the Task 2 AC9
  fixture's master-data `c`→`d` (run by `make test`). Silver deletes the row (Q5); gold `fact_orders` keeps it with
  its last status (A7). A `d` for a key that silver never saw is ignored.
- **Cross-topic order** is not guaranteed: an order can arrive before its customer/product. Gold must not drop or
  orphan such facts (dims are SCD1 from silver; the fact keeps the natural key; FK check AC11 runs on a quiet stack,
  and the modeler decides whether an "unknown member" row is needed).
- **Two key generations after `RESET_DATA`** (Task 2 R13). Dropping and re-seeding the tables emits **no** `d` events,
  and identity keys restart at 1. Silver/gold would keep stale rows of the old generation whose keys are not reused,
  and a full lake reset does not help while Kafka (7 days) still holds the old generation. → **Q10 = (a), decided**:
  documented limitation in README "Known limitations" with the `down -v` clean-start procedure (F14, AC26);
  reconciliation ACs run within one key generation.
- **Decimals / timestamps**: exact `DecimalType` and µs timestamps from Task 4 must survive Delta and the MERGE
  (no `double`, ADR 0001 A6). AC9 compares sums and the µs checksum exactly with PG.
- **Schema evolution** (Task 2 E8 nullable column): Delta rejects a write with a new column unless schema evolution is
  enabled. Bronze needs `mergeSchema` on append; silver MERGE needs `spark.databricks.delta.schema.autoMerge.enabled`
  or an explicit rule (ADR). Task 4 AC13 must still pass on Delta (AC24).
- **Small files.** One commit per table per 10-s trigger ≈ 8 600 commits/day/table for bronze and silver, plus gold →
  many small files and a growing `_delta_log` (Delta writes a log checkpoint every 10 commits). Accepted in Task 5 with
  a documented manual maintenance command (Q9).

**Personal data (GDPR).** `customers` contains `first_name`, `last_name`, `email` (personal) and `city`
(quasi-identifier). All values are synthetic (`example.com`). New stores created by Task 5: MinIO volume
(bronze/silver/gold), MinIO console (browsable), README examples. Rules so far: Task 2 D7 "raw in Kafka, masking in
silver/gold"; Task 4 Q5 (a) "raw in change rows, never in logs"; ADR 0001 A7 direction "drop `email`, names →
initials in `dim_customer`". Bronze stays raw (faithful copy, same class as Kafka). Masking options → **Q4**
(recommendation: silver raw but cleaned, gold `dim_customer` masked: `customer_name` = initials, `email` dropped).
No customer value may appear in the Spark or MinIO logs (Task 4 AC22 extended, AC22). README examples query
customers only through masked gold columns or `count(*)`.

**Secrets and access.** New secrets: MinIO root user/password (and, if Q7 = a, a Spark access key/secret). Only in
`.env` (gitignored) and container env; never in git, never in logs, never in the README (placeholders only). MinIO
ports on loopback only (same accepted-risk model as ADR 0002 §10: no TLS, single user machine). The console uses the
root login; Spark uses the least-privileged key if Q7 = a.

**Retention.**
- Kafka: unchanged, 7 days. **Bronze now holds the long-term history** beyond Kafka retention. Consequence: a full
  reset (`make spark-reset`) re-reads Kafka from `earliest` and **loses bronze history older than 7 days** →
  documented warning in the runbook (rebuild-from-bronze is out of scope, Task 6 candidate).
- Delta: default log retention (30 days) and `VACUUM` retention (7 days) unchanged; no automatic `VACUUM`/`OPTIMIZE`
  (Q9). Time travel works within those defaults.
- Size estimate: ~60 change rows/min ≈ 85 MB/day raw for bronze before compression (Task 4 estimate) + silver/gold
  (≈ 1 MB current state, rewritten files until `VACUUM`) → a few hundred MB/day on `minio_data` including
  superseded silver files. Acceptable for a demo; `docker compose down -v` or `make spark-reset` clears it.
- MinIO and Spark container logs: json-file rotation `10m × 3` (like the consumer and spark).

---

## 4. Model suggestion (final model is the data-modeler's job)

- **Entities and layers:**

  | Layer | Table | Grain | Key | History | Source |
  |---|---|---|---|---|---|
  | bronze | `bronze/<table>` (3) | one CDC message | physical (`kafka_topic`, `kafka_partition`, `kafka_offset`); logical (`cdc_table`, PK, `cdc_lsn`) | append-only event log | Task 4 `changes/<table>`, unchanged contract S3/S4 |
  | bronze | `bronze/quarantine/<table>` | one rejected message | physical Kafka coordinates | append-only | Task 4 S6 |
  | silver | `silver/customers`, `silver/products`, `silver/orders` | one current row per PK | `customer_id` / `product_id` / `order_id` | SCD1, deletes applied | MERGE from the bronze batch (S11.2) |
  | gold | `dim_customer`, `dim_product` | one row per customer / product | `customer_key` = `customer_id`, `product_key` = `product_id` (lab) | SCD1 | silver |
  | gold | `dim_date` | one calendar day (UTC) | `date_key` int `yyyyMMdd` | static, fixed range 2024-01-01…2027-12-31 (M8) | generated |
  | gold | `fact_orders` | one row per order ever created | `order_id` (degenerate dim) + FKs `customer_key`, `product_key`, `order_date_key` | accumulating snapshot, purge ignored; rebuilt/merged by the gold batch run | silver orders + purged orders from bronze (modeler) |
  | gold | `agg_daily_sales` | one row per `order_date_key` | `order_date_key` | recomputed each gold batch run | `fact_orders` |
  | gold | `agg_order_flow_1m` | one closed 1-min window | `window_start` | append-only | Task 4 S9 on the bronze Delta source |

- **Silver columns (direction, S11.2):** business columns (typed, cleaned) + state enrichment (`order_date`,
  `is_final_status`) + lineage (`cdc_op`, `cdc_lsn`, `cdc_source_ts`, `kafka_offset`, `ingest_ts`); no raw structs,
  no change-only columns (`prev_status`, `status_transition`, `status_dwell_sec`, `is_amount_ok`,
  `unit_price_change`). Cleaning (`upper(country)`) and masking per Q4.
- **Gold columns:** Task 1 M8 table (`dim_customer`: `customer_name` or initials, `city` NULL → `Unknown`, `country`,
  `is_active`, `signup_date`; `dim_product`: `sku`, `product_name`, `category`, `list_price`, `weight_kg`,
  `is_available`; `fact_orders`: `order_ts`, `status_ts`, `status`, `payment_method`, `is_gift`, `is_cancelled`,
  `quantity`, `unit_price`, `total_amount`, `revenue_amount`; `agg_daily_sales`: `orders_cnt`, `cancelled_cnt`,
  `cancellation_rate`, `revenue_amount`). The KPIs "revenue per category / per country" are answered by
  `fact_orders` ⋈ dims (no separate aggregate unless the modeler adds one).
- **Partitioning (direction):** bronze keeps `ingest_date` (Task 4); silver and gold are small (≤ a few thousand rows)
  → unpartitioned; `fact_orders` optionally by `order_date_key` only if the modeler sees a reason.
- **Naming:** Task 1 M6 (`dim_<entity>`, `fact_<process>`, `agg_<topic>`, `_cnt`, `_amount`, `is_`), Task 4 S2.
- **Links:** Task 4 S3/S4/S6/S9/S11/S12; Task 1 M2/M6/M8; Task 2 E5/E7/E8/E9; Task 3 K10 (replay = reference for
  silver); ADR 0001 A6/A7; ADR 0004 §4/§5/§14.

## Data model

| | |
|---|---|
| Author | `data-modeler` (stage 3 Design – model), 2026-11-27 |
| Inputs | Blocks 1–5 and Head of Data decisions Q1–Q10 (Q2 = b, Q4 = a, Q5 = a); Task 4 `## Data model` S1–S13 (binding change-row contract, S11.2 = direction); Task 1 M5.4/M6/M7/M8/M9; Task 2 E7/E8; ADR 0001 A6/A7; ADR 0004 §4/§5/§14; `spark/app/typemap.py`, `spark/app/writer.py`; `data/*.csv` headers; `reference/spark-minio-starschema-lab.md` |
| Scope | **Binding** for Task 5: paths, grain, keys, columns/types/nullability, partitioning, history rules, the silver MERGE rule (L5), the gold build rules (L7–L9), masking, log wording (L11). No PostgreSQL table is created by Task 5; the "PG type" column names the **source** column |
| Marker | **→ ADR** = data-architect decides in ADR 0005. *(verify)* = Delta/Spark fact to confirm during build (unit test or probe) and correct here if it differs |

### L1. Logical model and placement

```
 Kafka shop.public.<t> ─► [Task 4 decode/validate/cast/enrich, unchanged] ─┬─ ok ─► bronze/<t>            (append, 1 row per message)
                                                                            │        └─► reduce per PK ─► MERGE silver/<t>   (same foreachBatch, after bronze)
                                                                            └─ fail ─► bronze/quarantine/<t> (append)
 bronze/orders (Delta streaming source) ─► S9 watermark/dedup/window ─► gold/agg_order_flow_1m (append, closed windows)

 gold batch run every GOLD_INTERVAL_SEC (snapshot reads, pinned versions):
   silver/customers ─► dim_customer      silver/products ─► dim_product      generated ─► dim_date
   silver/orders ∪ purged orders (bronze/orders, cdc_op='d', not in silver) ─► fact_orders ─► agg_daily_sales
```

| Layer | Table (path under `s3a://lake/`) | Grain | Key (unique) | History rule | Writer | Partitioning |
|---|---|---|---|---|---|---|
| bronze | `bronze/customers`, `bronze/products`, `bronze/orders` | one row per Kafka message with a non-null value that passed S7 | physical (`kafka_topic`, `kafka_partition`, `kafka_offset`); logical event id (`cdc_table`, `<pk>`, `cdc_lsn`) | **append-only event log** (Delta table property `delta.appendOnly=true`, L3) | streaming job, query `changes_<t>` | `ingest_date` |
| bronze | `bronze/quarantine/customers` … `/orders` | one row per rejected message | (`kafka_topic`, `kafka_partition`, `kafka_offset`) | append-only (`delta.appendOnly=true`) | streaming job, query `changes_<t>` | `ingest_date` |
| silver | `silver/customers` | one row per **current** customer in PG | `customer_id` | **SCD1**, hard delete (Q5 a) | streaming job, query `changes_customers` (MERGE) | none |
| silver | `silver/products` | one row per current product | `product_id` | SCD1, hard delete | `changes_products` | none |
| silver | `silver/orders` | one row per current order (purged orders absent) | `order_id` | SCD1, hard delete | `changes_orders` | none |
| gold | `gold/dim_customer` | one row per customer in silver + 1 unknown member | `customer_key` | SCD1, **full overwrite per gold run** | gold batch job | none |
| gold | `gold/dim_product` | one row per product in silver + 1 unknown member | `product_key` | SCD1, full overwrite per run | gold batch job | none |
| gold | `gold/dim_date` | one calendar day (UTC) | `date_key` | static range, full overwrite per run (deterministic) | gold batch job | none |
| gold | `gold/fact_orders` | one row per order **ever created** in the current key generation (purged included) | `order_id` | accumulating snapshot, rebuilt by full overwrite per run; purge ignored (A7) | gold batch job | none |
| gold | `gold/agg_daily_sales` | one row per `order_date_key` that has ≥ 1 order | `order_date_key` | recomputed, full overwrite per run | gold batch job | none |
| gold | `gold/agg_order_flow_1m` | one closed 1-minute window (Task 4 S9) | `window_start` | append-only, exactly-once (L10) | streaming job, query `order_flow_1m` | none |

Why no partitioning outside bronze: silver and gold hold ≤ a few thousand rows; partitions would only multiply small
files. Bronze keeps `ingest_date` (Task 4 S4: pruned and retained by arrival, a replay never rewrites an old partition).
`fact_orders` is **not** partitioned by `order_date_key`: the full overwrite rewrites everything each run anyway, and
~600 daily partitions of a few KB each would be the small-file problem in its worst form.

Why gold is a **full overwrite** and not a MERGE: the inputs are tiny; a deterministic rebuild from pinned snapshots is
idempotent by construction (F6a 1), atomic per table (one Delta commit), heals late-arriving dimension members by
itself (L8) and needs no gold-side state or watermark. The cost (rewriting ≈ 1 MB per run) is negligible.

### L2. Naming (Task 1 M6, Task 4 S2 – applications only, no new rule)

| Rule | Applied as |
|---|---|
| Paths | `bronze/<pg table>`, `bronze/quarantine/<pg table>`, `silver/<pg table>`, `gold/dim_<entity>`, `gold/fact_orders` (lab name, M6), `gold/agg_<topic>`. Checkpoints are **not** tables and live outside these prefixes (→ ADR, e.g. `s3a://lake/_checkpoints/<query>`) |
| Business columns | PG names and order (bronze, silver); gold renames only where M8 says so (`customer_key`, `product_key`, `order_date_key`, `list_price`, `status_ts`, `signup_date`) |
| Dimension keys | `<entity>_key` (int); date keys `<x>_date_key` (int `yyyyMMdd`); unknown member = `-1` |
| Lineage | `cdc_*`, `kafka_*`, `ingest_*` exactly as Task 4 S3 |
| `dim_date` | `calendar_date` instead of M8's `date` (M6 `_date` suffix; avoids a reserved word that needs backticks in Spark SQL and in `deltalake`/SQL engines) |
| `_at` | not used |

### L3. Bronze (Delta) – `bronze/<table>` and `bronze/quarantine/<table>`

**Contract = Task 4 S3 + S4 + S6, unchanged** (column names, order, Spark types, logical nullability, partition column
`ingest_date` last). Only path, format and two table properties change:

| Item | Rule |
|---|---|
| Columns | `bronze/<t>` = Task 4 S4 business + enrichment columns of `<t>`, then S3 C1–C23. `bronze/quarantine/<t>` = S6 1–15. Delta types: `IntegerType`→`integer`, `LongType`→`long`, `StringType`→`string`, `BooleanType`→`boolean`, `DecimalType(p,s)`→`decimal(p,s)`, `TimestampType`→`timestamp` (UTC instant, µs; **not** `timestamp_ntz`), `DateType`→`date`, `BinaryType`→`binary`, structs kept as nested `struct` |
| Nullability | Logical (S3/S4 "NN"), enforced by S7 – **no** Delta `NOT NULL` or `CHECK` constraints: the Kafka/AVRO decode produces nullable Spark fields, and a column constraint would turn an upstream contract break into a crashed query instead of a quarantine row |
| Write | `append` only, one commit per table per micro-batch, idempotent per (query, batch) (L10). `mergeSchema=true` on append (E8 nullable column, L12) |
| Table properties | `delta.appendOnly=true` (Delta then rejects any UPDATE/DELETE/MERGE, so AC8's "append-only" is enforced, not only observed). Quarantine the same. *(verify)* that `OPTIMIZE` and `VACUUM` of `make lake-optimize` are allowed on an append-only table (they are not data changes); if not, `lake-optimize` skips bronze |
| Creation | `bronze/orders` must exist **before** `order_flow_1m` starts (a Delta streaming source on a missing path fails, like P4 in Task 4). The schema is only known after the target schema is resolved from SR, so the job creates the empty table from the `changes_orders` output schema before starting the order-flow queries (→ ADR: mechanism, replaces `ensure_dir`) |
| Row image | as Task 4: business columns = `after` for `r`/`c`/`u`, = `before` for `d`. **Consequence used by gold:** a `d` row of `bronze/orders` carries the purged order's last state (status `CANCELLED`) in its typed columns |

### L4. Silver (Delta) – contracts

Built from the **valid** change rows of the same micro-batch (never from quarantine). Columns: the business columns of
Task 4 S4 (PG order), state enrichment (orders only), then a fixed lineage block. Dropped against bronze: raw structs
(`before`, `after`, `cdc_source`, `cdc_transaction`), change-only columns (`prev_status`, `status_transition`,
`status_dwell_sec`, `is_amount_ok`, `unit_price_change`), `cdc_is_delete`, `cdc_ts*`, `cdc_tx_id`, `cdc_table`,
`kafka_*` except `kafka_offset`, `ingest_date`. "NN" = never null in a written row (logical, as in bronze).

**`silver/customers`** (PK `customer_id`) – raw but cleaned (Q4 a): PII stays (silver reconciles with PG, AC9); not
shared outside the platform team; never logged.

| # | Column | PG type (source) | Spark / Delta type | Null | Derivation from the bronze row `b` |
|---|---|---|---|---|---|
| 1 | `customer_id` | `INTEGER` identity | `IntegerType` / `integer` | NN | `b.customer_id` – **PK** |
| 2 | `first_name` | `TEXT` | `StringType` / `string` | NN | `b.first_name` (PII) |
| 3 | `last_name` | `TEXT` | `StringType` | NN | `b.last_name` (PII) |
| 4 | `email` | `TEXT` | `StringType` | NN | `b.email` (PII) |
| 5 | `city` | `TEXT` NULL | `StringType` | **null** | `b.city`; null stays null (AC9 compares the null count with PG) |
| 6 | `country` | `TEXT` | `StringType` | NN | `upper(trim(b.country))` – the E5/M7 cleaning (seed values are already ISO-2 upper case, so PG and silver agree today) |
| 7 | `is_active` | `BOOLEAN` | `BooleanType` / `boolean` | NN | verbatim |
| 8 | `signup_ts` | `TIMESTAMPTZ` | `TimestampType` / `timestamp` | NN | verbatim (µs) |
| 9–15 | lineage block | – | – | – | see below |

**`silver/products`** (PK `product_id`)

| # | Column | PG type | Spark / Delta type | Null | Derivation |
|---|---|---|---|---|---|
| 1 | `product_id` | `INTEGER` identity | `IntegerType` | NN | **PK** |
| 2 | `sku` | `TEXT` | `StringType` | NN | verbatim |
| 3 | `product_name` | `TEXT` | `StringType` | NN | verbatim |
| 4 | `category` | `TEXT` | `StringType` | NN | verbatim (values are a closed, clean set in the seed; no cleaning, so silver = PG) |
| 5 | `unit_price` | `NUMERIC(10,2)` | `DecimalType(10,2)` / `decimal(10,2)` | NN | verbatim (exact, A6) |
| 6 | `weight_kg` | `NUMERIC(10,3)` | `DecimalType(10,3)` | NN | verbatim |
| 7 | `stock_qty` | `INTEGER` | `IntegerType` | NN | verbatim |
| 8 | `is_available` | `BOOLEAN` | `BooleanType` | NN | verbatim |
| 9 | `created_ts` | `TIMESTAMPTZ` | `TimestampType` | NN | verbatim |
| 10–16 | lineage block | | | | |

**`silver/orders`** (PK `order_id`; `customer_id`, `product_id` are **not** checked against silver – E7, cross-topic order)

| # | Column | PG type | Spark / Delta type | Null | Derivation |
|---|---|---|---|---|---|
| 1 | `order_id` | `INTEGER` identity | `IntegerType` | NN | **PK** |
| 2 | `customer_id` | `INTEGER` FK | `IntegerType` | NN | verbatim |
| 3 | `product_id` | `INTEGER` FK | `IntegerType` | NN | verbatim |
| 4 | `quantity` | `INTEGER` | `IntegerType` | NN | verbatim |
| 5 | `unit_price` | `NUMERIC(10,2)` | `DecimalType(10,2)` | NN | verbatim |
| 6 | `total_amount` | `NUMERIC(10,2)` | `DecimalType(10,2)` | NN | verbatim (AC9 exact sum) |
| 7 | `status` | `TEXT` | `StringType` | NN | verbatim |
| 8 | `payment_method` | `TEXT` | `StringType` | NN | verbatim |
| 9 | `is_gift` | `BOOLEAN` | `BooleanType` | NN | verbatim |
| 10 | `order_ts` | `TIMESTAMPTZ` | `TimestampType` | NN | verbatim |
| 11 | `updated_ts` | `TIMESTAMPTZ` | `TimestampType` | NN | verbatim (AC9 µs checksum) |
| 12 | `order_date` | – | `DateType` / `date` | NN | `b.order_date` (Task 4 S8: `to_date(order_ts)` UTC) |
| 13 | `is_final_status` | – | `BooleanType` | NN | `b.is_final_status` (S8) |
| 14–20 | lineage block | | | | |

**Lineage block** (same 7 columns, same order, at the end of every silver table):

| Column | Spark / Delta type | Null | Meaning |
|---|---|---|---|
| `cdc_op` | `StringType` | NN | op of the change that produced the current row: `r`, `c` or `u` (never `d` – a `d` deletes the row) |
| `cdc_is_snapshot` | `BooleanType` | NN | that change was a snapshot read (S3 C2). **Needed by the MERGE guard** (L5 rule G2) |
| `cdc_lsn` | `LongType` / `long` | NN | `source.lsn` of that change – the ordering key of the guard |
| `cdc_source_ts` | `TimestampType` | NN | commit time (ms) of that change (AC14 silver freshness) |
| `kafka_offset` | `LongType` | NN | offset of that change (tie-break and guard G2; one partition per CDC topic, Task 2 E7) |
| `ingest_ts` | `TimestampType` | NN | processing time of the micro-batch that applied it |
| `ingest_batch_id` | `LongType` | NN | `batchId` of that micro-batch (debugging, AC15) |

Silver tables have **no** Delta constraints (same reason as bronze) and no table properties beyond defaults. They must
exist before the first MERGE (a first batch may hold only `d` rows): created empty with exactly this schema at query
start if missing (→ ADR: `CREATE TABLE IF NOT EXISTS` vs. create-on-first-batch).

### L5. Silver MERGE rule (binding; per micro-batch, in the `changes_<t>` `foreachBatch` handler, **after** the bronze append)

**Step 1 – input.** The batch's valid change rows of table `<t>` (the frame just appended to `bronze/<t>`), projected
to the silver columns of L4 plus `cdc_is_delete`. Quarantined rows never reach this step.

**Step 2 – in-batch reduction** (Delta fails a MERGE when two source rows match one target row, R3): keep exactly one
row per PK, the one with the **highest `kafka_offset`** (`row_number() OVER (PARTITION BY <pk> ORDER BY kafka_offset DESC) = 1`).
Why offset and not LSN: per PK the offset order is the commit order (one partition, E7), it is the K10 replay rule that
AC10 uses as reference, and it handles the snapshot race of G2 inside one batch the same way as across batches.
Offsets are unique per partition, so there are no ties.

**Step 3 – MERGE** into `silver/<t>` on `t.<pk> = s.<pk>` with the guard

```
G(s, t) :=  s.cdc_lsn > t.cdc_lsn                                                    -- G1: newer change
         OR (t.cdc_is_snapshot AND NOT s.cdc_is_snapshot AND s.kafka_offset > t.kafka_offset)   -- G2: streamed change after a snapshot row
```

| Clause (in this order) | Action |
|---|---|
| `WHEN MATCHED AND G(s,t) AND s.cdc_op = 'd'` | **DELETE** |
| `WHEN MATCHED AND G(s,t)` | **UPDATE SET** every silver column from `s` (incl. the lineage block) |
| `WHEN NOT MATCHED AND s.cdc_op <> 'd'` | **INSERT** every silver column |
| matched and not `G`, or not matched and `d` | no action (stale / duplicate event; delete of a key silver never saw) |

Why each part:
- **G1 (LSN guard, Task 2 E7).** Per PK, PostgreSQL row locks serialise the changes, so the change LSN grows with commit
  order. A Debezium re-send after a Connect crash carries the **original** LSN with a **new** offset; `>` (not `≥`)
  makes it a no-op. After `RESET_DATA` the WAL keeps growing, so G1 still holds (the key-generation problem is Q10).
- **G2 (snapshot caveat, Task 2 E7 / R4).** Snapshot `r` rows carry the **snapshot** LSN (one value for the whole
  snapshot). A transaction that wrote row X *before* the snapshot's consistent point but **committed after** it is not
  in the snapshot and is streamed afterwards with its **change** LSN, which is **lower** than the snapshot LSN. G1 alone
  would reject that newer change and silver would stay stale forever. Every non-snapshot event that follows a snapshot
  row in the same topic (higher offset) was committed after the snapshot point, so it wins. Once it is applied the
  stored row is no longer a snapshot row and G1 alone rules again. With the simulator's ms-long autocommit
  transactions this race is rare but possible (the Task 2 snapshot ran while the simulator was writing).
- **Re-snapshot** (a later `r` for an existing key, e.g. a re-created connector): the new snapshot LSN is higher than
  any earlier change, so G1 applies it; a duplicate `r` (same LSN) is a no-op.
- **Deletes.** `d` with a newer LSN removes the row (Q5 a: silver = PG). A `d` for an unknown key is ignored (the AC9
  fixture's `c`+`d` in one batch reduces to the `d` → nothing happens; split over two batches → insert then delete).
- **Idempotent by construction (F7).** Re-running the same batch: every source row now equals its target row
  (`s.cdc_lsn = t.cdc_lsn`, same offset) → G false; deleted keys are not matched and are `d` → ignored. The result is
  the same table; Delta may still commit an empty MERGE unless the L10 txn guard skips it.

**Known, accepted transient** (document in the README next to the silver table): a Connect re-send that replays
`u(L1)` of an order **after** its purge `d(L2)` was applied in an earlier batch is *not matched* and re-inserts the
order; the re-sent `d(L2)` that always follows (re-sends replay the whole suffix in WAL order) deletes it again one
micro-batch later. The same "stale for ≤ one trigger" window exists when a batch boundary splits a re-sent suffix.
Avoiding it needs delete markers (soft delete), which Q5 rejected. AC9/AC10 run on a quiet stack, where it cannot occur.

**Unit test cases (AC23):** insert; update with higher LSN; older LSN ignored; equal LSN (re-send) ignored; `d` newer →
delete; `d` for unknown key ignored; `c`+`u`+`d` of one key in one batch → nothing inserted; `c`+`u` in one batch →
the `u` state; snapshot `r(L=100, off=1)` then streamed `u(L=90, off=5)` → `u` applied (G2), both in one batch and
across two batches; then re-sent `u(L=90, off=9)` → ignored; re-snapshot `r(L=500)` after `u(L=400)` → applied;
`r` duplicate → ignored; same batch MERGEd twice → identical table; `city` null preserved; decimals/µs unchanged.

### L6. Gold dimensions

Built by the gold batch job from the pinned silver snapshot (L9). Dimension keys are the **natural ids** (lab, M8):
SCD1 needs no surrogate, and the natural id is stable across runs, across `make spark-reset` and across gold rebuilds
(a generated `row_number()` key would renumber whenever a member is deleted or arrives late, silently breaking any
saved query). Only the unknown member gets an artificial key, the constant `-1` (identity keys start at 1, so it
cannot collide).

**`gold/dim_customer`** (masked, Q4 a)

| # | Column | Spark / Delta type | Null | Derivation from `silver/customers` `c` | Unknown member (`-1`) |
|---|---|---|---|---|---|
| 1 | `customer_key` | `IntegerType` | NN | `c.customer_id` – **PK** | `-1` |
| 2 | `customer_name` | `StringType` | NN | **masked initials:** `concat(initial(c.first_name), '. ', initial(c.last_name), '.')` with `initial(x) = coalesce(upper(substring(trim(x), 1, 1)), '?')` and `''` treated as null → e.g. `Anna Kowalska` → `A. K.` | `Unknown` |
| 3 | `city` | `StringType` | NN | `coalesce(c.city, 'Unknown')` (M8) | `Unknown` |
| 4 | `country` | `StringType` | NN | `c.country` (already upper-cased in silver) | `Unknown` |
| 5 | `is_active` | `BooleanType` | NN | `c.is_active` | `false` |
| 6 | `signup_date` | `DateType` | **null** | `to_date(c.signup_ts)` (UTC) | `NULL` |

Not in gold: `first_name`, `last_name`, `email` (dropped, A7/Q4 a), `signup_ts` (date grain is enough). `city` and
`country` stay (Q4 a: needed for the "revenue per country" KPI; `city` is a quasi-identifier, accepted for synthetic
data). Initials are **not** unique and not reversible on purpose; the masking function is one pure function with a
unit test (AC23).

**`gold/dim_product`**

| # | Column | Spark / Delta type | Null | Derivation from `silver/products` `p` | Unknown member (`-1`) |
|---|---|---|---|---|---|
| 1 | `product_key` | `IntegerType` | NN | `p.product_id` – **PK** | `-1` |
| 2 | `sku` | `StringType` | NN | `p.sku` | `UNKNOWN` |
| 3 | `product_name` | `StringType` | NN | `p.product_name` | `Unknown` |
| 4 | `category` | `StringType` | NN | `p.category` | `Unknown` |
| 5 | `list_price` | `DecimalType(10,2)` | **null** | `p.unit_price` (current list price; **never** used for revenue, M7) | `NULL` |
| 6 | `weight_kg` | `DecimalType(10,3)` | **null** | `p.weight_kg` | `NULL` |
| 7 | `is_available` | `BooleanType` | NN | `p.is_available` | `false` |

Not in gold: `stock_qty` (operational), `created_ts`.

**`gold/dim_date`** (generated, no source)

| # | Column | Spark / Delta type | Null | Derivation from the generated `calendar_date` `d` |
|---|---|---|---|---|
| 1 | `date_key` | `IntegerType` | NN | `cast(date_format(d, 'yyyyMMdd') AS int)` – **PK** |
| 2 | `calendar_date` | `DateType` | NN | `d` |
| 3 | `year` | `IntegerType` | NN | `year(d)` |
| 4 | `quarter` | `IntegerType` | NN | `quarter(d)` |
| 5 | `month` | `IntegerType` | NN | `month(d)` |
| 6 | `day` | `IntegerType` | NN | `dayofmonth(d)` |
| 7 | `day_of_week` | `IntegerType` | NN | ISO: `weekday(d) + 1` (1 = Monday … 7 = Sunday). Not Spark's `dayofweek` (1 = Sunday) |
| 8 | `is_weekend` | `BooleanType` | NN | `weekday(d) >= 5` |

**Range:** `sequence(least(DATE'2024-01-01', min_order_date), greatest(DATE'2027-12-31', max_order_date), interval 1 day)`
where `min/max_order_date` come from the fact rows of the **same run**. On today's data (seed orders from 2025-10,
simulator `now()`) this is exactly M8's fixed range: **1 461 rows, `20240101` … `20271231`** (AC11). The extension
clause means a fact can never point to a missing date (no unknown date member is needed), and the output stays
deterministic for a given input. No unknown member in `dim_date`.

### L7. Gold fact and aggregate

**Input of `fact_orders`** (pinned versions, L9):
- `S` = `silver/orders` – current orders (`is_purged = false`).
- `P` = purged orders = rows of `bronze/orders` with `cdc_op = 'd'`, reduced to one row per `order_id` (highest
  `kafka_offset`), **anti-joined** with `S` on `order_id` (`is_purged = true`). Their typed business columns are the
  `before` image = the last state before the purge (L3), always `CANCELLED` (Task 1 Q10).
- `fact input = S ∪ P` (disjoint by construction). This is "apply `r`/`c`/`u`, ignore `d`" (A7) without replaying the
  whole bronze history each run: only `d` rows of bronze are read (column-pruned).
- Why not from bronze alone (latest non-`d` event per key): it needs a window over every bronze orders row every 5 min
  and re-implements the L5 guard; silver already is that result.

**`gold/fact_orders`** (grain: one row per `order_id`; columns per M8 + `is_purged` + `cdc_lsn`)

| # | Column | Spark / Delta type | Null | Derivation from the fact input `o` |
|---|---|---|---|---|
| 1 | `order_id` | `IntegerType` | NN | `o.order_id` – **PK**, degenerate dimension |
| 2 | `customer_key` | `IntegerType` | NN | `o.customer_id` if it exists in `dim_customer` of this run, else `-1` (unknown member, L8) |
| 3 | `product_key` | `IntegerType` | NN | `o.product_id` if it exists in `dim_product` of this run, else `-1` |
| 4 | `order_date_key` | `IntegerType` | NN | `cast(date_format(o.order_date, 'yyyyMMdd') AS int)` (FK `dim_date`) |
| 5 | `order_ts` | `TimestampType` | NN | `o.order_ts` |
| 6 | `status_ts` | `TimestampType` | NN | `o.updated_ts` (time of the last status change, M8) |
| 7 | `status` | `StringType` | NN | `o.status` (degenerate) |
| 8 | `payment_method` | `StringType` | NN | `o.payment_method` (degenerate) |
| 9 | `is_gift` | `BooleanType` | NN | `o.is_gift` |
| 10 | `is_cancelled` | `BooleanType` | NN | `o.status = 'CANCELLED'` |
| 11 | `is_purged` | `BooleanType` | NN | `true` for rows from `P`, `false` for rows from `S` (explains AC12 "PG count + purged count") |
| 12 | `quantity` | `IntegerType` | NN | `o.quantity` |
| 13 | `unit_price` | `DecimalType(10,2)` | NN | `o.unit_price` (price on the order, not the list price) |
| 14 | `total_amount` | `DecimalType(10,2)` | NN | `o.total_amount` |
| 15 | `revenue_amount` | `DecimalType(10,2)` | NN | `CASE WHEN o.status <> 'CANCELLED' THEN o.total_amount ELSE CAST(0 AS DECIMAL(10,2)) END` |
| 16 | `cdc_lsn` | `LongType` | NN | `o.cdc_lsn` – which change the row reflects (lineage; lets a reader compare a fact row with bronze) |

**`gold/agg_daily_sales`** (computed from the `fact_orders` frame of the **same run**, not re-read)

| # | Column | Spark / Delta type | Null | Formula (group by `order_date_key`) |
|---|---|---|---|---|
| 1 | `order_date_key` | `IntegerType` | NN | group key – **PK**, FK `dim_date` |
| 2 | `orders_cnt` | `LongType` | NN | `count(*)` (purged included, A7) |
| 3 | `cancelled_cnt` | `LongType` | NN | `count_if(is_cancelled)` |
| 4 | `cancellation_rate` | `DecimalType(5,4)` | NN | `cast(round(cast(cancelled_cnt AS decimal(20,0)) / orders_cnt, 4) AS decimal(5,4))` – exact decimal division, HALF_UP to 4 dp (e.g. `0.1250`); `orders_cnt ≥ 1` by grain, so no division by zero |
| 5 | `revenue_amount` | `DecimalType(20,2)` | NN | `sum(revenue_amount)` (Spark widens `decimal(10,2)` sums to `decimal(20,2)`; exact) |

Days without orders have no row (grain); a BI tool that wants zero days joins `dim_date`. The block 1 KPIs map as:
orders/revenue per day and cancellation rate → `agg_daily_sales`; funnel → `fact_orders` grouped by `status`;
revenue per category / per country → `fact_orders` ⋈ `dim_product` / `dim_customer` on the keys.

### L8. Unknown members and late-arriving dimensions

- An order can reach silver before its customer/product (cross-topic order, E7) or reference a master row that was
  deleted (only the AC9 fixture deletes master data, and its rows have no orders). Such fact rows get
  `customer_key = -1` / `product_key = -1` instead of being dropped (a dropped fact would understate revenue) or
  orphaned (AC11 = 0 orphans).
- Because every gold run rebuilds from silver, the next run after the dimension member arrives re-links the fact to
  the real key – no gold-side "fix-up" logic.
- Both dims therefore always contain the `-1` row: **`dim_customer` = silver customers + 1, `dim_product` = silver
  products + 1** (AC11, as the spec already allows). On a quiet stack `SELECT count(*) FROM fact_orders WHERE
  customer_key = -1 OR product_key = -1` must be `0` (proposed addition to AC11, issue I2).

### L9. Gold batch run – consistency, write order, idempotency

1. **Pin the sources once per run, in this order:** `silver/customers`, `silver/products`, `silver/orders` (latest
   version each), **then** `bronze/orders` (latest version). Every read uses `versionAsOf` = the pinned version. Why
   this order: the streaming handler commits bronze **before** silver for the same batch, so a bronze version read
   after silver contains every `d` that silver has already applied; a purge is therefore never missing from both `S`
   and `P`. (A `d` seen in bronze but not yet applied in silver is harmless: the order is still in `S` and the
   anti-join drops it from `P`.)
2. **Missing or empty source** (clean start): if any silver table or `bronze/orders` does not exist yet, the run writes
   nothing, logs the L11 `skipped` WARNING and counts as "not failed" (F6a 5). An existing but empty silver table is a
   valid input (dims then hold only `-1`).
3. **Build** all five frames from the pinned inputs; no wall-clock value enters any gold column (two runs on the same
   pinned input are row-for-row identical, AC15b/AC23).
4. **Write, each as one Delta `overwrite` commit, in this order:** `dim_date`, `dim_customer`, `dim_product`,
   `fact_orders`, `agg_daily_sales`. Dims first so that a run killed midway never leaves a new fact pointing at a
   missing dim member; the agg last because it derives from the fact. Each table moves atomically from one committed
   version to the next (F6a 1); cross-table consistency is restored by the next run. Schema changes of a gold table
   need an explicit `overwriteSchema` and a spec change – gold selects **explicit columns**, never `*`, so an upstream
   E8 column never leaks into gold.
5. **Never write `gold/agg_order_flow_1m`** (F8).

### L10. Exactly-once writes in the streaming job (model requirement; mechanism → ADR)

| Target | Idempotency key | Note |
|---|---|---|
| `bronze/<t>`, `bronze/quarantine/<t>` | Delta `txnAppId` = `<stable query id>:<output>` (e.g. `…:bronze:orders`, `…:quarantine:orders`), `txnVersion` = `batchId` | a re-run batch is skipped by Delta → 0 duplicate offsets (AC15) |
| `silver/<t>` | the same txn mechanism if Delta 3.2 honours it for MERGE *(verify)*; otherwise the L5 guard alone (idempotent result, possibly one empty MERGE commit) | either satisfies F7 |
| `gold/agg_order_flow_1m` | `txnAppId` = `<stable query id>:gold:agg_order_flow_1m`, `txnVersion` = `batchId` | no window twice without `DISTINCT` (AC13/AC15) |

"Stable query id" (model requirement): stable across restarts **from the same checkpoint**, and **different** after a
checkpoint is deleted. Recommended: Spark's `StreamingQuery.id` (persisted in the checkpoint `metadata`; `runId`
changes on every start and must not be used). Reason: with a constant id such as the query name, deleting a checkpoint
but keeping a table would restart `batchId` at 0 and Delta would **silently skip every write** until the old batch id
is passed – data loss. If the ADR picks the query name, the "tables and checkpoints are deleted together" rule (F9,
F11) becomes load-bearing and must be enforced by `make spark-reset` (issue A1).

Handler order per micro-batch of `changes_<t>`: quarantine append → bronze append → silver MERGE (bronze strictly
before silver; L9 1 depends on it). `ingest_ts` stays in the streaming plan (ADR 0004 §5) so a re-run batch is
byte-identical.

### L11. Log wording (binding parts in `code`; never a row value, never a credential)

| When | Level | Line |
|---|---|---|
| Task 4 progress, quarantine, tombstones, unmapped column | as S10 | **unchanged** (the `T4-` checks grep them) |
| Streaming start-up | INFO | S10 start line with `lake_root=s3a://lake checkpoint_root=<s3a …> format=delta`; credentials **redacted** (`***`) or absent (AC5, AC22) |
| Silver MERGE, one per non-empty batch | INFO | `silver query=changes_<t> batch=<batch_id> source_rows=<n> inserted=<n> updated=<n> deleted=<n> skipped=<n> version=<delta version> duration_ms=<n>` – `source_rows` = rows after the L5 reduction; `inserted/updated/deleted` from the MERGE metrics; `skipped = source_rows − inserted − updated − deleted` |
| Batch skipped by the txn guard (if detectable) | WARNING | `duplicate batch skipped query=<name> batch=<batch_id> table=<layer>/<table>` |
| Gold service / one-shot start | INFO | `gold start spark=<version> lake_root=<…> interval_sec=<n>` (no credentials) |
| Gold run start | INFO | `gold run start started=<ISO-8601 UTC> sources=silver/customers@<v>,silver/products@<v>,silver/orders@<v>,bronze/orders@<v>` |
| Gold run success | INFO | `gold run status=ok started=<ISO-8601 UTC> tables=5 rows=dim_customer:<n>,dim_product:<n>,dim_date:<n>,fact_orders:<n>,agg_daily_sales:<n> version=dim_customer:<v>,dim_product:<v>,dim_date:<v>,fact_orders:<v>,agg_daily_sales:<v> duration_ms=<n>` |
| Gold run skipped (missing source) | WARNING | `gold run status=skipped started=<ISO-8601 UTC> reason=missing_source table=<layer>/<table>` |
| Gold run failed | ERROR | `gold run status=failed started=<ISO-8601 UTC> error=<exception class> duration_ms=<n>` (class only – a message may contain values) |

All gold lines contain `gold run` (AC11/AC14/AC17 grep). The healthcheck (F6a 3) can key on the last `status=ok`
(→ ADR).

### L12. Source-to-target mapping (CSV → PostgreSQL → Kafka → bronze → silver → gold)

Kafka/AVRO column = Task 2 E5 (`decimal.handling.mode=string`, ZonedTimestamp strings). Bronze always also keeps the
raw string in `before.<col>` / `after.<col>`; the "bronze" column below is the typed Task 4 column.

| CSV column | PG column / type | AVRO (value) | bronze (typed) | silver | gold | Transformation / masking |
|---|---|---|---|---|---|---|
| customers.customer_id | `customer_id INTEGER` PK | `int` | `customer_id` int | `customer_id` int PK | `dim_customer.customer_key` | identity (natural key) |
| customers.first_name | `TEXT` | `string` | `first_name` | `first_name` (raw) | in `customer_name` | gold: initial only (Q4 a) |
| customers.last_name | `TEXT` | `string` | `last_name` | `last_name` (raw) | in `customer_name` | gold: initial only → `A. K.` |
| customers.email | `TEXT` | `string` | `email` | `email` (raw) | – | **dropped in gold** (Q4 a) |
| customers.city | `TEXT` NULL | `["null","string"]` | `city` (null kept) | `city` (null kept) | `dim_customer.city` | gold `coalesce(city,'Unknown')` |
| customers.country | `TEXT` | `string` | `country` | `country` | `dim_customer.country` | silver `upper(trim())` |
| customers.is_active | `BOOLEAN` | `boolean` | `is_active` | `is_active` | `dim_customer.is_active` | – |
| customers.signup_ts | `TIMESTAMPTZ` | ZonedTimestamp `string` | `signup_ts` timestamp | `signup_ts` | `dim_customer.signup_date` | gold `to_date` (UTC) |
| products.product_id | `INTEGER` PK | `int` | `product_id` | `product_id` PK | `dim_product.product_key` | identity |
| products.sku / product_name / category | `TEXT` | `string` | same | same | `dim_product.*` same names | – |
| products.unit_price | `NUMERIC(10,2)` | `string` | `unit_price` decimal(10,2) | `unit_price` | `dim_product.list_price` | rename; not used for revenue |
| products.weight_kg | `NUMERIC(10,3)` | `string` | `weight_kg` decimal(10,3) | `weight_kg` | `dim_product.weight_kg` | – |
| products.stock_qty | `INTEGER` | `int` | `stock_qty` | `stock_qty` | – | operational, not in gold |
| products.is_available | `BOOLEAN` | `boolean` | `is_available` | `is_available` | `dim_product.is_available` | – |
| products.created_ts | `TIMESTAMPTZ` | ZonedTimestamp | `created_ts` | `created_ts` | – | – |
| – (Task 4 S8) | – | – | `unit_price_change` | – | – | change-only, bronze only |
| orders.order_id | `INTEGER` PK | `int` | `order_id` | `order_id` PK | `fact_orders.order_id` | degenerate dim |
| orders.customer_id | `INTEGER` FK | `int` | `customer_id` | `customer_id` | `fact_orders.customer_key` | `-1` if not in `dim_customer` (L8) |
| orders.product_id | `INTEGER` FK | `int` | `product_id` | `product_id` | `fact_orders.product_key` | `-1` if not in `dim_product` |
| orders.quantity | `INTEGER` | `int` | `quantity` | `quantity` | `fact_orders.quantity` | – |
| orders.unit_price | `NUMERIC(10,2)` | `string` | `unit_price` | `unit_price` | `fact_orders.unit_price` | – |
| orders.total_amount | `NUMERIC(10,2)` | `string` | `total_amount` | `total_amount` | `fact_orders.total_amount`, `revenue_amount`; `agg_daily_sales.revenue_amount` | revenue = 0 if `CANCELLED`; agg `sum` → decimal(20,2) |
| orders.status | `TEXT` | `string` | `status` | `status` | `fact_orders.status`, `is_cancelled`; `agg_daily_sales.cancelled_cnt`, `cancellation_rate` | – |
| orders.payment_method | `TEXT` | `string` | `payment_method` | `payment_method` | `fact_orders.payment_method` | – |
| orders.is_gift | `BOOLEAN` | `boolean` | `is_gift` | `is_gift` | `fact_orders.is_gift` | – |
| orders.order_ts | `TIMESTAMPTZ` | ZonedTimestamp | `order_ts` | `order_ts` | `fact_orders.order_ts` | – |
| – (Task 4 S8) | – | – | `order_date` | `order_date` | `fact_orders.order_date_key`, `agg_daily_sales.order_date_key`, `dim_date` range | `yyyyMMdd` int |
| orders.updated_ts | `TIMESTAMPTZ` | ZonedTimestamp | `updated_ts` | `updated_ts` | `fact_orders.status_ts` | rename |
| – (Task 4 S8) | – | – | `is_final_status` | `is_final_status` | – | – |
| – (Task 4 S8) | – | – | `prev_status`, `status_transition`, `status_dwell_sec`, `is_amount_ok` | – | `agg_order_flow_1m` (via S9) | change-only |
| (envelope) `op` | – | `op` | `cdc_op`, `cdc_is_delete` | `cdc_op` (r/c/u) | `d` → `fact_orders.is_purged`; S9 counters | `d` deletes in silver, kept in gold fact |
| (envelope) `source.snapshot` | – | `source.snapshot` | `cdc_is_snapshot` | `cdc_is_snapshot` | – | guard G2 |
| (envelope) `source.lsn` | WAL LSN | `source.lsn` | `cdc_lsn` | `cdc_lsn` | `fact_orders.cdc_lsn` | guard G1 |
| (envelope) `source.ts_ms` | commit time | `source.ts_ms` | `cdc_source_ts` | `cdc_source_ts` | `agg_order_flow_1m.window_*` | – |
| Kafka offset | – | – | `kafka_offset` | `kafka_offset` | – | reduction + G2 |
| Kafka topic/partition/ts, schema ids, raw structs, `cdc_ts*`, `cdc_tx_id`, `cdc_table`, `cdc_transaction` | – | – | kept (Task 4 S3) | – | – | bronze only (audit) |
| micro-batch | – | – | `ingest_ts`, `ingest_batch_id`, `ingest_date` | `ingest_ts`, `ingest_batch_id` | `agg_order_flow_1m.ingest_ts/_batch_id` | – |

### L13. Schema evolution on Delta (AVRO `BACKWARD`, Task 2 E8, Task 4 S12)

| Upstream change | bronze | silver | gold | Action |
|---|---|---|---|---|
| add a **nullable** column (the only safe in-place change) | new column via `mergeSchema=true` on append; Delta appends it at the **end** of the table schema (after `ingest_date`, unlike Task 4's Parquet position after the last business column – readers select by name); older rows read it as null; raw type until S5 gets an entry (Task 4 S5 WARNING) | the MERGE (`UPDATE SET` / `INSERT` of all silver columns) adds it only if schema auto-merge is enabled for MERGE (→ ADR: `spark.databricks.delta.schema.autoMerge.enabled=true` or an explicit `ALTER TABLE … ADD COLUMNS` before the MERGE); appended at the end, after the lineage block | unaffected (explicit column lists, L9 4) | none; typing it later (S5 entry) = reset (below). AC24 proves the bronze part |
| new NOT NULL column, drop/rename column, decimal precision/scale change, converter/mode change, `topic.prefix` change | breaking (E8) | | | full reset: upstream reset, then `make spark-reset` (all bronze/silver/gold tables + all checkpoints together); gold is rebuilt by the next run |
| `int → long` | AVRO-safe, but the Delta column type would change → Delta rejects the write without type widening | | | treat as breaking → reset |
| Task 5 output contract change (column, type, partitioning, MERGE rule) | – | – | – | bronze/silver: reset the affected streaming outputs **and** their checkpoints (unit of reset = all, F9/F11); gold only: nothing to reset – the next run overwrites (a schema change needs `overwriteSchema` once) |

Safe for downstream readers: adding a nullable column at the end of a table, adding a new table. Everything else in
L3–L9 is a contract change (spec update + reset).

### L14. Model risks

| # | Risk | Mitigation |
|---|---|---|
| LR1 | Snapshot-LSN race leaves silver stale (R4) | guard G2 + AC23 cases; AC9 on every release |
| LR2 | Constant txn app id + checkpoint deleted alone → every bronze/silver write silently skipped | stable query id that changes with the checkpoint (L10) or enforced joint reset (A1) |
| LR3 | Gold reads bronze before silver → a purge missing from both `S` and `P` (fact undercounts) | fixed read order (L9 1) |
| LR4 | Fact row references a dim member that is not there yet | unknown member `-1`, healed by the next run (L8) |
| LR5 | Masked initials mistaken for identity (non-unique) | documented in the README table catalogue; analysts join on `customer_key` |
| LR6 | Purged orders of an old key generation stay in `fact_orders` after `RESET_DATA` | Q10 (a) – README "Known limitations" |
| LR7 | Transient resurrection of a purged order during a Connect re-send (L5) | accepted (≤ one trigger), documented |

### Issues for the analyst (approved blocks not changed)

| # | Severity | Where | Issue | Proposal | Owner |
|---|---|---|---|---|---|
| I1 | low | F5, R4 | F5 gives only `s.cdc_lsn > t.cdc_lsn`. That alone leaves silver stale when a transaction straddles the snapshot point (L5 G2), and needs `cdc_is_snapshot` in silver | Point F5 to L5 (guard G1 ∨ G2, silver lineage block incl. `cdc_is_snapshot`); AC23 list gains the G2 cases | analyst |
| I2 | low | AC11 | With the unknown member the dim counts are silver + 1 (spec allows it); the check that no fact row uses `-1` on a quiet stack is missing | AC11 expected: `dim_customer` = silver customers + 1, `dim_product` = silver products + 1; add `SQL "SELECT count(*) FROM $(D gold/fact_orders) WHERE customer_key = -1 OR product_key = -1"` → `0` | analyst |
| I3 | low | AC12 | "rounding per model" | `cancellation_rate` = `decimal(5,4)`, HALF_UP 4 dp; the single-day comparison uses `round(cast(cancelled_cnt AS decimal(20,0)) / orders_cnt, 4)` | analyst |
| I4 | info | M8, AC11 | `dim_date.date` renamed to `calendar_date` (L2) | none for ACs (they use `date_key`) | – |
| I5 | info | F6, AC12 | `fact_orders` gains `is_purged` and `cdc_lsn`; AC12's purged count can use `count_if(is_purged)` instead of scanning bronze | optional | analyst |

### Decisions for the data-architect (→ ADR 0005)

| # | Topic | Modeler requirement |
|---|---|---|
| A1 | `txnAppId` | stable across restarts from one checkpoint, new after a checkpoint delete (recommended `StreamingQuery.id` + output name, L10); if a constant is chosen, `make spark-reset` must delete tables and checkpoints together and the runbook must forbid deleting one without the other |
| A2 | Idempotent MERGE | *(verify)* whether Delta 3.2.x applies `txnAppId`/`txnVersion` (SQL confs `spark.databricks.delta.write.txnAppId/txnVersion`) to MERGE; if not, rely on the L5 guard and accept an empty MERGE commit on a re-run |
| A3 | Table creation | bronze/orders must exist before the Delta streaming source starts; silver tables must exist before the first MERGE (L3, L4) – mechanism and where the schema comes from |
| A4 | Schema auto-merge for MERGE | session-wide `autoMerge` vs. explicit `ADD COLUMNS` (L13); bronze `mergeSchema=true` on append; gold never auto-merges |
| A5 | `delta.appendOnly=true` on bronze/quarantine | *(verify)* compatibility with `OPTIMIZE`/`VACUUM` (`make lake-optimize`) and with `mergeSchema` appends |
| A6 | Gold write mode | full overwrite per table per run, write order of L9 4, pinned read order of L9 1; whether a run skips writing a table whose content did not change (fewer versions) is optional |
| A7 | Gold healthcheck / scheduling | based on the L11 lines (`status=ok` within 2 intervals); non-overlap (F6a 2) |
| A8 | Order-flow source | Delta streaming source on `bronze/orders` (no explicit schema, no `skipChangeCommits` needed – the table is append-only); the S9 plan and its `(cdc_table, order_id, cdc_lsn)` dedup stay, because Debezium re-sends still create logical duplicates with new offsets |

---

## 5. Acceptance and operations

### Assumptions for the commands
- Services `minio`, a one-shot init service (called **`minio-init`** below), `spark` (streaming job), the gold batch
  service (called **`gold`** below) and the Makefile target `make gold` (ADR 0005 §6: stops the `gold` service, runs
  one gold run as a one-shot, **always** starts the service again, exits with the run's code; a `skipped` run – missing
  source – exits 0 and is told apart by its WARNING line); bucket `lake`; `LAKE_ROOT=s3a://lake`;
  table paths as in "Expected layout"; checkpoint prefix `$CKPT` = `lake/_checkpoints` (ADR 0005 §4). If the ADR or
  the model renames anything, the commands follow (same rule as Tasks 3–4).
- MinIO server and client are **built from source** in `infra/minio/` (ADR 0005 §1, Q8 = c): local image
  `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` for `minio` and `minio-init`; there is no registry
  image `minio/minio` / `minio/mc`. Console login = `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env` (no fixed
  `admin` user); Spark and gold use the scoped key `SPARK_S3_ACCESS_KEY` / `SPARK_S3_SECRET_KEY` (as `AWS_*` env).
- All commands from the repo root in `bash`; `curl` and `python3` on the host, no `jq`, no host `mc`. Default host ports.
- Delta SQL extensions and s3a settings are active in every container started from the `spark` image (ADR 0005), so
  the Task 4 `SQL` helper is reused **unchanged** (one-shot `compose run`, never `exec`). Helpers from earlier specs
  reused verbatim: `PSQL` (Task 2), `KCLI`, `CONSUME`, `JSTAT`, `JGEN_START` (Task 3), `SQL`, `JFLOW` (Task 4). New:

```bash
# Delta table path for SQL: D silver/orders -> delta.`s3a://lake/silver/orders`
D() { echo "delta.\`s3a://lake/$1\`"; }

# MinIO client in a one-shot container of the init image. `mc-local` (baked in, ADR 0005 §2) sets the alias `local`
# from the container's root credentials, then execs mc with the arguments. No mc on the host.
MC() { docker compose run --rm --no-deps -T --entrypoint mc-local minio-init "$@"; }
```

### Acceptance criteria

| # | Criterion | Command | Expected output |
|---|---|---|---|
| AC1 | **MinIO up, pinned (built from source), bucket created automatically** | `docker compose ps -a`; `docker compose config --images \| grep -ciE ':latest\|bitnami'`; `docker compose config --images \| grep -i minio`; `docker compose run --rm --no-deps -T --entrypoint minio minio --version`; `docker compose run --rm --no-deps -T --entrypoint mc minio --version`; `grep -E '^FROM\|--branch\|rev-parse' infra/minio/Dockerfile`; `docker compose logs --no-log-prefix minio-init`; `MC ls local/` | `minio` `(healthy)`, `minio-init` `Exited (0)`; `0`; `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` (local build tag, used by `minio` and `minio-init`; no `minio/minio` registry image); server `RELEASE.2025-10-15T17-29-55Z (commit-id=9e49d5e7…)`; client `RELEASE.2025-08-13T08-35-41Z (commit-id=7394ce0d…)`; Dockerfile shows the pinned base images (with digests), the release branches and the commit asserts of ADR 0005 §1; init log shows the bucket created (or already existing), the `lake-rw` policy and the Spark user, and no error; `lake/` listed |
| AC2 | **Delta + s3a jars baked, versions match** | `docker compose run --rm --no-deps -T --entrypoint ls spark /opt/spark/jars \| grep -E 'delta-\|hadoop-aws\|aws-java-sdk-bundle\|hadoop-client'`; `grep -cvE '^\s*(#\|$)' spark/jars.lock` | `delta-spark_2.12-3.2.<n>.jar`, `delta-storage-3.2.<n>.jar` (same `<n>`), `hadoop-aws-3.3.4.jar` = `hadoop-client-api-3.3.4.jar` of the image, `aws-java-sdk-bundle-1.12.262.jar`; the Task 4 jars unchanged; lock line count = Task 4's 5 + the new jars, all checksummed (a tampered hash fails the build, as in Task 4) |
| AC3 | **Ports and console** | `docker compose port minio 9000`; `docker compose port minio 9001`; `curl -s -o /dev/null -w '%{http_code}\n' localhost:9000/minio/health/live`; `curl -s -o /dev/null -w '%{http_code}\n' localhost:9001/`; `curl -s -o /dev/null -w '%{http_code}\n' localhost:8081/subjects` | `127.0.0.1:9000`; `127.0.0.1:9001`; `200`; `200` (console page); `200` (no port clash) |
| AC4 | **Lake layout** (after ≥ 2 min of traffic) | `MC ls local/lake/`; `MC ls local/lake/bronze/`; `MC ls local/lake/silver/`; `MC ls local/lake/gold/`; per table `MC ls local/lake/<layer>/<table>/_delta_log/ \| head -3`; `MC ls "local/$CKPT/"` | `bronze/ silver/ gold/` (+ checkpoint prefix if inside `lake`); bronze `customers/ orders/ products/` (`quarantine/` only if something was quarantined); silver the same 3 tables; gold the tables of Q1; every table has `_delta_log/` with `00000000000000000000.json`; one checkpoint dir per query name (`changes_customers`, `changes_products`, `changes_orders`, `order_flow_1m`, `order_flow_1m_console` + any new query of ADR 0005) |
| AC5 | **It is Delta, on MinIO, nothing left locally** | `SQL "DESCRIBE DETAIL $(D bronze/orders)"`; same for `silver/orders`, `gold/fact_orders`; `docker compose logs --no-log-prefix spark \| grep -m1 ' start '`; `docker volume ls --format '{{.Name}}' \| grep -c spark_data`; `docker compose config --volumes` | `format` = `delta`, `location` = `s3a://lake/bronze/orders` …, bronze `partitionColumns` = `[ingest_date]`; start line shows `lake_root=s3a://lake checkpoint_root=s3a://lake/_checkpoints format=delta`, **no credential**; `0` after a `down -v` clean start (ADR 0005 removes `spark_data`); volumes list has `minio_data` and no `spark_data` |
| AC6 | **Bronze schema = Task 4 contract** | `SQL "DESCRIBE $(D bronze/orders)"` vs. the Task 4 S3/S4 column list; `SQL "SELECT cdc_op, count(*) FROM $(D bronze/orders) GROUP BY 1 ORDER BY 1"` | same column names, order and types as `changes/orders` in Task 4 (incl. `before`, `after`, `cdc_source`, `cdc_op`, `kafka_*`, `ingest_*`); ops `c`, `d`, `r`, `u` present |
| AC7 | **Bronze completeness** (Task 4 AC4 on bronze) | `docker compose stop simulator`; wait 60 s; `KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -1`; per table `t`: `SQL "SELECT count(*), count(DISTINCT kafka_offset), min(kafka_offset), max(kafka_offset) FROM $(D bronze/$t)"`; `SQL "SELECT count(*) FROM $(D bronze/quarantine/$t)"` (missing path = 0) | per table `count = count(DISTINCT) = max − min + 1`, `min = 0` after a clean start, `max + 1 = E`; quarantine `0` |
| AC8 | **Bronze is append-only and keeps `op`; op mix = reference** | same window: `SQL "SELECT operation, count(*) FROM (DESCRIBE HISTORY $(D bronze/orders)) GROUP BY 1"` (or `DESCRIBE HISTORY …` and count by eye); `CONSUME > /tmp/t5.jsonl`; `JSTAT < /tmp/t5.jsonl`; per table `SQL "SELECT cdc_op, count(*) FROM $(D bronze/$t) GROUP BY 1 ORDER BY 1"` | only append-type operations (`WRITE` / `STREAMING UPDATE` with mode Append; plus `CREATE TABLE` / schema-evolution metadata if any) – **no** `MERGE`, `DELETE`, `UPDATE`, `OPTIMIZE` unless run by hand; per table the `r/c/u/d` counts = JSTAT |
| AC9 | **Silver = PostgreSQL exactly** (one key generation, Q10) | `docker compose stop simulator`; wait 60 s; orders: `SQL "SELECT count(*), count(DISTINCT order_id), sum(order_id), sum(total_amount), sum(unix_micros(updated_ts)) FROM $(D silver/orders)"` vs. `echo "SELECT count(*), count(DISTINCT order_id), sum(order_id), sum(total_amount), sum((extract(epoch FROM updated_ts)*1000000)::bigint) FROM orders" \| PSQL`; status mix `SQL "SELECT status, count(*) FROM $(D silver/orders) GROUP BY 1 ORDER BY 1"` vs. PG; customers/products: `count(*)`, `count(DISTINCT <pk>)`, `sum(<pk>)` vs. PG, plus `SQL "SELECT count(*) FROM $(D silver/customers) WHERE city IS NULL"` vs. PG; `docker compose start simulator` | every number **identical** (exact decimal sum, µs checksum), `count = count(DISTINCT pk)` (0 duplicate PKs), status mix identical, null-city count identical (nulls preserved) |
| AC10 | **Silver deletes** | same window: `SQL "SELECT count(*) FROM $(D silver/orders) s JOIN (SELECT order_id FROM (SELECT order_id, cdc_op, row_number() OVER (PARTITION BY order_id ORDER BY kafka_offset DESC) rn FROM $(D bronze/orders)) WHERE rn = 1 AND cdc_op = 'd') d USING (order_id)"`; after `make test` (Task 2 AC9 fixture creates and deletes a customer and a product): `SQL "SELECT count(*) FROM $(D silver/customers)"`, same for products, vs. PG | `0` (every key whose last event is a purge is absent from silver); customers and products counts = PG (60 / 40 on the seed data) – the fixture rows were inserted and deleted again |
| AC11 | **Gold star schema integrity** (gold built from a quiet silver) | simulator stopped ≥ 60 s (AC9 window), then `make gold` (or wait for a gold run that **started** after the stop: `docker compose logs --no-log-prefix --since <stop time> gold \| grep 'gold run'`); `SQL "SELECT count(*) FROM $(D gold/dim_customer)"` vs. silver customers; same for `dim_product`; `SQL "SELECT count(*), min(date_key), max(date_key) FROM $(D gold/dim_date)"`; orphan check `SQL "SELECT count(*) FROM $(D gold/fact_orders) f LEFT JOIN $(D gold/dim_customer) c ON f.customer_key = c.customer_key LEFT JOIN $(D gold/dim_product) p ON f.product_key = p.product_key LEFT JOIN $(D gold/dim_date) d ON f.order_date_key = d.date_key WHERE c.customer_key IS NULL OR p.product_key IS NULL OR d.date_key IS NULL"` (simulator stopped ≥ 60 s); unknown-member use `SQL "SELECT count(*) FROM $(D gold/fact_orders) WHERE customer_key = -1 OR product_key = -1"`; `SQL "SELECT count(*) FROM $(D gold/dim_customer) WHERE customer_key = -1"` (same for `dim_product`); `SQL "SELECT count(*), count(DISTINCT order_id) FROM $(D gold/fact_orders)"` vs. `SQL "SELECT count(DISTINCT order_id) FROM $(D bronze/orders) WHERE cdc_op IN ('r','c')"` | `dim_customer` = silver customers **+ 1**, `dim_product` = silver products **+ 1** (unknown member `-1`, L8); exactly `1` unknown-member row per dim; `1461 20240101 20271231` (`dim_date`, no unknown member; column `calendar_date`, L2); `0` orphans; **`0` fact rows with key `-1`** on the quiet stack (all dims caught up); fact `count = count(DISTINCT)` = number of orders ever created in this key generation (purged orders **included**, A7) |
| AC12 | **Gold KPIs reconcile** | same quiet window, after the gold run of AC11: `SQL "SELECT sum(orders_cnt), sum(cancelled_cnt), sum(revenue_amount) FROM $(D gold/agg_daily_sales)"`; `SQL "SELECT count(*), sum(CASE WHEN status='CANCELLED' THEN 1 ELSE 0 END), sum(revenue_amount), count_if(is_purged), count_if(NOT is_purged) FROM $(D gold/fact_orders)"`; PG: `echo "SELECT count(*), sum(total_amount) FILTER (WHERE status <> 'CANCELLED') FROM orders" \| PSQL`; one day: `SQL "SELECT order_date_key, orders_cnt, cancelled_cnt, cancellation_rate, revenue_amount FROM $(D gold/agg_daily_sales) ORDER BY 1 DESC LIMIT 1"` vs. `SQL "SELECT order_date_key, count(*), count_if(status='CANCELLED'), cast(round(cast(count_if(status='CANCELLED') AS decimal(20,0)) / count(*), 4) AS decimal(5,4)), sum(revenue_amount) FROM $(D gold/fact_orders) GROUP BY 1 ORDER BY 1 DESC LIMIT 1"` | agg totals = fact totals; `sum(revenue_amount)` = PG non-cancelled `sum(total_amount)` **exactly** (purged orders are always CANCELLED, so they add 0); `count_if(NOT is_purged)` = PG `count(*)` and `orders_cnt` total = PG `count(*)` + `count_if(is_purged)` (`fact_orders.is_purged`, `## Data model`); `cancellation_rate` is `decimal(5,4)`, HALF_UP to 4 dp (e.g. `0.1250`); the single-day row identical |
| AC13 | **Gold order flow = reference** (Task 4 AC9 on the new path; written by the streaming job, F8) | with the simulator running: `T0=$(date -u +%s%3N)`; wait ≥ 8 min; `T1=$(( $(date -u +%s%3N) - 240000 ))`; `SQL "SELECT unix_millis(window_start), new_orders_cnt, new_orders_amount, to_paid_cnt, to_shipped_cnt, to_delivered_cnt, to_cancelled_cnt, purged_cnt, events_cnt FROM $(D gold/agg_order_flow_1m) WHERE window_start >= timestamp_millis($(( (T0/60000+1)*60000 ))) AND window_end <= timestamp_millis($T1) ORDER BY 1"`; `CONSUME \| JFLOW $(( (T0/60000+1)*60000 )) $T1` | ≥ 2 windows; identical line by line (decimals compared as numbers); each window once **without** `DISTINCT` |
| AC14 | **Freshness** | `T0=$(date -u +%s%3N)`; wait 3 min; `SQL "SELECT percentile_approx(unix_millis(ingest_ts) - unix_millis(cdc_source_ts), 0.95), count(*) FROM $(D bronze/orders) WHERE cdc_source_ts >= timestamp_millis($T0) AND cdc_op <> 'r'"`; silver: the same on `silver/orders` (rows whose last change is after T0); gold schedule: `docker compose logs --no-log-prefix --since 20m gold \| grep -E 'gold run'` (start times and status of the runs); gold age: `SQL "SELECT (unix_millis(current_timestamp()) - unix_millis(max(timestamp)))/1000 FROM (DESCRIBE HISTORY $(D gold/fact_orders))"`; gold content lag: after the next gold run, every order of silver whose `ingest_ts` is before that run's start is in `gold/fact_orders` with the same `status` (`SQL` anti-join silver ⋈ fact on `order_id` with `s.status <> f.status OR f.order_id IS NULL` and `s.ingest_ts < <run start>` → `0`) | bronze p95 ≤ 30 000 ms, `count` ≥ 20; silver p95 ≤ 30 000 ms; gold: runs start every `GOLD_INTERVAL_SEC` (default 300 s, ± 60 s), never overlapping, all successful; gold age ≤ 600 s; anti-join `0` (gold reflects silver as of the run start) |
| AC15 | **Exactly-once after a hard kill** | make a batch be in flight: `docker compose stop spark`; wait 120 s (backlog); `docker compose start spark`; as soon as the log shows `queries started`, `docker compose kill -s KILL spark`; `docker compose start spark`; wait healthy + 60 s; stop simulator, wait 60 s; AC7 + AC9 + AC13 (no `DISTINCT`); `SQL "SELECT version, operation, operationParameters FROM (DESCRIBE HISTORY $(D bronze/orders)) ORDER BY version DESC LIMIT 10"` | 0 gaps **and 0 duplicate** `kafka_offset` in every bronze table; silver = PG; no window twice; history shows no second commit for the same batch (txn app id/version per ADR 0005). Release report states whether the kill hit a batch in flight; if it did not, the unit/integration test of AC23 (same batch written twice → one commit) is the proof |
| AC15b | **Gold batch run killed midway** | start a run (`make gold &` – it stops the service first – or wait for the log line of a service run start), kill it within its runtime (`docker compose kill -s KILL gold` for the service form, or `docker kill` the one-shot container of `make gold`, which then restarts the service); `SQL "SELECT count(*) FROM $(D gold/fact_orders)"` and `DESCRIBE HISTORY` of each gold table; `docker compose start gold` (if needed); `make gold`; AC11 + AC12 | after the kill every gold table is readable at its last committed version (no partial table, no read error); after the next run AC11 and AC12 pass; two consecutive runs on unchanged silver give identical gold (counts and sums equal) – idempotent (F6a) |
| AC16 | **Restarts: graceful stop, Kafka/SR, MinIO** | (a) `docker compose stop spark` (exit code via `docker inspect`), wait 60 s, `docker compose start spark`; (b) `docker compose restart minio`, wait healthy + 90 s; (c) `docker compose restart kafka schema-registry`, wait + 90 s; after each: `docker compose ps spark gold`, `docker inspect -f '{{.RestartCount}}' $(docker compose ps -q spark)` (same for `gold`), AC7; after (b) also the next gold run's log line | (a) exit 0, batch ids continue, 0 duplicates; (b) and (c) `spark` `(healthy)` again, `RestartCount` ≤ 1 (job retry or one restart – documented which), 0 gaps, 0 duplicates, 0 quarantine; MinIO data survives its restart (named volume); after (b) `gold` is `(healthy)`, a run that overlapped the MinIO outage may fail with one ERROR/WARNING line, the next run succeeds without manual action |
| AC17 | **Clean start without manual steps** | `docker compose down -v && docker compose up -d --build`; poll `docker compose ps -a` for ≤ 12 min; AC1, AC4; `SQL "SELECT count(*) FROM $(D bronze/orders)"`; `SQL "SELECT count(*) FROM $(D silver/orders)"`; `docker compose logs --no-log-prefix gold \| grep 'gold run'`; `SQL "SELECT count(*) FROM $(D gold/fact_orders)"`; then `docker compose up -d` again (second run on existing volumes) and `docker compose ps -a minio-init` | all services healthy (incl. `gold`), `minio-init` `Exited (0)` (both runs), bucket created by the init job, Spark waited for MinIO/bucket and the SR subjects without a restart; bronze orders ≥ snapshot count (121 seed-based on a clean start) within 5 min; silver orders = PG count within 7 min; a gold run that started before silver existed logged a WARNING (`skipped`), did not fail the service, and the next run followed within ≤ 60 s (ADR 0005 §6); the first successful gold run with fact > 0 within 12 min; nothing typed by hand; no internet needed at container start |
| AC18 | **Reset procedure** | `make spark-reset`; wait healthy + 2 min; `MC ls "local/$CKPT/"`; AC7, AC9 | bronze, silver, gold tables and the checkpoints were deleted together while `spark` and `gold` were stopped (log: queries start without checkpoint, from `earliest`), bucket and any other prefixes untouched; AC7 and AC9 pass on the rebuilt lake; after the next gold run (or `make gold`) AC11 passes. Runbook / "Known limitations" warn that bronze history older than Kafka retention (7 d) is lost by a reset |
| AC19 | **Compose conventions, no new exposure** | `docker compose config` (minio, minio-init, gold sections); `docker compose ps --format '{{.Name}} {{.Ports}}'`; `docker inspect -f '{{json .HostConfig.LogConfig}}' $(docker compose ps -q minio)` (same for `gold`) | minio: pinned image, `restart: unless-stopped`, network `platform`, healthcheck, named volume `minio_data`, explicit `mem_limit`, no `container_name`, ports only `127.0.0.1:9000` / `127.0.0.1:9001`, json-file `10m × 3`; init: one-shot, `restart: on-failure:<n>`, `depends_on` minio healthy; spark `depends_on` gains minio/init; gold: same `spark` image (no second Spark build), `restart: unless-stopped`, healthcheck per F6a (3), explicit `mem_limit`, `depends_on` minio/init, no published port (or loopback only if a UI port is kept, never 4040/8081), log rotation; any bind mount `:z` |
| AC20 | **README "Reading data from MinIO" works verbatim** | the release engineer copies every command block of the section and runs it on the release stack | each command runs without edits (besides documented placeholders such as the password from `.env`) and prints output that matches the documented example in shape (MinIO console login page reachable and login works; `mc ls` tree; `spark-sql` result rows; `DESCRIBE HISTORY`; a `VERSION AS OF` query; PySpark shell snippet; the optional host `deltalake` snippet with its pinned version – run once at release, Q6 a). The section contains the table catalogue (every table, layer, grain, key, and which job writes it: streaming or gold batch) |
| AC21 | **Resources** (sampler covers ≥ 3 gold runs, so streaming + gold run overlap is measured) | during `make test`: `docker stats` sampler (5 s); afterwards `docker inspect -f '{{.Name}} {{.State.OOMKilled}}' $(docker compose ps -aq)` | `spark` peak < 90 % of its `mem_limit` (ADR 0005 may raise the limit, with a measured reason); `gold` peak < 90 % of its limit (measured during a run); `minio` peak < 90 % of its limit; no `OOMKilled=true`; whole stack max simultaneous (while a gold run is active) ≤ 6 GB (8 GB laptop with headroom) |
| AC22 | **No secrets, no PII in logs** | `S=$(docker compose exec -T minio printenv MINIO_ROOT_PASSWORD)`; `docker compose logs spark gold minio minio-init \| grep -cF -- "$S"`; the same for the Spark key secret (`S2=$(docker compose exec -T spark printenv AWS_SECRET_ACCESS_KEY)`, Q7 a); `git grep -nF -- "$S"` ; Task 4 AC22 (`@example.com` + 5 surnames) on `docker compose logs spark gold minio` | `0`; nothing (password never in git); `0` and five lines `<last_name> 0` (the password is read into a shell variable and never printed) |
| AC23 | **Unit tests** | `make spark-test` | all pass (the 29 Task 4 tests + new ones); new tests cover at least: in-batch reduction to one row per PK; MERGE outcomes (insert, update, delete, delete of an unknown key, older LSN ignored, `r` after newer `u`, L5 guard G2: streamed change with a lower LSN after a snapshot row replaces it, `cdc_is_snapshot` written to silver); idempotent write (same batch id written twice → one Delta commit, unchanged row count); gold batch builders on small fixture DataFrames: fact keeps purged orders (from bronze) and ignores `d`, `revenue_amount` for CANCELLED = 0, `agg_daily_sales` formulas, `dim_date` range, two runs on the same input = identical output; masking function (Q4 a: initials, no `email`) |
| AC24 | **Schema evolution on Delta** (Task 4 AC13 adapted) | `make test-ac13` with the scratch root on s3a (e.g. `LAKE_ROOT=s3a://lake/t5test/lake`, `CHECKPOINT_ROOT=s3a://lake/t5test/cp`) | Task 4 AC13 expectations unchanged (3 bronze rows, `note` NULL/NULL/`x`, ids A ≠ B, 1 `magic_byte` quarantine row, `tombstones=1`); the bronze Delta table has `note` (schema evolution on append works); cleanup removes the scratch prefix (`MC ls local/lake/t5test` → nothing) |
| AC25 | **`make test` covers Task 5; earlier tasks unaffected** | `make test`; `git diff main -- simulator/ connect/ consumer/` | Task 2, 3 lines unchanged and PASS; `T4-` lines PASS on the Delta paths; new `T5-` lines (at least AC1, AC4, AC7, AC9, AC11, AC12, AC21, AC22) PASS – the smoke test triggers `make gold` (or waits for a run) after its quiet window instead of assuming gold is current; `SMOKE TEST: ALL PASS`, exit 0; empty diff |
| AC26 | **README "Known limitations" (Q10 decision, F14)** | `grep -n '^## Known limitations' README.md`; read the section; run the clean-start procedure it documents verbatim (it is the AC17 command) | the section exists and states: `RESET_DATA` drops/re-seeds without CDC deletes → silver/gold keep stale rows of the old key generation and differ from PostgreSQL; `make spark-reset` does not fix it while Kafka still holds the old generation (7 days); the fix is the clean-start procedure `docker compose down -v && docker compose up -d --build` (with what it wipes and the measured time to healthy); gold lags silver by up to one batch interval (~5 min); a reset loses bronze history older than 7 days. The documented procedure passes AC17 |

### Non-functional requirements

| # | Requirement |
|---|---|
| N1 | **Pinned versions** (CLAUDE.md): MinIO server and client built from pinned source (release branch + asserted commit, base images by digest; ADR 0005 §1), Delta/hadoop-aws/aws-sdk jars with checksums; compatibility (Delta 3.2.x ↔ Spark 3.5.x, hadoop-aws = Spark's Hadoop 3.3.4, SDK bundle from `hadoop-project-3.3.4.pom`) re-verified in official docs and recorded in ADR 0005. |
| N2 | **Compose conventions**: `x-service-defaults`, healthcheck, `restart: unless-stopped` (one-shots `on-failure:N`), single network, no `container_name`, no `version:`, explicit `mem_limit`, named volumes, log rotation, loopback-only ports, `:z` on bind mounts. |
| N3 | **Latency**: bronze/silver p95 ≤ 30 s; gold batch tables refreshed every ~5 min (`GOLD_INTERVAL_SEC=300`), gold age ≤ 10 min (Q2 = b); order-flow windows final ≤ window end + watermark + one trigger (as Task 4, streaming). First data ≤ 5 min (bronze), ≤ 7 min (silver), ≤ 12 min (gold) after `up` on a clean machine. |
| N4 | **Resources**: whole stack ≤ 6 GB peak **including an active gold run**; explicit limits per ADR 0005 §7 (`minio` 768m, `spark` 2g, `gold` 1536m, pre-approved escalations there) from **measured** peaks (ADR 0004 A3 lesson). Q2 = b was chosen for lower memory risk: the gold job must not add a second always-hungry JVM without a measured reason. |
| N5 | **Delivery**: no message lost; **exactly-once** into bronze, silver and `agg_order_flow_1m` after graceful stops and hard kills (F7); gold batch tables idempotent and atomic per run (F6a); the aggregation never double counts. |
| N6 | **Observability**: Task 4 progress lines continue; new per-batch lines for silver/gold writes (rows inserted/updated/deleted, Delta version) – wording by the modeler; WARN on MinIO unavailability; Spark UI unchanged; MinIO console for browsing. No alerting. |
| N7 | **Security**: credentials only in `.env`/container env, redacted in logs; Spark uses a bucket-scoped key if Q7 = a; ports on loopback. |
| N8 | **Testability**: `availableNow` one-shot runs with overridden `LAKE_ROOT`/`CHECKPOINT_ROOT` on a scratch prefix still work (AC24). |

### Operations / refresh
- **Refresh:** continuous micro-batches every 10 s (bronze + silver in the same batch); gold batch run every ~5 min
  (`GOLD_INTERVAL_SEC`, on demand `make gold`); order flow streaming as Task 4.
- **Availability:** `restart: unless-stopped` for minio, spark and gold; a failed gold run is retried by the next cycle; state = MinIO volume `minio_data` (tables +
  checkpoints) + Kafka. Spark outage ≤ 7 days is recovered from Kafka; MinIO outage → the job retries or restarts
  and resumes from the checkpoints (AC16).
- **Runbook items** (devops-engineer → README + `docs/handovers/task-5-release.md`): console URL and login; `make
  lake-ls` / `MC` usage; `make spark-sql` on Delta; reset (`make spark-reset`: tables + checkpoints together; loses
  bronze history > 7 days); manual maintenance (`OPTIMIZE`, `VACUUM`) commands and when to run them (Q9);
  `RESET_DATA` consequences for silver/gold and the `down -v` clean start (README "Known limitations", Q10/F14);
  gold service: watch runs (`docker compose logs gold`), force a run (`make gold`), change the interval; what to do if
  the init job fails (bucket missing); credential rotation = recreate init + spark + gold.
- **Alerts:** none; the human checks `docker compose ps`, Spark UI, MinIO console and `make test`.

### Out of scope (Task 5)
- Full "Deploy from scratch" rewrite, Task 6 reliability hardening beyond what Task 5 needs (healthchecks, init, restart
  policies for the **new** services are in scope).
- Scheduled `OPTIMIZE`/`VACUUM`, Z-order, retention automation (Task 6 candidate; Q9).
- Rebuilding silver/gold from bronze without Kafka; backfill beyond Kafka retention.
- BI / semantic layer, dashboards, a SQL server (Thrift/Trino) – reading is via Spark one-shots, MinIO console, `mc`,
  optional `deltalake`.
- SCD2 dims (M8 chose SCD1), multi-currency, TLS on MinIO, multi-node MinIO / erasure coding, IAM beyond one bucket key.
- Any change to Tasks 1–3 (F13).

### Risks

| # | Risk | Impact | Mitigation / owner |
|---|---|---|---|
| R1 | Official MinIO community images discontinued (Oct 2025, source-only) – a pinned tag may disappear from Docker Hub | clean start fails on a new machine | **Materialised**: ADR 0005 builds from pinned source (Q8 = c). Remaining risk: upstream archived (no security fixes; accepted for a loopback-only demo) and the build needs GitHub + `proxy.golang.org` at build time |
| R2 | Delta / hadoop-aws / SDK version mismatch | `NoSuchMethodError`, `ClassNotFound` at start | N1, AC2; jars baked and checksummed |
| R3 | Delta MERGE fails with "multiple source rows matched" when a batch holds several events per PK | job crash loop | F5 in-batch reduction; AC23 |
| R4 | LSN guard wrong for snapshot `r` rows or re-snapshots | silver keeps stale state or drops a change | L5 guards G1 ∨ G2 (F5) + AC23 + AC9 |
| R5 | `RESET_DATA` leaves stale old-generation rows in silver/gold (no `d` events on DROP) | silver ≠ PG | Q10 (a) decided: README "Known limitations" + `down -v` procedure (F14, AC26); ACs on one generation |
| R14 | Gold batch run overlaps a silver MERGE commit or a previous gold run | inconsistent snapshot or Delta concurrent-write conflict | gold reads one snapshot version per silver table; runs never overlap (F6a 2); gold tables written only by the gold job (F8 exception: `agg_order_flow_1m`); ADR 0005 |
| R15 | Gold JVM running at the same time as the streaming JVM pushes the stack over budget | OOM / swapping | F6a (6), N4, AC21 measured during a gold run |
| R6 | Non-idempotent writes after a hard kill (txn id bound to the query run id instead of a stable id) | duplicates in bronze/gold | F7; AC15; AC23 |
| R7 | s3a/Delta raise Spark memory (threads, buffers, log replay) | OOM / AC21 fail | measure first (ADR 0004 A3), `fs.s3a` thread/connection limits, limit per ADR 0005 |
| R8 | Small files and long `_delta_log` from 10-s commits | slower reads and starts over days | Delta log checkpoints, documented manual `OPTIMIZE`/`VACUUM` (Q9) |
| R9 | Credentials leak via the start-up config line or `docker compose config` in a report | secret exposure | F12 redaction; AC22; reports never paste `compose config` env |
| R10 | Spark starts before MinIO/bucket is ready | query fails, restart loop on clean start | F2 dependency/wait; AC17 |
| R11 | Reading raw Parquet files of a Delta table (e.g. pandas on the downloaded files) shows deleted/old rows | wrong numbers by readers | README warns; documents Delta-aware readers only |
| R12 | Reset re-reads only 7 days of Kafka while bronze held more | silent history loss | runbook warning (AC18); rebuild-from-bronze is Task 6 |
| R13 | `exec` into the running job for SQL | OOM of the job (Task 3 F10 lesson) | one-shot `SQL` helper and `make spark-sql` only |

---

## Definition of ready (checklist)

- [x] Block 1 Business goal and KPIs – filled, measurable targets
- [x] Block 2 Data needed and availability – have / to build / does not exist, functional requirements F1–F14 (+ F6a)
- [x] Block 3 Quality and sensitivity – known issues, PII + masking options, secrets, retention, access
- [x] Block 4 Model suggestion – entities per layer, keys, grain, history, links to Task 1/4 models
- [x] Block 5 Acceptance and operations – 27 testable criteria (AC1–AC26 + AC15b) with commands, NFRs, runbook items, out of scope, risks
- [x] Upstream exists and is released (Task 4 release PASS, merged to `main`)
- [x] Nothing contradicts `docs/TASKS.md` or `CLAUDE.md` (MinIO in compose, Delta on `s3a://lake`, bronze/silver/gold
      layout, silver MERGE in `foreachBatch`, checkpoints in MinIO, README reading docs, pinned tags) – the MinIO image
      baseline is resolved by ADR 0005 (built from pinned source, Q8 = c, Head of Data approved)
- [x] Open questions Q1–Q10 answered by the Head of Data (2026-11-27)
- [x] `## Data model` section filled by data-modeler
- [x] ADR 0005 for Task 5 decisions by data-architect (`docs/adr/0005-task-5-minio-delta-lake.md`, APPROVED; Design approved by the Head of Data 2026-11-27)

## Head of Data decisions (2026-11-27)

| # | Decision | Effect in this spec |
|---|---|---|
| Q1 | **(a)** gold = `dim_customer`, `dim_product`, `dim_date`, `fact_orders`, `agg_daily_sales`, `agg_order_flow_1m`; no `fact_order_status_change` | F6, block 4, AC11, AC12 |
| Q2 | **(b)** gold is a **periodic batch job** (~every 5 min, a separate service / one-shot like `reference/spark-minio-starschema-lab.md`); silver stays streaming (MERGE in `foreachBatch`). Reason: less memory risk, simpler tests | F6a (new), F7, F8 (order flow stays streaming – the one gold table the stream writes), F9, F11, F12, KPIs, N3–N5, ops, R14/R15; AC11, AC12, AC14, AC15b (new), AC16, AC17, AC18, AC19, AC21, AC22, AC23, AC25 |
| Q3 | **(a)** replace local Parquet with Delta on MinIO, no dual write | F9, AC5 |
| Q4 | **(a)** bronze raw, silver raw but cleaned, gold `dim_customer` masked (initials, no `email`) | block 3, AC23 |
| Q5 | **(a)** silver hard-deletes; gold `fact_orders` keeps purged orders with their last status | F5, F6, AC10, AC11, AC12 |
| Q6 | **(a)** README: console + `mc` + Spark SQL/PySpark one-shots (tested), host `deltalake` optional snippet with pinned version (tested once at release) | F10, AC20 |
| Q7 | **(a)** dedicated Spark access key limited to bucket `lake`, created by the init job | F2, AC22 |
| Q8 | **(a)** last official MinIO server/client release tags pinned by tag and digest if still pullable; otherwise (c) build from source. **Outcome (ADR 0005, Design approved 2026-11-27): official images not pullable → (c) build from source** | F1, R1, AC1, helper `MC` |
| Q9 | **(a)** no automatic maintenance; manual `make lake-optimize` | F11, ops |
| Q10 | **(a) + README**: documented limitation; README must have a **"Known limitations"** section stating the `RESET_DATA` limitation together with the clean-start procedure (`docker compose down -v`) | F14 (new), block 3, R5, AC26 (new) |

## Open questions for the Head of Data (answered 2026-11-27, see above; kept for traceability)

| # | Question | Options | Analyst recommendation |
|---|---|---|---|
| Q1 | **What goes into gold?** | (a) Star schema `dim_customer`, `dim_product`, `dim_date`, `fact_orders` + KPI table `agg_daily_sales` + the Task 4 order flow as `gold/agg_order_flow_1m`. (b) (a) + `fact_order_status_change` (one row per status transition, funnel timing). (c) Aggregates only (`agg_daily_sales`, order flow, revenue per category/country), no star schema. | **(a).** Follows the course star-schema lab and Task 1 M8, covers every block-1 KPI (category/country via fact ⋈ dims). (b) is cheap but not needed for any agreed KPI. |
| Q2 | **How fresh must gold be, and how is it built?** | (a) Streaming: gold updated in the same job, at most ~2 min behind (per micro-batch or every few batches). (b) Periodic batch job like the lab (e.g. every 5–15 min, own one-shot/cron service). (c) On demand only (`make gold`). | **(a).** One job, one pattern, live demo effect; exact mechanism (same `foreachBatch`, a separate query on silver/bronze Delta, Change Data Feed) is the architect's choice. (b) if you prefer the lab's batch style and lower Spark memory. |
| Q3 | **What happens to Task 4's local Parquet outputs?** | (a) Replace: the job writes only Delta on MinIO; local `/data/lake` and `/data/checkpoints` are dropped (volume removed or kept only for scratch). (b) Keep writing both (dual write). | **(a).** One source of truth; CLAUDE.md wants checkpoints in MinIO; dual writes double cost and reconciliation work. |
| Q4 | **PII masking in silver/gold** | (a) Bronze raw (faithful), **silver raw but cleaned** (internal current state), **gold `dim_customer` masked**: `customer_name` = initials (e.g. `A. K.`), `email` dropped, `city`/`country` kept. (b) Mask already in silver (e.g. `email` → `sha2(lower(email),256)`, names → initials). (c) No masking (synthetic data). | **(a).** Matches D7 + ADR 0001 A7 direction and the medallion idea (business-facing gold is safe to share); silver stays reconcilable with PG. Choose (b) if silver is meant to be shared with analysts too. |
| Q5 | **Deletes** | (a) Silver hard-deletes the row (silver = PG current state); gold `fact_orders` keeps purged orders with their last status (A7). (b) Silver soft-deletes (`is_deleted`, row kept). | **(a).** Silver reconciles 1:1 with PG (AC9); the history and the purge itself stay in bronze; the gold rule protects the cancellation rate. |
| Q6 | **Which read paths must the README document (and the release test)?** | (a) MinIO console + `mc` (one-shot container) + Spark SQL / PySpark one-shot (all tested) + Python `deltalake` from the host as an optional, documented snippet with a pinned version (tested once at release, not in `make test`). (b) (a) but `deltalake` in a small pinned reader container, tested in `make test`. (c) Spark + console + `mc` only. | **(a).** Spark is the guaranteed Delta-aware reader already in the stack; `deltalake` shows "read from outside the platform" without a new service. |
| Q7 | **Which MinIO credentials does Spark use?** | (a) A dedicated access key for Spark, created by the init job, policy read/write on bucket `lake` only; root login only for init and the console. (b) Root credentials everywhere (lab style). | **(a).** Least privilege at the cost of two extra `.env` entries and a few `mc admin` lines in the init job. (b) if you want the simplest setup; Task 6 could tighten it. |
| Q8 | **MinIO image source** (CLAUDE.md baseline `minio/minio` + `minio/mc`; free official images reportedly stopped in Oct 2025) | (a) The last official release tags (server + client), pinned by tag **and digest**, if still pullable (Docker Hub or `quay.io/minio`). (b) A maintained third-party build (e.g. Chainguard). (c) Build MinIO from source in our repo at a pinned release (Dockerfile like `connect/`). | **(a)** if ADR 0005 confirms it pulls on a clean machine; otherwise **(c)**. Not an alternative S3 server – the course guide names MinIO. Record the choice and the "no further security updates" risk in ADR 0005. |
| Q9 | **Table maintenance** | (a) No automatic `OPTIMIZE`/`VACUUM` in Task 5; a documented manual `make lake-optimize` (OPTIMIZE + VACUUM with default retention). (b) Automatic compaction (e.g. Delta auto-compact table property or every N batches) in Task 5. | **(a).** Demo volumes are small; scheduling is a Task 6 reliability topic; fewer moving parts in the streaming job. |
| Q10 | **`RESET_DATA` and key generations** (drop + re-seed emits no deletes; Kafka keeps the old generation 7 days) | (a) Documented limitation: silver/gold reconcile only within one key generation; after `RESET_DATA` the supported way back to a clean lake is `docker compose down -v` (wipes Kafka too). (b) The job detects a new generation and rebuilds silver/gold. | **(a).** `RESET_DATA` is a developer tool (Task 1); (b) needs a generation signal that the CDC stream does not carry (no `d`/truncate events) – costly and fragile. |

Technical points left to design (not questions for the Head of Data): Delta 3.2.1 vs. 3.3.x, exact jar set and
checksums; checkpoint bucket/prefix; how Spark waits for the bucket; idempotency mechanism (`txnAppId`/`txnVersion`
stable ids); MERGE details (in-batch reduction, LSN guard incl. snapshot rows, schema auto-merge); gold batch service
form (loop in one JVM vs. fresh `spark-submit` per run), scheduling, non-overlap and write mode (overwrite vs. MERGE);
Spark, gold and MinIO memory limits;
s3a tuning (connection/thread pools, committer); env names; whether the `spark_data` volume stays → `data-modeler` /
`data-architect`. **All decided in `## Data model` and ADR 0005 (APPROVED 2026-11-27)**; where an earlier line of this
spec differs, ADR 0005 wins (e.g. `spark_data` removed, checkpoints at `s3a://lake/_checkpoints`, gold = full
overwrite per run in a fresh child process, MinIO built from source).
