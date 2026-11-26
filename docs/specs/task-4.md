# Task 4 – Spark Structured Streaming: read the CDC topics, decode AVRO, unwrap, transform

| | |
|---|---|
| Author | `analyst` (stages 1 Discover, 2 Specify), 2026-11-26 |
| Status | **READY** – Head of Data answered Q1–Q10 on 2026-11-26: option (a) for all (see "Head of Data decisions") |
| Branch | `task-4-spark-streaming` |
| Course guide | `docs/TASKS.md` Task 4: "Spark container added to docker-compose.yml", "Spark job that reads AVRO or JSON messages from Kafka", "Basic transformation performed on incoming data" |
| CLAUDE.md DoD | "Structured Streaming job reads the CDC topics, deserializes, unwraps the Debezium envelope, performs a transformation (types, enrichment, aggregation)" + pitfalls: Confluent wire format (strip 5 bytes, schema from Schema Registry), envelope unwrap in Spark (ADR 0002: no SMT), one checkpoint dir per query, Spark 3.5.x / Scala 2.12 package versions must match, Spark UI not on 8081 |
| Depends on | Task 1–3 merged to `main` (release PASS): `docs/specs/task-2.md` `## Data model` E1–E10 (binding event contract, E9 = bronze direction), `docs/specs/task-3.md` `## Data model` K10 (replay rule) / K11 (bronze mapping) / MR6 (multiple schema ids), ADR 0001 A7 (gold ignores purges), ADR 0002 §11 consequences (Spark reads `kafka:29092`, strips 5 bytes, UI not on 8081), Task 2 decisions D7 (PII masking in silver/gold) and D9 (Spark UI moves off 8081) |
| Next stage | `data-modeler` (fill in `## Data model`: output contracts, type map, enrichment and aggregation definitions), then `data-architect` (ADR 0004: image, packages, topology, decoding strategy, sink abstraction) |

## Discovery findings (what is in the "lake" today)

| Item | State | Consequence for Task 4 |
|---|---|---|
| CDC topics | **Have.** `shop.public.customers`, `shop.public.products`, `shop.public.orders`; 1 partition, RF 1, `delete`, 7 d; plus `__debezium-heartbeat.shop` (not business data). Broker `auto.create.topics.enable=false` | Spark subscribes to the 3 CDC topics only (same rule as the Task 3 pattern `^shop\.public\..+`); it never creates topics |
| Wire format | **Have.** Confluent AVRO for key **and** value: byte 0 = magic `0`, bytes 1–4 = schema id (big-endian), then AVRO binary; `TopicNameStrategy`; SR global `BACKWARD` | Spark must strip the 5-byte header, read the schema id, and decode with the **writer schema fetched by id** from `http://schema-registry:8081` (CLAUDE.md pitfall). Spark's `from_avro` does not understand the header |
| Event contract | **Have** (binding, Task 2 E4–E8): full Debezium envelope `before/after/source/op/ts_ms/ts_us/ts_ns/transaction`, **no unwrap SMT**, no tombstones, decimals as exact strings (`"19.90"`), `TIMESTAMPTZ` as ISO-8601 UTC strings with **variable** fraction length (`…:40Z`, `…:40.5Z`, `…:40.123456Z`), `customers.city` the only nullable row field, op invariants E6 | The unwrap happens **here, in Spark**. Casting decimals and timestamps is a Task 4 job (E5 "silver Spark" column) |
| Schema ids per topic | 1 value schema id per CDC topic today (`orders-value` versions `[1]`), but E8 allows "add a nullable column" → a second id in the same topic (Task 3 MR6) | Decoding must work per schema id; a single hard-coded or "latest only" schema is not enough (F4) |
| Event rate | ~60 events/min in `normal` mode (Task 3), all ops on `orders` (`c` ~20 %, status `u` ~65 %, purge `d` ~3 %), only `u` on customers/products from the simulator; `c`/`d` on master data only from the Task 2 AC9 fixture (`make test`) | Enough traffic for live checks and for a 1-minute aggregation window |
| Python decoder reference | **Have.** Task 3 consumer (`consumer/wire.py`, `registry.py`, `decode.py`) implements the exact header parse, SR cache by id, union unwrapping; JSON mode (`make consume-json`) is a proven per-message ground truth (AC7/AC9 of Task 3 PASS) | Task 4 acceptance uses the consumer's JSON output as the **reference** to reconcile Spark output against (helpers `CONSUME`, `JSTAT`, `JGEN_START` reused) |
| Spark, `spark/`, Spark image | **Does not exist.** No Spark service, no job, no image, no checkpoint storage | To build: Spark image, compose service(s), job, tests, Makefile targets, README section |
| MinIO / Delta / `lake` bucket | **Does not exist** – Task 5 | Task 4 must not depend on MinIO; the sink is designed so that Task 5 only changes configuration + adds the Delta MERGE (Q1) |
| Host ports in use | 5432, 9092, 8081 (Schema Registry), 8083 (Connect), all on `127.0.0.1` | Spark UI must **not** use 8081 (D9). Proposal: `127.0.0.1:4040` (Spark driver UI default) |
| Memory | Measured peaks (Task 3 release): kafka 469 MiB, connect 570, schema-registry 349, consumer 25, plus postgres + simulator ≈ 1.6–1.8 GB in total | Spark gets an explicit `mem_limit` and driver/executor memory; stack must stay within the 6–8 GB laptop budget **including** Task 5 MinIO later (N4) |
| `make test` | **Have.** Task 2 + Task 3 sections, ALL PASS | Extend with a Task 4 section (`T4-` prefix, same pattern as `T3-`) |
| Reference `reference/kafka-spark-tutorial.md` | Lecturer's lab: `spark:3.5.1-python3` master + worker + one-shot `spark-submit` app, `--packages spark-sql-kafka-0-10_2.12:3.5.1`, `startingOffsets=earliest`, JSON values with `from_json`, **console sink + Parquet sink with a checkpoint** in a named volume, trigger 5 s, master UI on host 8081 | We follow its shape (official Spark image, Structured Streaming Kafka source, console + checkpointed file sink, named volume) and add what our stack needs: AVRO + SR decoding, envelope unwrap, typed casts, no `:latest`, no host 8081, healthcheck, env config. Topology (lab's master/worker vs. local mode) → Q2 |
| Reference `reference/spark-minio-starschema-lab.md` | Batch job, `local[*]`, s3a config via env, star schema `dim_customer` / `dim_date` / `fact_orders` | This is the **Task 5** target (gold). Task 4 only keeps the output shape compatible (typed columns, `customer_id`/`product_id` keys, timestamps for `dim_date`) |
| Python version | CLAUDE.md convention: Python 3.11. The official `spark:3.5.x-python3` image installs Python from the Ubuntu base with `apt` (not 3.11; *verify* the exact version) | Conflict with the convention → Q8 |

---

## 1. Business goal and KPIs

**Problem / goal.** Since Task 3 every change in the shop database is a decoded, verified AVRO event in Kafka, but
nothing **processes** it: there are no typed tables, no derived facts, no numbers. Task 4 adds the processing engine of
the platform: a **Spark Structured Streaming** job in its own container that continuously reads the three CDC topics,
decodes the Confluent wire format through Schema Registry, unwraps the Debezium envelope into plain, correctly typed
rows (exact decimals, real timestamps), enriches them with change metadata and order-lifecycle facts, and computes a
first streaming business aggregate – the **order flow per minute** (new orders, revenue of new orders, status
transitions, purges). The output is written to a checkpointed sink that survives restarts, in a layout that Task 5
can switch to Delta on MinIO without rewriting the job. Task 4 proves that the platform can turn raw change events
into analysable data with exact types and without losing or double-counting events.

**Users / consumers.** The Head of Data in the demo ("an order is paid in Postgres → seconds later the order-flow
numbers change in the Spark output"); Task 5 (bronze/silver/gold on Delta reuse the decoded, unwrapped, typed
DataFrames); the team when debugging (`docker compose logs -f spark`, Spark UI); `make test`.

**Decisions supported.** The shop KPIs from Task 1 block 1 – orders and revenue per day, order funnel / cancellation
rate – become computable. Task 4 delivers the streaming building blocks (typed change rows, status transitions, a
per-minute order flow); the full KPI set per day/category/country is gold in Task 5.

**Measurable outcome of Task 4:**

| KPI | Target | Checked by |
|---|---|---|
| Spark runs as a compose service, healthy, pinned image and matching package versions | 1 Spark service `(healthy)`; Spark 3.5.x; `spark-sql-kafka-0-10_2.12` and `spark-avro_2.12` = the same Spark version; no `:latest`, no bitnami | AC1, AC2 |
| CDC topics read by Spark | 3 / 3 topics, one streaming query per output, all `active` | AC3 |
| Completeness of decoding (from the first offset to the end offset) | 100 % of messages per topic accounted for: decoded rows + quarantined rows = Kafka messages; 0 offset gaps; 0 duplicates after a graceful restart | AC4, AC11 |
| Decode errors on the CDC topics | 0 quarantined rows on `shop.public.*` | AC4 |
| Unwrap fidelity | op distribution per topic identical to the Task 3 consumer reference (same offsets) | AC5 |
| Type fidelity | decimals as `decimal(10,2)`/`decimal(10,3)`, `*_ts` as `timestamp` (UTC); 0 nulls in NOT NULL columns; 0 failed casts | AC6 |
| Reconciliation with PostgreSQL (Spark output replayed per key, current key generation) | row counts 3 / 3 equal; orders status mix equal; `sum(total_amount)` and timestamp checksum **exactly** equal | AC7 |
| Enrichment correctness | 100 % of orders `u` rows carry a status transition from the 5 allowed transitions; 0 negative dwell times; 0 `total_amount ≠ quantity × unit_price` | AC8 |
| Aggregation correctness | per closed 1-minute window: counts and revenue identical to the reference computed from the consumer JSON | AC9 |
| End-to-end freshness (PG commit → row in the Spark output) | p95 ≤ 30 s over ≥ 20 streamed orders events | AC10 |
| Recovery | graceful restart: 0 gaps, 0 duplicates, resumes from the checkpoint; hard kill: 0 gaps; Kafka/SR restart: job recovers without manual steps | AC11, AC12, AC20 |
| Manual steps after `docker compose down -v && docker compose up -d --build` | 0; first Spark output ≤ 5 min after `up` returns | AC15 |

---

## 2. Data needed and availability

### Sources and components

| Item | Owner | Location | Availability |
|---|---|---|---|
| CDC topics `shop.public.{customers,products,orders}` | Debezium (Task 2) | Kafka `kafka:29092` (in-network) | **Have** |
| Writer schemas (`<topic>-value`, `<topic>-key`) | Schema Registry (Task 2) | `http://schema-registry:8081` | **Have** |
| Event contract E1–E10 and type map E5 | data-modeler (Task 2) | `docs/specs/task-2.md` | **Have**, binding |
| Reference decoder + JSON ground truth | Task 3 consumer | `consumer/`, `make consume-json` | **Have** (used by the ACs, not by the job) |
| PostgreSQL current state (for reconciliation) | Task 1 | `postgres` | **Have** |
| Spark image (official `spark:3.5.x-python3` + Kafka/AVRO connector jars, pinned and checksummed) | devops-engineer (Dockerfile) per ADR 0004 | `spark/Dockerfile` | **To build** |
| Spark compose service(s), named volume for output + checkpoints, healthcheck, UI port | devops-engineer | `docker-compose.yml` | **To build** |
| Structured Streaming job (decode, unwrap, cast, enrich, aggregate, sink) | data-engineer | `spark/app/*.py` | **To build** |
| Offline tests of the decoding/transformation functions | data-engineer | `spark/tests/` | **To build** |
| Output contracts (columns, types, enrichment and aggregation definitions, quarantine shape) | data-modeler | this spec, `## Data model` | **To build** |
| Task 4 section of `make test`, Makefile targets, README "Process the stream with Spark" | data-engineer / devops-engineer | `infra/smoke_test.sh`, `Makefile`, `README.md` | **To build** |
| MinIO, `lake` bucket, Delta tables, silver MERGE, gold star schema | – | – | **Does not exist – Task 5** |

### Functional requirements

| # | Requirement |
|---|---|
| F1 | **Spark container in compose.** Image based on the official `spark:3.5.x-python3` (exact tag pinned in ADR 0004, verified on Docker Hub; never `:latest`, never bitnami). Connector jars `org.apache.spark:spark-sql-kafka-0-10_2.12:<spark>` and `org.apache.spark:spark-avro_2.12:<spark>` with **exactly** the Spark version of the image, and their transitive deps (`kafka-clients`, `commons-pool2`, `spark-token-provider-kafka-0-10`). How they get into the container (baked into the image at build time with checksums, like `connect/jars.lock`, vs. `--packages` at start with an Ivy cache volume) is an ADR 0004 decision; the analyst's preference is **baked at build time** so that a restart never needs the internet. `delta-spark`, `hadoop-aws`, `aws-java-sdk-bundle` are **not** needed in Task 4 unless the ADR decides otherwise (Q1). Topology: Q2. |
| F2 | **Source.** Structured Streaming Kafka source on `kafka:29092`; the 3 CDC topics (explicit list or the pattern `^shop\.public\..+`, ADR decides; heartbeat and internal topics never read). `startingOffsets=earliest` for a query without a checkpoint (Q6), afterwards the checkpoint decides. Spark never commits consumer-group offsets and never creates topics. A clean start where the job starts **before** Connect has created the topics must work without a restart (AC15; Task 3 R8 lesson). |
| F3 | **Wire format.** For every non-null value: check byte 0 = `0`; schema id = bytes 1–4 big-endian; payload = bytes 5…end. Key bytes are not needed for the output (the PK is inside `before`/`after`, Task 2 E9) – only the key **schema id** may be kept as metadata. Tombstones (null value) are counted and dropped before decoding (none expected, B1). |
| F4 | **Decoding with the writer schema per id (Task 3 MR6).** The writer schema of every id is fetched from Schema Registry (`GET /schemas/ids/<id>`) and cached for the life of the job. Each message is decoded with **its own** writer schema and then projected to **one** target schema per table (the latest registered version of `<topic>-value`), so rows written under an older schema get `null` in fields added later (E8 "add a nullable column"). A schema id that appears at runtime and is not yet known must never produce silent nulls or silently dropped rows: either it is fetched and decoded on the fly, or the query fails fast and the restart picks it up (ADR 0004 decides which, AC13 proves it). Unknown id (SR `404`) = decode error (F9). SR unreachable = retry/fail and restart, never skip (no data loss). |
| F5 | **Envelope unwrap.** From the decoded envelope produce one **change row** per message: the row image (`after` for `r`/`c`/`u`, `before` for `d`) flattened into the table's columns, plus change metadata following Task 2 E9 names: `cdc_op`, `cdc_is_snapshot` (`source.snapshot ≠ 'false'`), `cdc_is_delete`, `cdc_source_ts` (`source.ts_ms` → timestamp = commit time), `cdc_ts` (envelope `ts_ms`), `cdc_lsn`, `cdc_tx_id`, `cdc_table`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_ts`, `kafka_value_schema_id`, `ingest_ts` (time the batch is processed). The raw `before`/`after` structs are **kept** next to the flattened columns (needed for enrichment and for Task 5 bronze; nothing from the envelope is lost). Final column list, order and nullability: data-modeler. |
| F6 | **Type transformation** (Task 2 E5 "silver Spark" column). Decimal strings → `DecimalType(p,s)` of the PG column (`unit_price`, `total_amount` `(10,2)`, `weight_kg` `(10,3)`); a value that does not cast is a **DQ failure** (quarantine or counted error, never a silent null). ZonedTimestamp strings → `TimestampType` **without a fixed pattern** (all three forms `…:40Z`, `…:40.5Z`, `…:40.123456Z` must parse, µs kept); Spark session time zone `UTC`. `int`/`boolean`/`string` unchanged. Where the target precision/scale comes from (a per-table type map from the model vs. reading PG metadata) is a modeler/architect decision – AVRO string-mode decimals carry no scale. |
| F7 | **Enrichment** (direction; definitions fixed by the data-modeler). All tables: the change metadata of F5. `orders`: `prev_status` (`before.status`), `status_transition` (`"<old>-><new>"` when the status changed in a `u`, else null), `status_dwell_sec` (`after.updated_ts − before.updated_ts` in seconds for a transition), `order_date` (UTC date of `order_ts`), `is_final_status` (`DELIVERED`/`CANCELLED`), `amount_check_ok` (`total_amount = quantity × unit_price`, exact decimal). `products`: `price_change` (`after.unit_price − before.unit_price` on a price `u`). `customers`: no business enrichment beyond metadata (PII rule Q5). No stream-stream joins in Task 4 (dims/fact joins are gold, Task 5). |
| F8 | **Aggregation: order flow per minute.** From the `orders` change rows, event time = `cdc_source_ts` (commit time), tumbling window 1 min, watermark 2 min (values: modeler/architect may change with a reason). Per window: `new_orders` (count `c`), `new_order_revenue` (exact `sum(total_amount)` of `c`), `to_paid`, `to_shipped`, `to_delivered`, `to_cancelled` (count of `u` by new status where the status changed), `purged` (count `d`), `events` (all orders events in the window). Snapshot `r` events are **excluded** (they are state, not flow – Task 2 D6). Duplicates from Debezium re-sends are removed on the logical event id (`cdc_table`, PK, `cdc_lsn`) (Task 2 E7) before counting. `d` (purge) never reduces `to_cancelled` (ADR 0001 A7 direction). Emitted for **closed** windows in the persisted output (append), optionally also in update mode on the console (Q3). |
| F9 | **Decode / DQ errors (Q4).** A message that cannot be decoded (magic byte ≠ 0, shorter than 5 bytes, unknown schema id, AVRO decode failure) or whose row fails a cast (F6) or violates the op invariant (Task 2 E6: e.g. `u` with `before = null`) goes to a **quarantine** output per table with the raw value bytes (or hex), Kafka coordinates, schema id and a `reason` string – never silently dropped, never stopping the job. The job logs one WARNING per batch with the count. Expected count on the CDC topics: 0. |
| F10 | **Sink (Q1).** Task 4 writes, per micro-batch: (a) the **change rows** per table, (b) the **quarantine** rows per table, (c) the **order-flow** aggregate, to a checkpointed persistent sink on a **named volume** (format: Parquet, Q1), under one configurable root `LAKE_ROOT` (e.g. `file:///data/lake`), path names `changes/<table>`, `quarantine/<table>`, `agg/order_flow_1m`; plus (d) a **console** sink for the demo (order flow + a few sample orders rows, no customer PII). The writer is a function with one place where path, format and write mode are chosen (e.g. a `foreachBatch` handler), so that Task 5 changes `LAKE_ROOT` to `s3a://lake`, the format to Delta and adds the silver MERGE and gold **without rewriting** source, decoding, unwrap and transformation code. |
| F11 | **Checkpoints.** One checkpoint directory per streaming query (CLAUDE.md), under one configurable root `CHECKPOINT_ROOT` on the same named volume (Task 5 may move it to MinIO). Output and checkpoint of a query are always reset **together** (Makefile target `spark-reset`, F14). Changing the output schema or format is documented as "reset this query" in the runbook. |
| F12 | **Lifecycle, health, failures.** Long-running service, `restart: unless-stopped`; any query that terminates with an exception makes the driver exit non-zero so the restart policy restarts the job, which resumes from the checkpoints (no half-alive job with one dead query). Graceful stop on SIGTERM within the compose `stop_grace_period`. Healthcheck that fails when the driver or **any** query is not making progress (e.g. a heartbeat/progress file written by a `StreamingQueryListener`, or the UI REST endpoint – ADR). One progress line per query per non-empty batch in the log (query name, batch id, input rows, quarantined rows, duration; binding wording: data-modeler). `depends_on` healthy `kafka` + `schema-registry`. |
| F13 | **Configuration only from environment variables** (CLAUDE.md): required `KAFKA_BOOTSTRAP_SERVERS`, `SCHEMA_REGISTRY_URL` (missing → exit 2 with a clear message); optional (names final in ADR 0004): topic list/pattern, `LAKE_ROOT`, `CHECKPOINT_ROOT`, output format, trigger interval (default 10 s), starting offsets, window/watermark, console rows, `SPARK_TRIGGER=availableNow` for one-shot test runs, log level. No hardcoded hosts in Python code. No secrets are needed in Task 4 (MinIO credentials come in Task 5). |
| F14 | **Operations glue.** Makefile: `spark-logs`, `spark-test` (offline unit tests in the Spark image), `spark-sql` (one-shot SQL against the output, used by the ACs), `spark-reset` (stop the job, delete output **and** checkpoints of all Task 4 queries, start the job). `make test`: Task 4 section with `T4-` lines (Q9). README: section "Process the stream with Spark (Task 4)" (what runs, Spark UI URL, how to read the output, reset procedure) and the Task 4 checklist tick. `.env.example`: only optional `SPARK_*` overrides and `SPARK_UI_HOST_PORT`. |
| F15 | **Tasks 1–3 untouched.** No change to the simulator, Postgres, connector config, topics, subjects, broker/SR settings or the consumer. If something there seems to need a change, it goes back to the analyst as an issue first. |

### Expected output (illustration; binding contracts come from the data-modeler)

Console (demo; values illustrative):

```
order_flow_1m  window=2026-11-26T10:02:00Z..10:03:00Z  new_orders=12 new_order_revenue=1043.70 to_paid=10 to_shipped=9 to_delivered=11 to_cancelled=2 purged=1 events=45
progress query=changes_orders batch=118 input=47 quarantined=0 duration_ms=1830
```

`changes/orders` row (abbreviated):

```
order_id=1238 customer_id=12 product_id=7 quantity=2 unit_price=19.90 total_amount=39.80 status=CANCELLED
payment_method=card is_gift=false order_ts=2026-11-26 10:01:02.123456 updated_ts=2026-11-26 10:02:10.7
prev_status=PAID status_transition=PAID->CANCELLED status_dwell_sec=30.2 order_date=2026-11-26 is_final_status=true amount_check_ok=true
cdc_op=u cdc_is_snapshot=false cdc_is_delete=false cdc_source_ts=2026-11-26 10:02:10.7 cdc_lsn=26843512 ...
kafka_topic=shop.public.orders kafka_partition=0 kafka_offset=5123 kafka_value_schema_id=3 ingest_ts=2026-11-26 10:02:18.0
before={...strings as in Kafka...} after={...}
```

---

## 3. Quality and sensitivity

**Known data issues and how the job must treat them:**
- **Confluent header.** `from_avro` on the raw value fails or produces garbage; the 5 bytes must be stripped and the id
  read first (F3). Unit test + AC4.
- **Several schema ids per topic** (Task 3 MR6). Today one per topic; one more after any E8 evolution. Decoding with
  one fixed schema would mis-read older or newer messages (AVRO binary is not self-describing) (F4, AC13).
- **Unions.** `before`, `after`, `customers.city`, several `source` fields are `["null", T]` unions; after `from_avro`
  they are nullable Spark fields (no wrapper structs). `city` null must stay null.
- **Decimals** are exact strings; never `double` (money; ADR 0001 A6 rejected `double`). Cast to `DecimalType(p,s)`;
  sums stay exact (AC7 compares `sum(total_amount)` exactly with PG).
- **Timestamps** have a variable fraction length (Task 2 MR3). A fixed pattern like `.SSSSSS` gives nulls on the short
  forms. Session time zone UTC; µs kept (AC7 timestamp checksum).
- **Snapshot vs flow.** `r` events carry the snapshot read time as `source.ts_ms`, not the business time; they are state,
  not new orders. The aggregation excludes them (F8); change rows mark them with `cdc_is_snapshot = true`.
- **At-least-once upstream and in the sink.** Debezium re-sends after a Connect crash with identical `source.lsn` and new
  Kafka offsets (E7); a Parquet sink written from `foreachBatch` can re-write the last batch after a **hard** crash.
  Change rows keep (`kafka_topic`, `kafka_partition`, `kafka_offset`) so duplicates are visible and removable; the
  aggregation de-duplicates on the logical event id (F8). Exactly-once writes (Delta idempotent `txnVersion`) are a
  Task 5 improvement (AC12 states what is accepted in Task 4).
- **Two key generations after `RESET_DATA`** (Task 2 R13): the change log holds both; any per-key replay must start at
  `GEN_START` (AC7). A seed reload also appears as a burst of `c` events in one minute (120 "new orders" with old
  `order_ts`) in the order flow – documented quirk, not a bug.
- **Cross-topic order** is not guaranteed (E7): an `orders` row may arrive before its customer; Task 4 does no FK
  checks and no joins.
- **`down -v` vs. checkpoints.** `down -v` wipes Kafka **and** the Spark volume together, so offsets and checkpoints stay
  consistent. Removing only one of them (e.g. Kafka volume kept, Spark volume deleted) is handled by re-reading from
  `earliest`; Kafka wiped but checkpoints kept makes the checkpoint point past the log end → Q6 (`failOnDataLoss`).

**Personal data (GDPR).** `customers` change rows contain `first_name`, `last_name`, `email` (personal data) and
`city` (quasi-identifier), in the flattened columns and in `before`/`after`. All values are synthetic
(`example.com`). New stores created by Task 4: (1) the Spark output volume (Parquet), (2) the Spark container logs
(console sink). Decision D7 (Task 2) says "raw in Kafka, masking in silver/gold (Task 4/5 ADR)". Options (Q5):
(a) change rows keep raw values (they are the bronze precursor, same as Kafka), the console sink and logs **never**
print customer rows (only orders samples, aggregates and progress lines), masking happens in Task 5 silver/gold;
(b) mask already in Task 4 change rows (`email` → `sha2(lower(email),256)`, names → initials). **Recommendation (a)**,
checked by AC22 (no `@example.com` in the Spark logs). Spark UI is published on `127.0.0.1` only (it can show query
plans, not data). No new secret.

**Retention.**
- Kafka topics: unchanged, 7 days (the replay window if Spark output/checkpoints are lost).
- Spark output + checkpoints: named volume, kept by `docker compose down`, removed by `down -v` or `make spark-reset`.
  No automatic compaction or retention in Task 4. Size estimate: ~60 change rows/min × ~1 KB (with raw structs) ≈
  85 MB/day before Parquet compression, plus many small files (one+ per batch per table; ~8 600 batches/day at 10 s) →
  small-file problem accepted for Task 4 (Delta `OPTIMIZE` / compaction is a Task 5/6 topic; R5).
- Container logs: json-file rotation like the consumer (`max-size 10m`, `max-file 3`) – the console sink is chatty.

**Access / security.** Unchanged model: PLAINTEXT Kafka, unauthenticated SR, loopback-only host ports (accepted risk,
ADR 0002 §10). Spark only reads Kafka/SR; Spark UI on `127.0.0.1:${SPARK_UI_HOST_PORT:-4040}` (not 8081, D9).

---

## 4. Model suggestion (final model is the data-modeler's job)

- **Entities:**
  1. **Change row** (`changes/<table>`) – one row per decoded Kafka message of a CDC topic (non-null value), the row image
     flattened and typed (Task 1 M2 / Task 2 E5 silver types) + change metadata (E9 names) + enrichment (F7) + raw
     `before`/`after` structs (E9 bronze). Append-only history. This is the union of what Task 5 needs for bronze (raw
     envelope + metadata) and silver (typed image + `cdc_op` + `cdc_lsn` for the MERGE guard). The modeler decides
     whether Task 4 writes one combined output per table or two (bronze-shaped + typed), keeping F10's "Task 5 changes
     only config + MERGE" rule.
  2. **Quarantine row** (`quarantine/<table>`) – one row per message that failed decoding, casting or the op invariant:
     Kafka coordinates, schema id, raw bytes (hex/binary), `reason`, `ingest_ts`.
  3. **Order flow window** (`agg/order_flow_1m`) – one row per closed 1-minute window of commit time.
- **Keys / identity:** physical id of a change row = (`kafka_topic`, `kafka_partition`, `kafka_offset`) – unique per
  message, used for completeness (AC4) and duplicate checks. Logical event id = (`cdc_table`, PK, `cdc_lsn`) (Task 2
  E7) – used by the aggregation dedup. Business key = the table PK (`customer_id`, `product_id`, `order_id`; FK columns
  `customer_id`, `product_id` in orders kept for the gold star schema). Order-flow key = `window_start`.
- **Grain:** change row = one CDC message; order flow = one (1-minute window); quarantine = one failed message.
- **History needs:** full history in the change log (append, like bronze); "current state per key" is **derived** by
  replay (latest by `kafka_offset` per PK, drop `d`, from `GEN_START`) – the Task 3 K10 rule, which is also the
  reference for the Task 5 silver MERGE (plus the `cdc_lsn` guard). No SCD2 in Task 4.
- **Type map (needed by F6):** per table and column: PG type → AVRO (string for decimals/timestamps) → Spark target type;
  identical to Task 2 E5.2–E5.4 "Silver Spark". Rule for columns that appear later (E8 nullable column): string-mode
  decimals have no scale in the schema → the modeler must say how a new decimal column is typed (map entry required →
  quarantine until added, or keep as string with a warning).
- **Partitioning (direction):** change rows by `ingest_date` (E9) or `cdc_source_date`; aggregation not partitioned.
  Modeler decides; Task 5 Delta inherits it.
- **Links:** Task 2 E4 (envelope), E5 (types), E6 (op invariants → quarantine), E7 (dedup id, latest-per-key rule),
  E8 (evolution), E9 (bronze column names); Task 3 K10 (replay), K11 (bronze mapping), MR6; Task 1 M2 (PG types),
  M8 (gold star schema – Task 5); ADR 0001 A7 (purge ≠ cancellation).

## Data model

*(placeholder – to be filled by `data-modeler`: binding output contracts for change rows, quarantine and order flow;
type map; enrichment and aggregation formulas; progress/log line wording; partitioning; source-to-target mapping
Kafka → Spark → Task 5 bronze/silver)*

---

## 5. Acceptance and operations

### Assumptions for the commands
- Service name **`spark`** (one long-running service, Q2 option a), named volume mounted at `/data`, `LAKE_ROOT=/data/lake`,
  `CHECKPOINT_ROOT=/data/checkpoints`, Parquet output (Q1 a), column names as in F5/F7/F8. If the ADR or the model
  renames anything, the commands follow (same rule as Task 3).
- All commands run from the repo root in `bash`; `curl` and `python3` on the host, no `jq`. Default host ports.
- Helpers from earlier specs are reused verbatim: `PSQL` (Task 2 §5), `KCLI`, `CONSUME`, `JSTAT`, `JGEN_START`
  (Task 3 §5). New helpers:

```bash
# One-shot Spark SQL against the Task 4 output, in its own container (never `exec` into the running job: a second
# JVM there would share the job's memory limit – same lesson as Task 3 F10). Same image and volume as the service.
SQL() { docker compose run --rm --no-deps -T --entrypoint /opt/spark/bin/spark-sql spark \
  --master 'local[1]' --driver-memory 512m --conf spark.ui.enabled=false \
  --conf spark.sql.session.timeZone=UTC -S -e "$1" 2>/dev/null; }

# Path of a Task 4 output inside the volume, for SQL: P changes/orders -> parquet.`/data/lake/changes/orders`
P() { echo "parquet.\`/data/lake/$1\`"; }

# Reference order flow from consumer JSON (stdin): per 1-minute window of source.ts_ms, same definitions as F8.
# $1/$2 = epoch ms; only windows with start >= $1 and end <= $2 are printed. Dedup on (table, key, lsn) like F8.
JFLOW() { python3 -c '
import sys, json, collections
lo, hi = int(sys.argv[1]), int(sys.argv[2]); seen = set(); w = collections.defaultdict(lambda: collections.Counter())
from decimal import Decimal; rev = collections.defaultdict(Decimal)
for l in sys.stdin:
    if not l.startswith("{"): continue
    e = json.loads(l)
    if e["topic"] != "shop.public.orders" or e.get("tombstone") or e["op"] == "r": continue
    k = (e["source"]["table"], tuple(e["key"].values()), e["source"]["lsn"])
    if k in seen: continue
    seen.add(k); s = e["source"]["ts_ms"] // 60000 * 60000
    if s < lo or s + 60000 > hi: continue
    c = w[s]; c["events"] += 1
    if e["op"] == "c": c["new_orders"] += 1; rev[s] += Decimal(e["after"]["total_amount"])
    elif e["op"] == "d": c["purged"] += 1
    elif e["op"] == "u" and e["before"]["status"] != e["after"]["status"]: c["to_" + e["after"]["status"].lower()] += 1
for s in sorted(w):
    c = w[s]; print(s, c["new_orders"], rev[s], c["to_paid"], c["to_shipped"], c["to_delivered"], c["to_cancelled"], c["purged"], c["events"])
' "$1" "$2"; }
```

### Acceptance criteria

| # | Criterion | Command | Expected output |
|---|---|---|---|
| AC1 | **Spark service up and healthy, everything pinned** | `docker compose ps`; `docker compose config --images`; `grep -E '^FROM' spark/Dockerfile`; the jar list/lock file of ADR 0004 (e.g. `docker compose run --rm --no-deps -T --entrypoint ls spark /opt/spark/jars \| grep -E 'spark-(sql-kafka\|avro)\|kafka-clients'`) | Task 1–3 services as before plus `spark` `(healthy)`; no `latest`, no `bitnami`; `FROM spark:3.5.<n>-…python3…` (exact tag from ADR 0004); `spark-sql-kafka-0-10_2.12-3.5.<n>.jar` and `spark-avro_2.12-3.5.<n>.jar` with the **same** `3.5.<n>` as the image; `kafka-clients` version as recorded in the ADR |
| AC2 | **Spark UI reachable, not on 8081** | `docker compose port spark 4040`; `curl -s localhost:4040/api/v1/applications`; `curl -s -o /dev/null -w '%{http_code}\n' localhost:8081/subjects` | `127.0.0.1:4040`; JSON with one application, the app name from ADR 0004; `200` (port 8081 is still Schema Registry) |
| AC3 | **All queries running on the CDC topics** | after ≥ 2 min: `docker compose logs --no-log-prefix spark \| grep -oE 'progress query=[a-z_0-9]+' \| sort \| uniq -c`; `docker compose logs spark \| grep -cE ' ERROR \|Traceback\|StreamingQueryException'` | one line per query of the design (at least `changes_customers`, `changes_products`, `changes_orders`, the order-flow query), each count > 0; `0` |
| AC4 | **Completeness of decoding** (every message accounted for, 0 decode errors) | `docker compose stop simulator`; wait 60 s (≥ 2 triggers); `KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -1` (end offsets E per topic); per table `t`: `SQL "SELECT count(*), count(DISTINCT kafka_offset), min(kafka_offset), max(kafka_offset) FROM $(P changes/$t)"`; `SQL "SELECT count(*) FROM $(P quarantine/$t)"` (a missing path counts as 0); `docker compose start simulator` | per table: `count = count(DISTINCT) = max − min + 1` (0 gaps, 0 duplicates), `min = 0` (log start offset after a clean start; `--time -2` otherwise), `max + 1 = E`; quarantine `0` |
| AC5 | **Unwrap: op distribution = reference consumer** | in the same stopped-simulator window as AC4: `CONSUME > /tmp/t4.jsonl`; `JSTAT < /tmp/t4.jsonl`; per table `SQL "SELECT cdc_op, count(*) FROM $(P changes/$t) GROUP BY cdc_op ORDER BY 1"` | per table the `r/c/u/d` counts equal JSTAT's op dict for the same topic (both cover offsets 0 … E−1); `cdc_is_snapshot = true` exactly on the `r` rows (`SQL "SELECT count(*) FROM $(P changes/orders) WHERE cdc_is_snapshot <> (cdc_op = 'r')"` → `0`) |
| AC6 | **Types and nulls** | `SQL "SELECT typeof(unit_price), typeof(total_amount), typeof(order_ts), typeof(updated_ts), typeof(order_id), typeof(is_gift), typeof(cdc_source_ts) FROM $(P changes/orders) LIMIT 1"`; `SQL "SELECT typeof(weight_kg), typeof(created_ts) FROM $(P changes/products) LIMIT 1"`; `SQL "SELECT count(*) FROM $(P changes/orders) WHERE order_ts IS NULL OR updated_ts IS NULL OR unit_price IS NULL OR total_amount IS NULL OR status IS NULL"`; current-state null count `SQL "SELECT count(*) FROM (SELECT city, cdc_op, row_number() OVER (PARTITION BY customer_id ORDER BY kafka_offset DESC) rn FROM $(P changes/customers)) WHERE rn = 1 AND cdc_op <> 'd' AND city IS NULL"` vs. `echo "SELECT count(*) FROM customers WHERE city IS NULL" \| PSQL` (simulator stopped, one key generation) | `decimal(10,2) decimal(10,2) timestamp timestamp int boolean timestamp`; `decimal(10,3) timestamp`; `0` (variable-fraction timestamps all parsed, no failed casts); the `city IS NULL` counts are equal (3 on the seed data unless the simulator changed a city) – nulls preserved, not turned into `""` |
| AC7 | **Reconciliation: Spark change log replayed per key = PostgreSQL** (current key generation) | `docker compose stop simulator`; wait 60 s; `CONSUME > /tmp/t4.jsonl`; `S=$(JGEN_START < /tmp/t4.jsonl)`; current state per table, e.g. orders: `SQL "WITH l AS (SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY kafka_offset DESC) rn FROM $(P changes/orders) WHERE cdc_source_ts >= timestamp_millis($S)) SELECT count(*), sum(total_amount), sum(unix_micros(updated_ts)), concat_ws('\|', sort_array(collect_list(concat(status,'=',n)))) FROM (SELECT *, count(*) OVER (PARTITION BY status) n FROM l WHERE rn = 1 AND cdc_op <> 'd')"` (simplified form allowed); PG: `echo "SELECT count(*), sum(total_amount), sum((extract(epoch FROM updated_ts)*1000000)::bigint) FROM orders" \| PSQL` and the Task 2 AC12 status-mix SQL; same row count check for `customers` and `products` (PK `customer_id` / `product_id`); `docker compose start simulator` | counts equal per table (customers 60, products 40 on the seed data; orders = PG count); `sum(total_amount)` **identical** to PG (exact decimal, e.g. `27384.50` = `27384.50`); timestamp checksum identical (µs preserved, variable fractions parsed right); orders status mix identical |
| AC8 | **Enrichment** | `SQL "SELECT status_transition, count(*), min(status_dwell_sec) FROM $(P changes/orders) WHERE cdc_op = 'u' GROUP BY 1 ORDER BY 1"`; `SQL "SELECT count(*) FROM $(P changes/orders) WHERE amount_check_ok = false"`; `SQL "SELECT count(*) FROM $(P changes/orders) WHERE cdc_op = 'd' AND status <> 'CANCELLED'"` | only `NEW->CANCELLED`, `NEW->PAID`, `PAID->CANCELLED`, `PAID->SHIPPED`, `SHIPPED->DELIVERED` (Task 1 lifecycle), no `NULL` row (every simulator orders `u` changes the status), every `min(status_dwell_sec) ≥ 0`; `0`; `0` (a purge row carries the `before` image, which is always CANCELLED) |
| AC9 | **Aggregation = reference** (closed windows) | with the simulator running: `T0=$(date -u +%s%3N)`; wait 6 min; `T1=$(( $(date -u +%s%3N) - 180000 ))` (only windows the 2-min watermark has closed); `SQL "SELECT unix_millis(window_start), new_orders, new_order_revenue, to_paid, to_shipped, to_delivered, to_cancelled, purged, events FROM $(P agg/order_flow_1m) WHERE window_start >= timestamp_millis($(( (T0/60000+1)*60000 ))) AND window_end <= timestamp_millis($T1) ORDER BY 1"`; `CONSUME \| JFLOW $(( (T0/60000+1)*60000 )) $T1` | ≥ 2 windows; the two outputs are **identical** line by line after normalising whitespace (same windows, counts; revenue equal as decimal numbers, e.g. `0` = `0.00`); each window appears **once** in the Spark output (closed windows are final, append mode) |
| AC10 | **End-to-end freshness** (PG commit → row in the Spark output) | `T0=$(date -u +%s%3N)`; wait 3 min; `SQL "SELECT percentile_approx(unix_millis(ingest_ts) - unix_millis(cdc_source_ts), 0.95), count(*) FROM $(P changes/orders) WHERE cdc_source_ts >= timestamp_millis($T0) AND cdc_op <> 'r'"` | `count` ≥ 20 (otherwise wait longer) and p95 ≤ 30000 ms (trigger 10 s + batch time). `ingest_ts` must be the batch processing time, not the Kafka timestamp |
| AC11 | **Graceful restart resumes from the checkpoint** | `docker compose stop spark` (record the exit code: `docker inspect -f '{{.State.ExitCode}}' $(docker compose ps -aq spark)`); wait 60 s (simulator keeps writing); `T=$(date -u +%Y-%m-%dT%H:%M:%SZ)`; `docker compose start spark`; wait until healthy + 60 s; AC4 checks (with simulator stopped afterwards); `docker compose logs --no-log-prefix --since "$T" spark \| grep -m3 -E 'progress query=changes_orders'`; AC9 on a window that spans the downtime | stop < `stop_grace_period`, no SIGKILL; after the start the first `changes_orders` batch has input > 0 (the 60 s backlog) and the batch ids continue from before (not restarted at 0); AC4: 0 gaps, **0 duplicates**; AC9 windows spanning the downtime identical to the reference (no double counting) |
| AC12 | **Hard crash: no data loss** | `docker compose kill -s KILL spark`; wait until it is restarted by the policy or `docker compose start spark`; wait healthy + 60 s; AC4 checks | 0 gaps on every table; duplicates by `kafka_offset` allowed **only** for the offsets of the batch that was in flight (at-least-once, ≤ one batch per query) unless ADR 0004 chooses an idempotent write, then 0; the aggregation shows no window counted twice (AC9 identical) – if this cannot be guaranteed for Parquet in Task 4, the ADR says so and Task 5 (Delta) must close it |
| AC13 | **Schema evolution and bad messages on a scratch topic** (shop topics untouched; Q10) | script `infra/t4_ac13.sh` (like Task 3 `t3_ac14.sh`): create `t4test.orders`-like scratch topic; produce 2 records with schema v1 and 1 with v2 (adds a nullable field), one non-AVRO value and one tombstone (same tools as Task 3 AC14); run the job once against it: `docker compose run --rm --no-deps -T -e SPARK_TOPICS=<scratch topic> -e LAKE_ROOT=/data/t4test/lake -e CHECKPOINT_ROOT=/data/t4test/cp -e SPARK_TRIGGER=availableNow spark`; read output and quarantine with `SQL`; clean up topic, subject and `/data/t4test` | run exits 0; 3 decoded rows: the 2 v1 rows with `null` in the new field, the v2 row with its value (both schema ids, one target schema); 1 quarantine row with `reason` naming the magic byte; tombstone counted, not written; nothing left afterwards (`make topics`, `make subjects`, no `/data/t4test`) |
| AC14 | **Unit tests** (offline, no broker, no SR) | `make spark-test` (runs inside the Spark image, local SparkSession) | all pass; cover at least: header parse (magic, big-endian id, too short), decode with two writer schema ids into one target schema, union/null handling (`city`), decimal cast incl. failure → quarantine, timestamps `…:40Z` / `…:40.5Z` / `…:40.123456Z` / `…:40.000001Z`, op → row image (`d` uses `before`), op invariant violation → quarantine, enrichment formulas, order-flow aggregation incl. dedup on (table, key, lsn) and exclusion of `r` |
| AC15 | **Clean start without manual steps** | `docker compose down -v && docker compose up -d --build`; wait ≤ 5 min; AC1, AC3; `SQL "SELECT count(*) FROM $(P changes/orders)"` | all services healthy; Spark started before (or while) Connect created the topics and picked them up without a restart; orders change rows ≥ the snapshot count (121 on a clean start, Task 2 AC7); nothing typed by hand; no internet access needed at **container start** if jars are baked (F1) |
| AC16 | **Config only from env; fail fast** | `docker compose run --rm --no-deps -T -e KAFKA_BOOTSTRAP_SERVERS= spark; echo rc=$?`; `git grep -nE 'kafka:29092\|localhost:9092\|schema-registry:8081\|/data/lake' -- 'spark/app/*.py'` | `rc=2` and one line naming the missing variable; the grep finds nothing in job code (addresses and paths only in compose / README / tests) |
| AC17 | **Resources** | during `make test`: `docker stats --no-stream`; afterwards `docker inspect -f '{{.Name}} {{.State.OOMKilled}}' $(docker compose ps -aq)`; sum of all container peaks | `spark` has an explicit `mem_limit` (ADR) and peak < 90 % of it; no `OOMKilled=true`; whole stack peak ≤ 6 GB (leaves room for MinIO in Task 5 within the 6–8 GB budget) |
| AC18 | **Compose conventions, no new exposure** | `docker compose config` (spark section); `docker compose ps --format '{{.Name}} {{.Ports}}'`; `docker inspect -f '{{json .HostConfig.LogConfig}}' $(docker compose ps -q spark)` | `restart: unless-stopped`, network `platform`, healthcheck, `depends_on` kafka + schema-registry `service_healthy`, named volume for output + checkpoints, no `container_name`, only `127.0.0.1:4040` published, any bind mount with `:z`; log rotation `max-size`/`max-file` |
| AC19 | **`make test` covers Task 4** | `make test` | Task 2 and Task 3 lines unchanged and PASS; new lines `PASS T4-AC3`, `T4-AC4`, `T4-AC5`, `T4-AC6`, `T4-AC8`, `T4-AC10`, `T4-AC17` (at least); `SMOKE TEST: ALL PASS`, exit 0 |
| AC20 | **Kafka + Schema Registry restart: Spark continues** | `docker compose restart kafka schema-registry`; wait healthy + 90 s; `docker compose ps spark`; `docker inspect -f '{{.RestartCount}}' $(docker compose ps -q spark)`; AC4 checks (simulator stopped afterwards) | `spark` `(healthy)` (recovered by Kafka client retries or by one job restart – documented which); `RestartCount` ≤ 1; 0 gaps; 0 quarantine rows |
| AC21 | **Reset procedure** | `make spark-reset`; wait healthy + 2 min; AC4, AC7 | output and checkpoints of every Task 4 query were deleted together (log shows the queries starting without a checkpoint, from `earliest`); AC4 and AC7 pass again on the rebuilt output |
| AC22 | **No customer PII in Spark logs** (Q5 a) | `docker compose logs spark \| grep -c '@example.com'`; `docker compose logs spark \| grep -cE 'first_name\|last_name'` | `0`; `0` (console shows orders samples, the order flow and progress lines only) |
| AC23 | **Tasks 1–3 unaffected** | `make test` (Task 2 + Task 3 lines); `KCLI kafka-consumer-groups.sh --list`; `git diff main -- simulator/ connect/ consumer/` | all earlier lines PASS; the consumer group `shop-cdc-printer` unchanged (Spark's own `spark-kafka-source-*` groups, if listed, hold no committed offsets); empty diff |

### Non-functional requirements

| # | Requirement |
|---|---|
| N1 | **Pinned versions:** Spark image tag (exact 3.5.x, Scala 2.12, Java version per image), every jar (`==` the Spark version where it is a Spark artefact; `kafka-clients` etc. as resolved by `spark-sql-kafka` for that version), every Python package if any. Compatibility verified in the official docs (Spark Kafka integration guide, spark-avro docs) and recorded in ADR 0004 (CLAUDE.md). |
| N2 | **Compose conventions** (CLAUDE.md, ADR 0001–0003): `x-service-defaults` anchor, healthcheck, `restart: unless-stopped`, single `platform` network, no `container_name`, no `version:` key, explicit `mem_limit`, named volume for state, log rotation, loopback-only ports, `:z` on bind mounts. |
| N3 | **Latency:** p95 ≤ 30 s PG commit → change row (AC10); order-flow window final ≤ window end + watermark + one trigger (~3.2 min). **Freshness on start:** first output ≤ 5 min after `up` on a clean machine (AC15). |
| N4 | **Resources:** Spark ≤ 2 GB `mem_limit` (proposal; ADR fixes driver/executor memory and cores explicitly); whole stack ≤ 6 GB peak before MinIO (AC17). |
| N5 | **Delivery:** no message lost (0 gaps, AC4/AC11/AC12/AC20); 0 duplicates after a graceful restart; at most one in-flight batch duplicated after a hard crash, visible by Kafka coordinates (AC12). Aggregation never double counts (dedup + checkpointed state). |
| N6 | **Observability:** progress line per query per batch (F12), one start-up line with Spark version, topics, `LAKE_ROOT`, `CHECKPOINT_ROOT`, trigger, format; WARNING with counts for quarantine/tombstones; Spark UI on `127.0.0.1:4040`. Spark's own INFO logging reduced to WARN so the progress lines stay readable. No alerting (out of scope). |
| N7 | **Testability:** the job supports a one-shot mode (`availableNow` trigger) and overridable topics/paths (F13) so tests never touch the service's output or checkpoints (AC13). |

### Operations / refresh
- **Refresh:** continuous micro-batches, trigger 10 s (Q3); order-flow windows final ~3 min after the minute ends.
- **Availability:** `restart: unless-stopped`; state = checkpoints + output on the named volume (survive `down`, wiped
  by `down -v`). Kafka keeps 7 days, so a Spark outage up to 7 days is recovered by re-reading.
- **Runbook items** (devops-engineer → README + `docs/handovers/task-4-release.md`): watch the job (`make spark-logs`,
  Spark UI `http://localhost:4040`); query the output (`make spark-sql` / the `SQL` helper); reset after a schema or
  output change (`make spark-reset`: output **and** checkpoints together); what a quarantine WARNING means; Spark
  outage > 7 days or Kafka volume wiped with checkpoints kept → `make spark-reset` (Q6); `RESET_DATA` → two key
  generations in the change log, replay from `GEN_START`; first build needs internet (Maven/Docker Hub), restarts do not.
- **Alerts:** none. The human checks `docker compose ps`, Spark UI and `make test`.

### Out of scope (Task 4)
- MinIO, the `lake` bucket, Delta Lake format, silver MERGE (current state table), gold star schema and KPI tables,
  "how to read from MinIO" docs – **Task 5**.
- Stream-stream or stream-static joins (dims/fact) – Task 5 gold.
- Exactly-once file writes (Delta `txnVersion` idempotency), compaction/`OPTIMIZE`, retention of the output – Task 5/6.
- Spark cluster HA, multiple workers, dynamic allocation, Kubernetes; Kafka UI; metrics exporters.
- Any change to Tasks 1–3 (F15); Task 2 leftovers L1/L2 (Task 6).

### Risks

| # | Risk | Impact | Mitigation / owner |
|---|---|---|---|
| R1 | Spark ↔ connector jar version mismatch (e.g. `spark-avro` 3.5.1 in a 3.5.x image) or Scala 2.13 artefacts | `NoSuchMethodError` / `ClassNotFound` at start | N1; AC1 compares versions; ADR 0004 pins and verifies |
| R2 | `--packages` at start needs internet and Maven on every fresh container | clean start fails offline / slow start, flaky Task 6 | F1 preference: bake jars at build with checksums (ADR) |
| R3 | One fixed schema for `from_avro` while a topic holds two schema ids (MR6) | silent garbage or nulls after an E8 change | F4; AC13 proves it on a scratch topic; AC14 unit test |
| R4 | Timestamp parsing with a fixed pattern | nulls in `*_ts`, wrong aggregation windows | F6; AC6 (no nulls), AC7 (checksum = PG), AC14 |
| R5 | Many small Parquet files (one per batch per table) | slow `SQL` checks over days, disk inode use | accepted in Task 4; trigger 10 s; Task 5 Delta + compaction; `make spark-reset` |
| R6 | `foreachBatch` re-run after a hard crash writes a batch twice to Parquet | duplicate change rows | AC12 states the accepted bound; Kafka coordinates make duplicates removable; Task 5 Delta idempotent writes |
| R7 | Spark JVM memory exceeds the laptop budget together with Kafka/Connect/SR | OOM kills, swapping | explicit `mem_limit` + driver memory (N4); AC17; topology Q2 |
| R8 | Spark job started before the topics exist (clean start) with `subscribe` to missing topics | query error or no data until restart | F2; AC15; ADR picks `subscribePattern` or a start-up wait for the topics |
| R9 | Checkpoint left from an older Kafka log (volume mismatch) | `failOnDataLoss` error loop or silently skipped offsets | Q6; runbook `make spark-reset` |
| R10 | Aggregation watermark too small for a Spark outage or Connect backlog | late events dropped from the order flow (not from the change log) | event time = commit time, watermark state is checkpointed; AC11 spans a downtime; window/watermark values by modeler |
| R11 | Python version of the official Spark image differs from the 3.11 convention | convention breach; driver/worker mismatch if a cluster is used | Q8; same image for every Spark container |
| R12 | Running `spark-sql` via `exec` inside the job container | OOM of the running job (Task 3 F10 lesson) | `SQL` helper uses a one-shot `compose run` container |

---

## Definition of ready (checklist)

- [x] Block 1 Business goal and KPIs – filled, measurable targets
- [x] Block 2 Data needed and availability – have / to build / missing, functional requirements F1–F15
- [x] Block 3 Quality and sensitivity – known issues, PII + masking option, retention, access
- [x] Block 4 Model suggestion – entities, keys, grain, history, type map need, links to Task 1–3 models
- [x] Block 5 Acceptance and operations – 23 testable criteria with commands, NFRs, runbook items, out of scope, risks
- [x] Upstream exists and is released (Task 3 release PASS: topics, subjects, wire format, reference consumer)
- [x] Nothing contradicts `docs/TASKS.md` or `CLAUDE.md` (Spark container in compose, reads AVRO from Kafka, basic transformation; AVRO + SR, 5-byte strip, unwrap in Spark, one checkpoint per query, pinned tags, no 8081 for the Spark UI) – except the Python 3.11 convention vs. the official Spark image, raised as Q8
- [x] Open questions Q1–Q10 answered by Head of Data (2026-11-26, all (a))
- [ ] `## Data model` section filled by data-modeler
- [ ] ADR 0004 for Task 4 decisions by data-architect

---

## Head of Data decisions (2026-11-26)

All recommendations accepted: **Q1–Q10 = (a)**. Additional instruction for Q2: ADR 0004 must state that a single
`spark` service running `local[N]` matches the course diagram ("Spark single node"), and that the lab's
master + worker topology was deliberately rejected, with the reasons.

## Open questions for the Head of Data

| # | Question | Options | Analyst recommendation |
|---|---|---|---|
| Q1 | **Where does Task 4 write its output?** (Task 5 owns MinIO + Delta) | (a) Console sink (demo) **plus** a checkpointed **Parquet** sink on a named volume (`LAKE_ROOT=/data/lake`), behind one writer function whose root/format are config – Task 5 switches to `s3a://lake` + Delta and adds the MERGE. (b) Console only (checkpoints still needed; nothing to reconcile). (c) Delta already in Task 4 on the local volume (Task 5 only moves it to MinIO). (d) Bring MinIO forward into Task 4. | **(a).** Mirrors the lecturer's Kafka–Spark lab (console + Parquet with checkpoint), makes AC4–AC10 measurable, and keeps the Task 4/5 boundary of the course guide clean. (c) is acceptable if you prefer less rework in Task 5, but it moves Delta work out of Task 5. |
| Q2 | **Spark topology** | (a) One `spark` service running the streaming job with `spark-submit --master local[N]` (driver memory and cores set explicitly). (b) Lab layout: `spark-master` + `spark-worker` + a submit/driver container (cluster mode, worker memory set explicitly). | **(a).** Fewer moving parts for Task 6 reliability, ~1 GB less RAM, no driver↔executor networking or Python-version matching. "Spark container added to docker-compose.yml" is met either way. Choose (b) if showing a Spark cluster in the demo matters more than RAM. |
| Q3 | **What is the "basic transformation"?** | (a) All three of the CLAUDE.md DoD: types (exact decimal/timestamp casts), enrichment (change metadata + order lifecycle: transition, dwell time, amount check), aggregation (order flow per 1-minute window, watermark 2 min); trigger 10 s. (b) Types + enrichment only (aggregation in Task 5 gold). (c) Only the unwrap + casts. | **(a).** CLAUDE.md lists all three; the order flow is a small, verifiable streaming aggregate (AC9) that previews the gold KPIs without joins. |
| Q4 | **Undecodable or invalid message** | (a) Quarantine output per table (raw bytes + reason), WARNING with count, job continues. (b) Fail the job (restart loop until fixed). (c) Drop and log. | **(a).** No data loss, no crash loop from one bad message, auditable; consistent with Task 3 Q6 (skip + log) and the Task 2 E6 rule "violation → quarantine, not drop". |
| Q5 | **Personal data in Task 4 outputs** | (a) Raw values in the change rows (bronze precursor, D7), never printed to console/logs; masking in Task 5 silver/gold. (b) Mask in the Task 4 change rows already. | **(a).** Consistent with D7; synthetic data; AC22 guarantees nothing leaks into logs. Choose (b) if you want the local volume treated as a shared artefact. |
| Q6 | **Start position and data-loss policy** | (a) `earliest` for a query without a checkpoint (snapshot + all retained history), `failOnDataLoss=true` (default): a checkpoint that points to deleted offsets stops the job with a clear error, fixed by `make spark-reset`. (b) `earliest` + `failOnDataLoss=false` (continue with a warning, gaps possible). (c) `latest` (only new events). | **(a).** Completeness is a KPI (AC4); silently skipping offsets would hide exactly the errors the checks look for. `down -v` wipes Kafka and checkpoints together, so the error only appears after manual volume surgery. |
| Q7 | **Is the console sink required, and what does it show?** | (a) Yes: order flow (update mode, each trigger) + 5 sample orders change rows per batch + progress lines. (b) Progress lines only. (c) No console sink. | **(a).** The course guide and lab use the console sink for the demo; restricting it to orders keeps PII out of the logs (Q5) and log volume small (rotation). |
| Q8 | **Python version** (CLAUDE.md says 3.11; the official `spark:3.5.x-python3` image ships the Ubuntu Python, not 3.11 – exact version to verify) | (a) Accept the image's Python for the Spark job only; record the exception in ADR 0004; the 3.11 convention stays for our own Python services. (b) Build our own Spark image with Python 3.11 (custom base, larger and further from the course baseline). | **(a).** The official Spark image is part of the CLAUDE.md baseline; PySpark 3.5 supports Python 3.8–3.11, and the job uses no third-party Python packages beyond what the image needs. |
| Q9 | **Smoke test** | (a) Extend `make test` with a Task 4 section (`T4-` lines) + `make spark-test` (offline unit tests) + `infra/t4_ac13.sh` (scratch topic, separate target like `make test-ac14`). (b) Separate `make test-spark` only. | **(a)**, same pattern as Task 3 – one command proves the whole stack. |
| Q10 | **How to prove schema evolution (MR6) live** | (a) Scratch topic + one-shot `availableNow` run of the job with overridden topic and paths (AC13), deleted afterwards, plus unit tests. (b) `ALTER TABLE … ADD COLUMN` on a real table. (c) Unit tests only. | **(a).** Proves the real decoding path without adding a permanent schema version to the shop subjects (same reasoning as Task 3 Q7). |

Technical points left to design (not questions for the Head of Data): exact Spark 3.5.x tag and jar set, baked jars vs.
`--packages`, decoding strategy for several schema ids (per-id `from_avro` with the latest schema as reader schema vs.
decoding in `foreachBatch` vs. restart on a new id), `subscribe` vs. `subscribePattern`, number of queries and how the
order-flow query shares the source, healthcheck mechanism, memory/cores, partitioning of the output, type map source,
window/watermark values, progress line wording, final env names → `data-modeler` / `data-architect`.
