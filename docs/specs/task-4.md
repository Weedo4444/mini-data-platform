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
| F7 | **Enrichment** (direction; definitions fixed by the data-modeler). All tables: the change metadata of F5. `orders`: `prev_status` (`before.status`), `status_transition` (`"<old>-><new>"` when the status changed in a `u`, else null), `status_dwell_sec` (`after.updated_ts − before.updated_ts` in seconds for a transition), `order_date` (UTC date of `order_ts`), `is_final_status` (`DELIVERED`/`CANCELLED`), `is_amount_ok` (`total_amount = quantity × unit_price`, exact decimal). `products`: `unit_price_change` (`after.unit_price − before.unit_price` on a price `u`). (Names per `## Data model` S2, issue I1.) `customers`: no business enrichment beyond metadata (PII rule Q5). No stream-stream joins in Task 4 (dims/fact joins are gold, Task 5). |
| F8 | **Aggregation: order flow per minute.** From the `orders` change rows, event time = `cdc_source_ts` (commit time), tumbling window 1 min, watermark 2 min (values: modeler/architect may change with a reason). Per window: `new_orders_cnt` (count `c`), `new_orders_amount` (exact `sum(total_amount)` of `c`), `to_paid_cnt`, `to_shipped_cnt`, `to_delivered_cnt`, `to_cancelled_cnt` (count of `u` by new status where the status changed), `purged_cnt` (count `d`), `events_cnt` (all orders events in the window) – names and formulas binding in `## Data model` S9. Snapshot `r` events are **excluded** (they are state, not flow – Task 2 D6). Duplicates from Debezium re-sends are removed on the logical event id (`cdc_table`, PK, `cdc_lsn`) (Task 2 E7) before counting. `d` (purge) never reduces `to_cancelled_cnt` (ADR 0001 A7 direction). Emitted for **closed** windows in the persisted output (append), optionally also in update mode on the console (Q3). |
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
order_flow_1m  window=2026-11-26T10:02:00Z..10:03:00Z  new_orders_cnt=12 new_orders_amount=1043.70 to_paid_cnt=10 to_shipped_cnt=9 to_delivered_cnt=11 to_cancelled_cnt=2 purged_cnt=1 events_cnt=45
progress query=changes_orders batch=118 input=47 quarantined=0 duration_ms=1830
```

`changes/orders` row (abbreviated):

```
order_id=1238 customer_id=12 product_id=7 quantity=2 unit_price=19.90 total_amount=39.80 status=CANCELLED
payment_method=card is_gift=false order_ts=2026-11-26 10:01:02.123456 updated_ts=2026-11-26 10:02:10.7
prev_status=PAID status_transition=PAID->CANCELLED status_dwell_sec=30.2 order_date=2026-11-26 is_final_status=true is_amount_ok=true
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

| | |
|---|---|
| Author | `data-modeler` (stage 3 Design – model), 2026-11-26 |
| Inputs | Blocks 1–5, Head of Data decisions Q1–Q10 = (a); Task 1 `## Data model` M2/M5.4/M6/M8; Task 2 `## Data model` E1–E10 (binding event contract); Task 3 `## Data model` K2/K7/K10/K11/MR6; ADR 0001 A6/A7, ADR 0002, ADR 0003 §10 (live probe: envelope order `before, after, source, transaction, op, ts_ms, ts_us, ts_ns`; `source` order `version, connector, name, ts_ms, snapshot, db, sequence, ts_us, ts_ns, schema, table, txId, lsn, xmin`; decimals `"24.99"`/`"0.095"`; snapshot timestamps `"…:00.000000Z"`) |
| Scope | **Binding** for Task 4: the three output datasets (S3–S6), the type map (S5), validation and quarantine reasons (S7), enrichment formulas (S8), the order-flow aggregation (S9), log wording the ACs grep (S10). **Direction** for Task 5: S11 (bronze/silver/gold placement). No PostgreSQL table is created by Task 4; the "PG type" column names the **source** column type |
| Marker | **→ ADR** = data-architect decides in ADR 0004. *(verify)* = Spark fact to confirm during build (AC14 unit test or a probe) and correct here if it differs |

### S1. Logical model

No new business entity. Task 4 adds three technical entities, all written per micro-batch:

```
 shop.public.<t> ──► [drop tombstone] ─► [5-byte header ─► writer schema by id ─► decode ─► project to target schema]
   1 Kafka message      ─► [validate S7] ─┬─ ok ──► [flatten row image, cast S5, enrich S8] ──► changes/<t>   (1 row)
                                          └─ fail ─────────────────────────────────────────► quarantine/<t> (1 row)
 changes rows of orders (op c/u/d) ─► watermark 2 min ─► dedup on logical event id ─► 1-min window ─► agg/order_flow_1m
```

| Entity | Path under `LAKE_ROOT` | Grain | Physical key (unique) | Logical key | History rule |
|---|---|---|---|---|---|
| `change_row` | `changes/<table>` (`customers`, `products`, `orders`) | one row per Kafka message with a non-null value that passed S7 | (`kafka_topic`, `kafka_partition`, `kafka_offset`) | logical event id (`cdc_table`, `<pk>`, `cdc_lsn`) (Task 2 E7); business key `<pk>` = `customer_id` / `product_id` / `order_id` | **append-only event log** (bronze precursor). Current state per key is **derived** by the K10 replay rule (latest by `kafka_offset` per PK, drop `d`, from `GEN_START`); no SCD in Task 4 |
| `quarantine_row` | `quarantine/<table>` | one row per Kafka message with a non-null value that failed S7 | (`kafka_topic`, `kafka_partition`, `kafka_offset`) | – | append-only |
| `order_flow_window` | `agg/order_flow_1m` | one row per **closed** 1-minute window of commit time (`cdc_source_ts`) that contains ≥ 1 non-snapshot orders event | `window_start` | `window_start` | append-only; a window is written once, when the watermark passes `window_end`, and is final |

Completeness invariant (AC4): for every CDC topic, `changes/<t>` ∪ `quarantine/<t>` ∪ {tombstones, counted only} = all
offsets from the log start to the end offset, and `changes/<t>` ∩ `quarantine/<t>` = ∅ (every message goes to exactly one
of them). `<table>` in the path = the **last segment of the topic name** (Task 2 E2: no routing SMT, so it equals the PG
table name); it is known even when the value cannot be decoded.

One output dataset per table, not two (block 4 asked): the change row holds the raw envelope (`before`, `after`,
`cdc_source`, `cdc_transaction`, `cdc_op`, envelope times) **and** the typed, enriched image. Reasons: Task 5 bronze needs
the raw part, Task 5 silver needs the typed part from the same micro-batch; one write per batch halves the small-file
problem (R5); the typed columns are reproducible from the raw structs, so nothing is lost by co-locating them.

### S2. Naming (Task 1 M6, Task 2 E2/E9, Task 3 K2 – no new rule, only applications)

| Rule | Applied as |
|---|---|
| Business columns | exactly the PG column names, PG column order |
| Envelope / source metadata | prefix `cdc_` (`cdc_op`, `cdc_source_ts`, `cdc_lsn`, `cdc_tx_id`, `cdc_table`, `cdc_is_snapshot`, `cdc_is_delete`); raw `source` and `transaction` records kept as structs `cdc_source`, `cdc_transaction` with **verbatim** Debezium field names inside (`txId` stays `txId`, like `before`/`after` keep PG names) |
| Kafka coordinates | prefix `kafka_` (Task 2 E9, Task 3 K11): `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_ts`, `kafka_key_schema_id`, `kafka_value_schema_id`, `kafka_key`, `kafka_value` |
| Spark-added technical columns | prefix `ingest_`: `ingest_ts`, `ingest_date`, `ingest_batch_id` |
| Time | `_ts` = `TimestampType` (UTC instant); `_ts_us`/`_ts_ns` = epoch number (`LongType`) in that unit (Task 3 K2); `_date` = `DateType` (UTC); durations with a unit suffix (`_sec`); `_at` not used |
| Booleans | prefix `is_` (after the `cdc_` prefix for metadata: `cdc_is_snapshot`) |
| Money | `<x>_amount` for computed totals, `unit_price` per unit (M6) → aggregate `new_orders_amount`, product delta `unit_price_change` |
| Counters in aggregates | suffix `_cnt` (as gold `agg_daily_sales.orders_cnt` in M8) |
| Paths | `changes/<table>`, `quarantine/<table>` (PG table name, plural), `agg/order_flow_1m` (Task 5 gold name `agg_order_flow_1m`, M6 `agg_<topic>`) |
| Queries / checkpoints | query name = checkpoint dir name: `changes_customers`, `changes_products`, `changes_orders`, `order_flow_1m` (S10) |

Renames against the spec text (F7/F8 proposals → M6 standard): `amount_check_ok` → **`is_amount_ok`**,
`price_change` → **`unit_price_change`**, `new_orders` → **`new_orders_cnt`**, `new_order_revenue` →
**`new_orders_amount`** (not "revenue": M8 defines `revenue_amount` as excluding cancellations), `to_paid` …
`to_cancelled` → **`to_paid_cnt`** … **`to_cancelled_cnt`**, `purged` → **`purged_cnt`**, `events` → **`events_cnt`**.
AC8/AC9 follow (issue I1).

### S3. Common column block (every `changes/<table>`, after the table's business and enrichment columns)

Nullability is a **logical** contract enforced by S7 (Spark reads every file column as nullable anyway); "NN" = never
null in a written row.

| # | Column | Spark type | Null | Source | Exact derivation |
|---|---|---|---|---|---|
| C1 | `cdc_op` | `StringType` | NN | envelope `op` | verbatim; only `r`/`c`/`u`/`d` reach this table (S7) |
| C2 | `cdc_is_snapshot` | `BooleanType` | NN | `source.snapshot` | `coalesce(source.snapshot, 'false') <> 'false'` (`true`/`first`/`last`/`incremental`… ⇒ true) |
| C3 | `cdc_is_delete` | `BooleanType` | NN | `op` | `op = 'd'` |
| C4 | `cdc_source_ts` | `TimestampType` | NN | `source.ts_ms` | `timestamp_millis(source.ts_ms)` – commit time (snapshot read time for `r`). Millisecond source on purpose: AC7/AC9/JFLOW bucket on `source.ts_ms`; the µs value stays in `cdc_source.ts_us` |
| C5 | `cdc_ts` | `TimestampType` | null | envelope `ts_ms` | `timestamp_millis(ts_ms)` – Debezium processing time (null if `ts_ms` null) |
| C6 | `cdc_ts_us` | `LongType` | null | envelope `ts_us` | verbatim (null if absent from the writer schema) |
| C7 | `cdc_ts_ns` | `LongType` | null | envelope `ts_ns` | verbatim |
| C8 | `cdc_lsn` | `LongType` | NN | `source.lsn` | verbatim; null ⇒ quarantine `missing_metadata` (needed for dedup and the Task 5 MERGE guard) |
| C9 | `cdc_tx_id` | `LongType` | null | `source.txId` | verbatim |
| C10 | `cdc_table` | `StringType` | NN | `source.table` | verbatim; must equal the path table, else quarantine `table_mismatch` |
| C11 | `kafka_topic` | `StringType` | NN | Kafka `topic` | verbatim |
| C12 | `kafka_partition` | `IntegerType` | NN | Kafka `partition` | verbatim |
| C13 | `kafka_offset` | `LongType` | NN | Kafka `offset` | verbatim |
| C14 | `kafka_ts` | `TimestampType` | NN | Kafka `timestamp` (CreateTime) | verbatim (the Kafka source already yields a timestamp) |
| C15 | `kafka_key_schema_id` | `IntegerType` | null | key bytes 1–4 | big-endian; null when the key is null, < 5 bytes or byte 0 ≠ 0 (the key is not needed, so a bad key is **not** a quarantine reason) |
| C16 | `kafka_value_schema_id` | `IntegerType` | NN | value bytes 1–4 | big-endian unsigned (ids are < 2³¹ in SR) |
| C17 | `ingest_ts` | `TimestampType` | NN | Spark | the micro-batch processing time: one `current_timestamp()` value per batch (**not** `kafka_ts`; AC10) |
| C18 | `ingest_batch_id` | `LongType` | NN | Spark | `batchId` of the micro-batch; makes a batch re-written after a hard crash identifiable (AC12, MA6) |
| C19 | `before` | `StructType` (row record, S5 "raw" types) | null | envelope `before` | projected to the target schema (F4), union unwrapped; decimals/timestamps stay **strings exactly as in Kafka** |
| C20 | `after` | `StructType` (same) | null | envelope `after` | same |
| C21 | `cdc_source` | `StructType` (14 fields, Debezium order and names, unions unwrapped: `version` string, `connector` string, `name` string, `ts_ms` long, `snapshot` string, `db` string, `sequence` string, `ts_us` long, `ts_ns` long, `schema` string, `table` string, `txId` long, `lsn` long, `xmin` long) | NN | envelope `source` | verbatim (projected to the latest writer schema's `source` record; fields absent in an older writer schema = null) |
| C22 | `cdc_transaction` | `StructType` (`id` string, `total_order` long, `data_collection_order` long) | null | envelope `transaction` | verbatim; always null today (ADR 0002 B6). Kept so the envelope is reconstructable 1:1 |
| C23 | `ingest_date` | `DateType` | NN | Spark | `to_date(ingest_ts)` (UTC). **Partition column** (written last; Spark appends partition columns at the end on read) |

With C1–C22 the original envelope (`before`, `after`, `source`, `transaction`, `op`, `ts_ms`, `ts_us`, `ts_ns`) is fully
reconstructable, which is the F5 "nothing from the envelope is lost" rule. Not kept: the decoded **key** (the PK is inside
`before`/`after`, Task 2 E9) and Kafka headers (always empty, ADR 0003 §10).

### S4. `changes/<table>` – business and enrichment columns (before the common block S3)

Row image: `img = after` for `r`/`c`/`u`, `img = before` for `d` (F5). Business columns = `img.<col>` cast per S5.

**`changes/customers`** (PK `customer_id`)

| # | Column | PG type (source) | Spark type | Null | Derivation |
|---|---|---|---|---|---|
| 1 | `customer_id` | `INTEGER` identity | `IntegerType` | NN | `img.customer_id` |
| 2 | `first_name` | `TEXT` | `StringType` | NN | `img.first_name` – raw PII (Q5 a), never logged |
| 3 | `last_name` | `TEXT` | `StringType` | NN | raw PII |
| 4 | `email` | `TEXT` | `StringType` | NN | raw PII |
| 5 | `city` | `TEXT` NULL | `StringType` | **null** | `img.city`; null stays null (never `""`) |
| 6 | `country` | `TEXT` | `StringType` | NN | verbatim (the E5 `upper()` cleaning is Task 5 silver; Task 4 changes no values) |
| 7 | `is_active` | `BOOLEAN` | `BooleanType` | NN | verbatim |
| 8 | `signup_ts` | `TIMESTAMPTZ` | `TimestampType` | NN | S5 timestamp rule |
| – | *no enrichment* (Q5 a, F7) | | | | then S3 |

**`changes/products`** (PK `product_id`)

| # | Column | PG type | Spark type | Null | Derivation |
|---|---|---|---|---|---|
| 1 | `product_id` | `INTEGER` identity | `IntegerType` | NN | |
| 2 | `sku` | `TEXT` | `StringType` | NN | |
| 3 | `product_name` | `TEXT` | `StringType` | NN | |
| 4 | `category` | `TEXT` | `StringType` | NN | |
| 5 | `unit_price` | `NUMERIC(10,2)` | `DecimalType(10,2)` | NN | S5 decimal rule |
| 6 | `weight_kg` | `NUMERIC(10,3)` | `DecimalType(10,3)` | NN | S5 decimal rule |
| 7 | `stock_qty` | `INTEGER` | `IntegerType` | NN | |
| 8 | `is_available` | `BOOLEAN` | `BooleanType` | NN | |
| 9 | `created_ts` | `TIMESTAMPTZ` | `TimestampType` | NN | S5 timestamp rule |
| 10 | `unit_price_change` | – | `DecimalType(11,2)` | null | S8 |
| – | then S3 | | | | |

**`changes/orders`** (PK `order_id`; FKs `customer_id`, `product_id` kept for the Task 5 star schema, not checked)

| # | Column | PG type | Spark type | Null | Derivation |
|---|---|---|---|---|---|
| 1 | `order_id` | `INTEGER` identity | `IntegerType` | NN | |
| 2 | `customer_id` | `INTEGER` FK | `IntegerType` | NN | |
| 3 | `product_id` | `INTEGER` FK | `IntegerType` | NN | |
| 4 | `quantity` | `INTEGER` | `IntegerType` | NN | |
| 5 | `unit_price` | `NUMERIC(10,2)` | `DecimalType(10,2)` | NN | S5 |
| 6 | `total_amount` | `NUMERIC(10,2)` | `DecimalType(10,2)` | NN | S5 |
| 7 | `status` | `TEXT` | `StringType` | NN | |
| 8 | `payment_method` | `TEXT` | `StringType` | NN | |
| 9 | `is_gift` | `BOOLEAN` | `BooleanType` | NN | |
| 10 | `order_ts` | `TIMESTAMPTZ` | `TimestampType` | NN | S5 |
| 11 | `updated_ts` | `TIMESTAMPTZ` | `TimestampType` | NN | S5 |
| 12 | `prev_status` | – | `StringType` | null | S8 |
| 13 | `status_transition` | – | `StringType` | null | S8 |
| 14 | `status_dwell_sec` | – | `DecimalType(18,6)` | null | S8 |
| 15 | `order_date` | – | `DateType` | NN | S8 |
| 16 | `is_final_status` | – | `BooleanType` | NN | S8 |
| 17 | `is_amount_ok` | – | `BooleanType` | NN | S8 |
| – | then S3 | | | | |

Partitioning: `changes/<table>` and `quarantine/<table>` by `ingest_date` (Task 2 E9). Why `ingest_date` and not the
commit date: an append-only log is pruned and retained by arrival; a late or replayed event never rewrites an old
partition; Task 5 Delta inherits it unchanged. `agg/order_flow_1m` is not partitioned (≤ 1 440 rows/day).

### S5. Type map (the single source of truth for F6; lives as one constant in the job code → MA2)

AVRO string-mode decimals carry no scale, so precision/scale come **from this map**, not from PG metadata (Spark never
connects to PG). Keyed by (`table`, `column`):

| Table | Column | AVRO (writer) | Raw type in `before`/`after` | Target Spark type | Cast rule |
|---|---|---|---|---|---|
| products | `unit_price` | `string` | `StringType` | `DecimalType(10,2)` | decimal rule |
| products | `weight_kg` | `string` | `StringType` | `DecimalType(10,3)` | decimal rule |
| orders | `unit_price`, `total_amount` | `string` | `StringType` | `DecimalType(10,2)` | decimal rule |
| customers | `signup_ts` | `string` (ZonedTimestamp) | `StringType` | `TimestampType` | timestamp rule |
| products | `created_ts` | `string` (ZonedTimestamp) | `StringType` | `TimestampType` | timestamp rule |
| orders | `order_ts`, `updated_ts` | `string` (ZonedTimestamp) | `StringType` | `TimestampType` | timestamp rule |
| all | every other column | `int` / `boolean` / `string` / `["null",string]` | `IntegerType` / `BooleanType` / `StringType` | same | none |

**Decimal rule** for `DecimalType(p,s)`: the string must match `^-?[0-9]{1,p−s}(\.[0-9]{1,s})?$` (for `(10,2)`:
`^-?[0-9]{1,8}(\.[0-9]{1,2})?$`; for `(10,3)`: `^-?[0-9]{1,7}(\.[0-9]{1,3})?$`), then `cast(col AS decimal(p,s))`.
Why a regex first: in non-ANSI mode Spark silently returns null on garbage and on overflow, and silently **rounds** a
value with more fraction digits than `s` (`"19.905"` → `19.91`); in ANSI mode it throws and kills the query. The
pre-check makes the result exact and independent of `spark.sql.ansi.enabled` (no `double` anywhere, ADR 0001 A6).
No match ⇒ quarantine `cast_failed`.

**Timestamp rule:** the string must match `^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z$`
(ZonedTimestamp in UTC, Task 2 E5.1: `…:40Z`, `…:40.5Z`, `…:40.123456Z`, snapshot `…:00.000000Z`), then
`cast(col AS timestamp)` with session time zone `UTC` – **no format pattern** (a pattern like `.SSSSSS` nulls the short
forms, MR3). µs are kept. Why the regex: Spark's cast also accepts date-only strings, a space instead of `T` and
offsets, which would hide a contract break. No match or null after cast ⇒ quarantine `cast_failed`. *(verify in
AC14: the four forms incl. `…:40.000001Z` round-trip through `unix_micros`)*

**Columns not in the map** (a nullable column added by an E8 evolution, or a scratch-topic field): kept with the raw
type from AVRO (`int`/`long`/`boolean`/`string`; a new decimal or timestamp therefore stays `StringType`), flattened
into the table after the last business column, and logged once per query start as
`WARNING unmapped column <table>.<column> kept as <spark type>`. Not quarantined (that would quarantine every new row
and break AC4). Typing it = a map entry + reset of that query (F11). A map entry whose column is **missing** from the
target schema (a dropped column, breaking per E8) ⇒ the job fails at start with a clear message.

**Target schema** (F4): per table, the latest registered version of `<topic>-value` at query start. Each message is
decoded with its own writer schema (by id) and projected by field **name** to the target: fields missing in the writer
⇒ null; a writer field missing in the target (a newer id seen at runtime) must never be dropped silently (F4: decode
on the fly with a refreshed target, or fail fast so the restart picks the new latest – **→ ADR MA2**).

### S6. `quarantine/<table>`

| # | Column | Spark type | Null | Derivation |
|---|---|---|---|---|
| 1 | `kafka_topic` | `StringType` | NN | Kafka |
| 2 | `kafka_partition` | `IntegerType` | NN | Kafka |
| 3 | `kafka_offset` | `LongType` | NN | Kafka |
| 4 | `kafka_ts` | `TimestampType` | NN | Kafka |
| 5 | `kafka_key_schema_id` | `IntegerType` | null | as C15 |
| 6 | `kafka_value_schema_id` | `IntegerType` | null | bytes 1–4 if the value has ≥ 5 bytes and byte 0 = 0, else null |
| 7 | `kafka_key` | `BinaryType` | null | raw key bytes |
| 8 | `kafka_value` | `BinaryType` | NN | raw value bytes, unchanged (allows re-processing after a fix; may contain customer PII – same store class as `changes`, Q5 a) |
| 9 | `quarantine_reason_code` | `StringType` | NN | S7 code |
| 10 | `quarantine_reason` | `StringType` | NN | S7 text (may name a column; never a value) |
| 11 | `cdc_op` | `StringType` | null | envelope `op` if the value decoded |
| 12 | `cdc_lsn` | `LongType` | null | `source.lsn` if decoded |
| 13 | `ingest_ts` | `TimestampType` | NN | as C17 |
| 14 | `ingest_batch_id` | `LongType` | NN | as C18 |
| 15 | `ingest_date` | `DateType` | NN | partition column |

Written by the same query (and checkpoint) as `changes/<table>` (S10), so output, quarantine and offsets move together.
A path that never received a row does not exist; the ACs count a missing path as 0.

### S7. Validation order and quarantine reasons

Checked in this order; the **first** failing check decides the reason. Tombstones (null value) are not a reason: they
are counted (`tombstones=` in S10) and dropped before step 1. Schema Registry **unreachable** is not a reason either
(retry / fail and restart, never quarantine – F4).

| Step | Code | Condition | `quarantine_reason` text (Task 3 K7 wording where it exists) |
|---|---|---|---|
| 1 | `too_short` | value < 5 bytes | `message too short (<n> bytes)` |
| 2 | `magic_byte` | byte 0 ≠ 0 | `magic byte <n> != 0` (AC13: `magic byte 110 != 0` for `not-avro`) |
| 3 | `unknown_schema_id` | SR answers 404 for the id | `unknown schema id <id>` |
| 4 | `avro_decode_error` | decoding with the writer schema fails | `avro decode error (<exception class>)` |
| 5 | `not_envelope` | writer schema is not a record with fields `before`, `after`, `source`, `op` (Task 3 K4.1) | `value is not a Debezium envelope` |
| 6 | `unknown_op` | `op ∉ {r, c, u, d}` (`t`/`m` are not produced, Task 2 B7) | `unknown op <op>` |
| 7 | `op_invariant` | Task 2 E6: `r`/`c` need `before = null` and `after ≠ null`; `u` needs both ≠ null; `d` needs `before ≠ null` and `after = null` | `op invariant: op=<op> before=<null\|set> after=<null\|set>` |
| 8 | `table_mismatch` | `source.table` ≠ last topic segment | `source.table <x> != topic table <y>` |
| 9 | `missing_metadata` | `source.lsn` null (or `source.ts_ms` null) | `missing source.lsn` / `missing source.ts_ms` |
| 10 | `null_in_not_null` | a business column that is NOT NULL in S4 is null in a non-null image (only possible for map/target mismatches) | `null in not-null column <image>.<column>` |
| 11 | `cast_failed` | S5 decimal/timestamp rule fails in **any non-null image** (`after` and, for `u`/`d`, `before` – enrichment reads `before.updated_ts` and `before.unit_price`) | `cast failed: <image>.<column>` |

The order-flow query applies the **same** validation function and silently excludes failing rows (they are already
counted in `quarantine/orders` by `changes_orders`), so both outputs agree on which events exist.

### S8. Enrichment (binding formulas; `b` = `before`, `a` = `after`, both cast per S5)

| Table | Column | Formula | Null when | Why / note |
|---|---|---|---|---|
| orders | `prev_status` | `b.status` | `b` is null (`r`, `c`) | for `d` it equals `status` (the deleted row's last status) – literal F7 |
| orders | `status_transition` | `concat(b.status, '->', a.status)` | not (`op = 'u'` and `b.status <> a.status`) | values today: `NEW->PAID`, `NEW->CANCELLED`, `PAID->SHIPPED`, `PAID->CANCELLED`, `SHIPPED->DELIVERED` (Task 1 lifecycle) |
| orders | `status_dwell_sec` | `cast(unix_micros(a.updated_ts) - unix_micros(b.updated_ts) AS decimal(18,0)) / 1000000`, result cast to `decimal(18,6)` | `status_transition` is null | seconds spent in `prev_status`; exact µs, no float. Negative = upstream clock problem; kept, not quarantined (AC8 checks ≥ 0) |
| orders | `order_date` | `to_date(order_ts)` (session TZ UTC) | never | Task 5 `order_date_key = cast(date_format(order_date,'yyyyMMdd') AS int)` (M8) |
| orders | `is_final_status` | `status IN ('DELIVERED','CANCELLED')` (status of the row image) | never | |
| orders | `is_amount_ok` | `total_amount = cast(quantity AS decimal(10,0)) * unit_price` | never | exact decimal comparison (`decimal(21,2)` product); Task 1 Q6 guarantees it for seed and simulator rows |
| products | `unit_price_change` | `a.unit_price - b.unit_price` (`decimal(11,2)`) | not (`op = 'u'` and `b.unit_price <> a.unit_price`) | a stock-only update or a price change clamped to the same value gives null |
| customers | – | – | – | no business enrichment (Q5 a); masking is Task 5 |
| all | S3 block | – | – | change metadata (F5) |

No joins (stream-stream or stream-static) in Task 4; no value cleaning (e.g. `upper(country)`) – that is silver.

### S9. Order-flow aggregation `agg/order_flow_1m`

**Definition (binding):**
1. Input: valid `orders` change rows (S7 passed) with `cdc_op IN ('c','u','d')` – snapshot `r` excluded (state, not
   flow; Task 2 D6).
2. `withWatermark('cdc_source_ts', '2 minutes')` – event time = commit time.
3. Dedup on the logical event id (`cdc_table`, `order_id`, `cdc_lsn`) **within the watermark** (Spark 3.5
   `dropDuplicatesWithinWatermark`; **→ MA4**). Why 2 minutes is enough: Debezium re-sends after a Connect crash cover at
   most the events since the last offset flush (Connect default 60 s) and carry their **original** `source.ts_ms`, so a
   duplicate's event time is within 2 min of the watermark's max. A duplicate older than the watermark is dropped as
   late by both the dedup and the window operator, so it is never counted twice.
4. `groupBy(window(cdc_source_ts, '1 minute'))` – tumbling, aligned to the epoch minute (= JFLOW's
   `ts_ms // 60000 * 60000`).
5. Output mode **append**: a window is emitted once, after the watermark passes `window_end` (~`window_end` + 2 min +
   ≤ 2 triggers). Snapshot `r` never moves the watermark (filtered in step 1).

| # | Column | Spark type | Null | Formula |
|---|---|---|---|---|
| 1 | `window_start` | `TimestampType` | NN | `window.start` – **key** |
| 2 | `window_end` | `TimestampType` | NN | `window.end` (= start + 1 min) |
| 3 | `new_orders_cnt` | `LongType` | NN | `count_if(cdc_op = 'c')` |
| 4 | `new_orders_amount` | `DecimalType(20,2)` | NN | `coalesce(sum(CASE WHEN cdc_op = 'c' THEN total_amount END), 0)` – exact; `0.00` when no `c` |
| 5 | `to_paid_cnt` | `LongType` | NN | `count_if(status_transition IS NOT NULL AND status = 'PAID')` |
| 6 | `to_shipped_cnt` | `LongType` | NN | same with `SHIPPED` |
| 7 | `to_delivered_cnt` | `LongType` | NN | same with `DELIVERED` |
| 8 | `to_cancelled_cnt` | `LongType` | NN | same with `CANCELLED`. A purge `d` (status `CANCELLED` in `before`) has `status_transition` null, so it **never** counts here (ADR 0001 A7) |
| 9 | `purged_cnt` | `LongType` | NN | `count_if(cdc_op = 'd')` |
| 10 | `events_cnt` | `LongType` | NN | `count(*)` after dedup (`c` + `u` + `d`, incl. a `u` without status change) |
| 11 | `ingest_ts` | `TimestampType` | NN | batch processing time when the window was written |
| 12 | `ingest_batch_id` | `LongType` | NN | `batchId` of that micro-batch |

`events_cnt = new_orders_cnt + Σ to_*_cnt + purged_cnt + (u without status change)`; the last term is 0 with today's
simulator. Windows with no non-`r` event produce no row (same as JFLOW). Known quirk (block 3): a `RESET_DATA` seed
reload appears as a burst of 120 `new_orders_cnt` in one window.

AC9 SELECT list with these names: `unix_millis(window_start), new_orders_cnt, new_orders_amount, to_paid_cnt,
to_shipped_cnt, to_delivered_cnt, to_cancelled_cnt, purged_cnt, events_cnt` (same positions as JFLOW's print).

### S10. Queries, checkpoints and log wording (binding parts in `code`; ACs grep them)

| Query name (= checkpoint dir under `CHECKPOINT_ROOT`) | Reads | Writes |
|---|---|---|
| `changes_customers` | `shop.public.customers` | `changes/customers`, `quarantine/customers` |
| `changes_products` | `shop.public.products` | `changes/products`, `quarantine/products` |
| `changes_orders` | `shop.public.orders` | `changes/orders`, `quarantine/orders`, console sample |
| `order_flow_1m` | `shop.public.orders` (or the decoded orders stream; **→ MA8**) | `agg/order_flow_1m`, console order flow |

Log lines (driver log, after Spark's own logging is set to WARN; never a row value, never a customer column name in a
data context):
- Progress, one per query per non-empty batch, level INFO:
  `progress query=<name> batch=<batch_id> input=<n> written=<n> quarantined=<n> tombstones=<n> duration_ms=<n>`;
  for `order_flow_1m`: `progress query=order_flow_1m batch=<batch_id> input=<n> windows=<n> watermark=<ISO-8601 UTC> duration_ms=<n>`.
  `input` = Kafka rows read in the batch; `duration_ms` = batch duration (listener `triggerExecution` or handler time, **→ ADR**).
- Quarantine, level WARNING, only when > 0: `quarantine query=<name> batch=<batch_id> count=<n> reasons=<code>=<n>[,<code>=<n>…]` (codes only, S7).
- Tombstones, level WARNING, only when > 0: `tombstones query=<name> batch=<batch_id> count=<n>`.
- Unmapped column, WARNING, once per query start: S5 wording.
- Start-up, INFO, once: `start spark=<version> topics=<list or pattern> lake_root=<…> checkpoint_root=<…> format=<…> trigger=<…> starting_offsets=<…>`.
- Console (demo, Q7 a): order-flow columns `window_start, window_end, new_orders_cnt, new_orders_amount, to_*_cnt,
  purged_cnt, events_cnt`; orders sample (≤ 5 rows per batch) columns `order_id, customer_id, product_id, status,
  prev_status, status_transition, status_dwell_sec, total_amount, cdc_op, cdc_source_ts, kafka_offset`. Never
  `customers` rows, never `before`/`after`/`kafka_value`.

### S11. Source-to-target mapping and placement in the lake (Task 4 → Task 5)

#### S11.1 Kafka message → Task 4 outputs (summary; column-level detail in S3–S9)

| Source | Step | Target |
|---|---|---|
| Kafka `topic`/`partition`/`offset`/`timestamp` | verbatim | `kafka_topic`/`kafka_partition`/`kafka_offset`/`kafka_ts` (changes + quarantine) |
| key bytes 1–4 | big-endian int | `kafka_key_schema_id`; key bytes → `kafka_key` (quarantine only) |
| value = null | count, drop | `tombstones=` in the progress line |
| value bytes 0–4 | magic check, schema id | `kafka_value_schema_id`; failure → quarantine (S7 1–3) |
| value bytes 5… | decode with the writer schema by id, project to target schema | envelope → S3/S4; failure → quarantine with `kafka_value` |
| `op` | verbatim / derived | `cdc_op`, `cdc_is_delete` |
| `before`, `after` | union unwrapped, projected | `before`, `after` (raw strings) and the row image `img` → typed business columns (S5) |
| `source` | verbatim struct + selected fields | `cdc_source`; `ts_ms` → `cdc_source_ts`, `lsn` → `cdc_lsn`, `txId` → `cdc_tx_id`, `table` → `cdc_table`, `snapshot` → `cdc_is_snapshot` |
| `ts_ms` / `ts_us` / `ts_ns` | `timestamp_millis` / verbatim | `cdc_ts` / `cdc_ts_us` / `cdc_ts_ns` |
| `transaction` | verbatim | `cdc_transaction` |
| `before`/`after` of orders, products | S8 | enrichment columns |
| valid orders rows (`c`/`u`/`d`) | S9 | `agg/order_flow_1m` |
| micro-batch | `current_timestamp()`, `batchId` | `ingest_ts`, `ingest_date`, `ingest_batch_id` |

#### S11.2 Placement: Task 4 path → Task 5 layer (Task 5 changes root, format, the path map, and adds MERGE + gold)

| Task 4 (`LAKE_ROOT=/data/lake`, Parquet) | Task 5 (`s3a://lake`, Delta) | Layer reason | History rule |
|---|---|---|---|
| `changes/<table>` | `bronze/<table>` – **same schema, same partitioning**, written by the same query | raw, append-only, auditable: keeps `cdc_op`, `before` (status history, purged orders), Kafka coordinates, schema ids (Task 2 E9). The typed/enriched columns ride along so silver/gold can read one table | append-only event log |
| `quarantine/<table>` | `bronze/quarantine/<table>` | raw bytes of rejected messages belong to the raw layer; not under `_…` (Spark hides paths starting with `_`) | append-only |
| *(new in Task 5)* | `silver/<table>` | current state per PK = MERGE from the **same** micro-batch: latest row per PK in the batch by `kafka_offset`; `WHEN MATCHED AND s.cdc_lsn > t.cdc_lsn` → `d`: DELETE, else UPDATE; `WHEN NOT MATCHED AND s.cdc_op <> 'd'` → INSERT. Columns: business columns (S4 1–11/1–9/1–8) + state enrichment `order_date`, `is_final_status` + `cdc_op`, `cdc_lsn`, `cdc_source_ts`, `kafka_offset`, `ingest_ts`. Drop change-only columns (`prev_status`, `status_transition`, `status_dwell_sec`, `is_amount_ok`, `unit_price_change`), raw structs, `kafka_*` except offset. Cleaning (`upper(country)`) and PII masking (D7/A7) here or in gold – Task 5 ADR. Caveat (Task 2 E7): `r` rows carry the snapshot LSN – test the guard | **SCD1** (overwrite per key, delete applied) |
| *(new in Task 5)* | `gold/dim_customer`, `gold/dim_product`, `gold/dim_date` | from silver, M8 (keys `customer_key` = `customer_id`, `product_key` = `product_id`, `date_key` int `yyyyMMdd`), as in `reference/spark-minio-starschema-lab.md` | SCD1 / static |
| *(new in Task 5)* | `gold/fact_orders` | MERGE on `order_id` from the orders change rows with `cdc_op <> 'd'` (purge **ignored**, A7); `order_date_key` from `order_date`; measures `quantity`, `unit_price`, `total_amount`, `revenue_amount` | accumulating snapshot |
| *(new in Task 5, optional M8)* | `gold/fact_order_status_change` | rows with `status_transition IS NOT NULL`: key (`order_id`, `cdc_lsn`), `from_status = prev_status`, `to_status = status`, `change_ts = cdc_source_ts`, `status_dwell_sec` | append-only |
| `agg/order_flow_1m` | `gold/agg_order_flow_1m` | business aggregate (M6 `agg_<topic>`); same schema | append-only (closed windows) |

Rule for F10: the job holds **one** map `logical output → relative path` (`changes/<t>`, `quarantine/<t>`,
`agg/order_flow_1m`) next to root and format; Task 5 edits that map, `LAKE_ROOT` and the format, and adds the silver
MERGE and gold writes to the same `foreachBatch` handler. Source, decoding, validation, unwrap, cast, enrichment and
aggregation code stay unchanged (**→ MA5**).

### S12. Schema evolution (AVRO, SR `BACKWARD`, Task 2 E8) – what each change does to the Task 4 outputs

| Upstream change | Task 4 behaviour | Output action |
|---|---|---|
| none (`RESET_DATA` with same CSVs) | same schema ids | none; two key generations in the log (AC7 replays from `GEN_START`) |
| add a **nullable** column (the only in-place change) | new value schema id; older messages decode with their own id, projected → null in the new field (F4, AC13); new field kept with its raw AVRO type + `unmapped column` WARNING until S5 gets an entry | Parquet: the new column appears only in new files → readers need `mergeSchema` or `make spark-reset` (issue I3); Delta in Task 5: `mergeSchema` on write. Typing it (S5 entry) = reset of that query |
| new NOT NULL column, drop/rename column, decimal precision/scale change, `decimal.handling.mode`/`time.precision.mode` change, `topic.prefix` change | breaking (E8) | full downstream reset: `make spark-reset` (output + checkpoints together) after the upstream reset; S5 updated first. A dropped mapped column fails the job at start (S5) |
| `int → long` promotion | AVRO-safe; projection to the latest schema widens | business column type changes → treat as reset |
| Debezium adds optional envelope/`source` fields | projected into `cdc_source` only if in the target schema | additive; reset only if the new field must appear |
| Task 4 output change (new column, type, partitioning) | – | reset the affected query: delete its output path(s) **and** its checkpoint (F11) |

Safe for downstream readers of the Task 4 outputs: adding a nullable column at the end, adding a new output path.
Everything else in S3–S9 is a contract change and needs a reset plus a spec update.

### S13. Model risks

| # | Risk | Mitigation |
|---|---|---|
| SR1 | Silent decimal rounding/overflow or lenient timestamp parsing hides a contract break | S5 regex pre-checks, quarantine `cast_failed`; AC6/AC7/AC14 |
| SR2 | A re-run batch after a hard crash duplicates change rows and closed windows (Parquet via `foreachBatch` is at-least-once) | `ingest_batch_id` + Kafka coordinates make duplicates removable; idempotent per-batch write **→ MA6**; Delta `txnVersion` in Task 5 |
| SR3 | Dedup state too short for a long Connect outage | re-sends carry the original commit time; only the last ≤ 60 s are re-sent (S9 step 3); late duplicates are dropped as late by both operators |
| SR4 | Unmapped decimal/timestamp columns after an E8 change stay strings | WARNING + documented reset (S5, S12) |
| SR5 | Customer PII in the output volume and in `kafka_value` of quarantine | accepted (Q5 a): same class as Kafka; never in logs (S10); masking in Task 5 |
| SR6 | `cdc_source_ts` at ms resolution: two events in the same ms of the same key | ordering never uses it (offset order + LSN, K10/E7); windows only |

### Issues for the analyst (approved blocks not changed)

| # | Severity | Where | Issue | Proposal | Owner |
|---|---|---|---|---|---|
| I1 | low | F7, F8, AC8, AC9, block 2 example | Names violate M6 (booleans `is_`, money `_amount`, counters `_cnt`): `amount_check_ok`, `price_change`, `new_orders`, `new_order_revenue` ("revenue" means "excl. cancellations" in M8), `to_*`, `purged`, `events` | Adopt S2 names. AC8: `WHERE is_amount_ok = false`. AC9 SELECT: `unix_millis(window_start), new_orders_cnt, new_orders_amount, to_paid_cnt, to_shipped_cnt, to_delivered_cnt, to_cancelled_cnt, purged_cnt, events_cnt` (JFLOW unchanged, positional). Mechanical – orchestrator may apply (RESOLVED 2026-11-26 by analyst: F7, F8, block 2 example, AC8, AC9 and the JFLOW counter names use the S2 names) | analyst / orchestrator |
| I2 | medium | AC22 | `grep -cE 'first_name\|last_name'` tests **column names**, not personal data. Names legitimately appear in Spark plans, schema dumps and exception traces (e.g. a `changes_customers` failure), so AC22 can fail without any leak – and passes if a value leaks | Keep the `@example.com` grep; replace the second grep with a value check: take 5 `last_name` values from PG (`SELECT last_name FROM customers LIMIT 5`) and grep the Spark logs for each → `0` (RESOLVED 2026-11-26 by analyst: AC22 keeps the `@example.com` grep and greps 5 distinct PG `last_name` values as whole words, expected `<name> 0` ×5) | analyst |
| I3 | low | AC13, runbook | After an E8 column add, Parquet files with and without the column coexist; the `SQL` helper reads without `mergeSchema`, so the new column may be invisible (Spark takes the schema from one file) | add `--conf spark.sql.parquet.mergeSchema=true` to the `SQL` helper, or state in the runbook that an E8 change on Parquet = `make spark-reset` (AC13 is unaffected: fresh path) | data-architect (ADR 0004) |
| I4 | medium | AC13 | The scratch-topic records are not specified. The change-row model needs a Debezium envelope with `source.table` = the last topic segment, and a table in the S5 type map; Task 3-style `{"id":…}` records would all go to quarantine as `not_envelope` | Specify: topic `t4test.public.orders`; v1 = copy of the live `shop.public.orders-value` schema; v2 = v1 + `["null","string"]` field `note` (default null) in `Value`; records with `source.table="orders"`, `op="c"`, valid strings. Expected: 3 rows in `changes/orders` of the test root, `note` null/null/value (`StringType`), one `WARNING unmapped column orders.note kept as string`, 1 quarantine row `magic_byte` / `magic byte 110 != 0`, `tombstones=1` (RESOLVED 2026-11-26 by analyst: AC13 now specifies topic, v1/v2 schemas, the concrete envelope and row values per offset, run command and expected rows/log lines; the data-engineer implements `infra/t4_ac13.sh`) | analyst + data-engineer |
| I5 | info | F5 | Model adds columns beyond F5: `cdc_ts_us`, `cdc_ts_ns`, `cdc_source`, `cdc_transaction` (envelope reconstructable 1:1), `kafka_key_schema_id` (K11 candidate), `ingest_batch_id` (AC12), `ingest_date` (partition) | none – additive |  – |
| I6 | info | AC12 | With a `foreachBatch` Parquet writer a re-run batch re-writes its closed windows, so "AC9 identical" after a hard kill holds only with an idempotent write (MA6) or with readers deduplicating on `window_start` | ADR 0004 states which; AC12 already allows this | data-architect |

### Decisions for the data-architect (→ ADR 0004)

| # | Topic | Modeler requirement |
|---|---|---|
| MA1 | Query topology | 4 queries with the S10 names, one checkpoint each (`CHECKPOINT_ROOT/<query>`); quarantine written by the `changes_<t>` query of its table |
| MA2 | Decoding + target schema | per-id writer schema, projection by name to the latest `<topic>-value` at start (S5); behaviour on a new id at runtime (refresh vs. fail fast), never a silent drop; S5 map as one constant |
| MA3 | Cast safety | S5 regex-then-cast; pin `spark.sql.session.timeZone=UTC`; results must not depend on `spark.sql.ansi.enabled` |
| MA4 | Dedup + window | `withWatermark` → `dropDuplicatesWithinWatermark` → `groupBy(window)` append; *(verify)* that Spark 3.5 accepts this operator chain in append mode, else an equivalent (e.g. `dropDuplicates` with the event-time column in the key) |
| MA5 | Writer | one `foreachBatch` handler with the logical-output → relative-path map, root and format in one place (S11.2) |
| MA6 | Idempotency | per-batch idempotent writes keyed by `ingest_batch_id` (e.g. deterministic file names / overwrite of that batch's files) or documented at-least-once (AC12) |
| MA7 | Parquet | partition `changes`/`quarantine` by `ingest_date`; `spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS` (µs, interoperable with Delta later) |
| MA8 | Order-flow source | read the orders topic again with the same decode/validate functions, or reuse the decoded stream; output must equal S9 either way |

---

## 5. Acceptance and operations

### Assumptions for the commands
- Service name **`spark`** (one long-running service, Q2 option a), named volume mounted at `/data`, `LAKE_ROOT=/data/lake`,
  `CHECKPOINT_ROOT=/data/checkpoints`, Parquet output (Q1 a), column names, query names and log wording as in `## Data model` (S2–S10). If the ADR or
  the model renames anything, the commands follow (same rule as Task 3).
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
    c = w[s]; c["events_cnt"] += 1
    if e["op"] == "c": c["new_orders_cnt"] += 1; rev[s] += Decimal(e["after"]["total_amount"])
    elif e["op"] == "d": c["purged_cnt"] += 1
    elif e["op"] == "u" and e["before"]["status"] != e["after"]["status"]: c["to_" + e["after"]["status"].lower() + "_cnt"] += 1
for s in sorted(w):
    c = w[s]; print(s, c["new_orders_cnt"], rev[s], c["to_paid_cnt"], c["to_shipped_cnt"], c["to_delivered_cnt"], c["to_cancelled_cnt"], c["purged_cnt"], c["events_cnt"])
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
| AC8 | **Enrichment** | `SQL "SELECT status_transition, count(*), min(status_dwell_sec) FROM $(P changes/orders) WHERE cdc_op = 'u' GROUP BY 1 ORDER BY 1"`; `SQL "SELECT count(*) FROM $(P changes/orders) WHERE is_amount_ok = false"`; `SQL "SELECT count(*) FROM $(P changes/orders) WHERE cdc_op = 'd' AND status <> 'CANCELLED'"` | only `NEW->CANCELLED`, `NEW->PAID`, `PAID->CANCELLED`, `PAID->SHIPPED`, `SHIPPED->DELIVERED` (Task 1 lifecycle), no `NULL` row (every simulator orders `u` changes the status), every `min(status_dwell_sec) ≥ 0`; `0`; `0` (a purge row carries the `before` image, which is always CANCELLED) |
| AC9 | **Aggregation = reference** (closed windows) | with the simulator running: `T0=$(date -u +%s%3N)`; wait 6 min; `T1=$(( $(date -u +%s%3N) - 180000 ))` (only windows the 2-min watermark has closed); `SQL "SELECT unix_millis(window_start), new_orders_cnt, new_orders_amount, to_paid_cnt, to_shipped_cnt, to_delivered_cnt, to_cancelled_cnt, purged_cnt, events_cnt FROM $(P agg/order_flow_1m) WHERE window_start >= timestamp_millis($(( (T0/60000+1)*60000 ))) AND window_end <= timestamp_millis($T1) ORDER BY 1"`; `CONSUME \| JFLOW $(( (T0/60000+1)*60000 )) $T1` | ≥ 2 windows; the two outputs are **identical** line by line after normalising whitespace (same windows, counts; revenue equal as decimal numbers, e.g. `0` = `0.00`); each window appears **once** in the Spark output (closed windows are final, append mode) |
| AC10 | **End-to-end freshness** (PG commit → row in the Spark output) | `T0=$(date -u +%s%3N)`; wait 3 min; `SQL "SELECT percentile_approx(unix_millis(ingest_ts) - unix_millis(cdc_source_ts), 0.95), count(*) FROM $(P changes/orders) WHERE cdc_source_ts >= timestamp_millis($T0) AND cdc_op <> 'r'"` | `count` ≥ 20 (otherwise wait longer) and p95 ≤ 30000 ms (trigger 10 s + batch time). `ingest_ts` must be the batch processing time, not the Kafka timestamp |
| AC11 | **Graceful restart resumes from the checkpoint** | `docker compose stop spark` (record the exit code: `docker inspect -f '{{.State.ExitCode}}' $(docker compose ps -aq spark)`); wait 60 s (simulator keeps writing); `T=$(date -u +%Y-%m-%dT%H:%M:%SZ)`; `docker compose start spark`; wait until healthy + 60 s; AC4 checks (with simulator stopped afterwards); `docker compose logs --no-log-prefix --since "$T" spark \| grep -m3 -E 'progress query=changes_orders'`; AC9 on a window that spans the downtime | stop < `stop_grace_period`, no SIGKILL; after the start the first `changes_orders` batch has input > 0 (the 60 s backlog) and the batch ids continue from before (not restarted at 0); AC4: 0 gaps, **0 duplicates**; AC9 windows spanning the downtime identical to the reference (no double counting) |
| AC12 | **Hard crash: no data loss** | `docker compose kill -s KILL spark`; wait until it is restarted by the policy or `docker compose start spark`; wait healthy + 60 s; AC4 checks | 0 gaps on every table; duplicates by `kafka_offset` allowed **only** for the offsets of the batch that was in flight (at-least-once, ≤ one batch per query) unless ADR 0004 chooses an idempotent write, then 0; the aggregation shows no window counted twice (AC9 identical) – if this cannot be guaranteed for Parquet in Task 4, the ADR says so and Task 5 (Delta) must close it |
| AC13 | **Schema evolution and bad messages on a scratch topic** (shop topics untouched; Q10; modeler issue I4, S5/S7/S12) | script `infra/t4_ac13.sh` (like Task 3 `t3_ac14.sh`, self-cleaning), steps in this order: **1.** `KCLI kafka-topics.sh --create --topic t4test.public.orders --partitions 1 --replication-factor 1` (the last segment `orders` selects the `orders` entry of the S5 type map and must equal `source.table`, S7 step 8). **2.** Schemas: **v1** = an exact copy of the live `shop.public.orders-value` schema (`curl -s localhost:8081/subjects/shop.public.orders-value/versions/latest/schema`); **v2** = v1 with one extra field appended at the end of the `Value` record: `{"name":"note","type":["null","string"],"default":null}` (BACKWARD-compatible). **3.** Produce, without a key, with `kafka-avro-console-producer` as a one-shot container from the SR image (`docker compose run --rm --no-deps -T --entrypoint kafka-avro-console-producer schema-registry --bootstrap-server kafka:29092 --topic t4test.public.orders --property schema.registry.url=http://schema-registry:8081 --property value.schema=<v1 or v2>`; records in AVRO-JSON encoding, unions tagged) – offsets 0–1 with v1, offset 2 with v2, each a valid Debezium `c` envelope: `op="c"`, `before=null`, `ts_ms`=now, `transaction=null`, `source` with every required field of the copied schema filled (`table="orders"`, `schema="public"`, `db="shop"`, `snapshot="false"`, `lsn` = 1 / 2 / 3, `ts_ms`=now, `txId` = 1 / 2 / 3, other strings any non-empty value), `after` = a valid orders row: `order_id` 1 / 2 / 3, `customer_id` 1, `product_id` 1, `quantity` 2, `unit_price "10.00"`, `total_amount "20.00"`, `status "NEW"`, `payment_method "card"`, `is_gift false`, `order_ts`/`updated_ts` `"2026-11-26T10:00:00Z"` / `"2026-11-26T10:00:00.5Z"` / `"2026-11-26T10:00:00.123456Z"`, and on offset 2 `note "x"`. **4.** With `kafka-console-producer.sh` (`--property parse.key=true --property key.separator=\| --property null.marker=NULL`): line `k0\|not-avro` (offset 3, raw text value) then `k1\|NULL` (offset 4, tombstone). **5.** One-shot run of the job against the scratch topic and a fresh root: `docker compose run --rm --no-deps -T -e SPARK_TOPICS=t4test.public.orders -e LAKE_ROOT=/data/t4test/lake -e CHECKPOINT_ROOT=/data/t4test/cp -e SPARK_TRIGGER=availableNow spark > /tmp/t4-ac13.log 2>&1; echo rc=$?` (env names final in ADR 0004). **6.** `SQL "SELECT kafka_offset, order_id, note, typeof(note), kafka_value_schema_id, cdc_op, is_amount_ok FROM parquet.\`/data/t4test/lake/changes/orders\` ORDER BY 1"`; `SQL "SELECT kafka_offset, quarantine_reason_code, quarantine_reason FROM parquet.\`/data/t4test/lake/quarantine/orders\`"`; `grep -E 'unmapped column\|tombstones' /tmp/t4-ac13.log`. **7.** Cleanup: `KCLI kafka-topics.sh --delete --topic t4test.public.orders`; `curl -s -X DELETE localhost:8081/subjects/t4test.public.orders-value` then the same with `?permanent=true`; remove `/data/t4test` via a one-shot `spark` container | `rc=0`; **3 change rows**, offsets 0, 1, 2 → `order_id` 1, 2, 3, `note` = `NULL`, `NULL`, `x`, `typeof(note)` = `string`, `kafka_value_schema_id` = A, A, B with **A ≠ B** (never hard-coded ids), `cdc_op` = `c`, `is_amount_ok` = `true` (all three timestamp forms parsed – no `cast_failed`); **1 quarantine row**: offset 3, `magic_byte`, `magic byte 110 != 0`; log: exactly one `WARNING unmapped column orders.note kept as string` and the tombstone counted once (`tombstones=1` in the progress line or `tombstones query=changes_orders batch=<n> count=1`); no change row and no quarantine row for offset 4; after cleanup `make topics` and `make subjects` show no `t4test` entry and `/data/t4test` does not exist. Note (modeler I3): the fresh path means no Parquet `mergeSchema` issue here |
| AC14 | **Unit tests** (offline, no broker, no SR) | `make spark-test` (runs inside the Spark image, local SparkSession) | all pass; cover at least: header parse (magic, big-endian id, too short), decode with two writer schema ids into one target schema, union/null handling (`city`), decimal cast incl. failure → quarantine, timestamps `…:40Z` / `…:40.5Z` / `…:40.123456Z` / `…:40.000001Z`, op → row image (`d` uses `before`), op invariant violation → quarantine, enrichment formulas, order-flow aggregation incl. dedup on (table, key, lsn) and exclusion of `r` |
| AC15 | **Clean start without manual steps** | `docker compose down -v && docker compose up -d --build`; wait ≤ 5 min; AC1, AC3; `SQL "SELECT count(*) FROM $(P changes/orders)"` | all services healthy; Spark started before (or while) Connect created the topics and picked them up without a restart; orders change rows ≥ the snapshot count (121 on a clean start, Task 2 AC7); nothing typed by hand; no internet access needed at **container start** if jars are baked (F1) |
| AC16 | **Config only from env; fail fast** | `docker compose run --rm --no-deps -T -e KAFKA_BOOTSTRAP_SERVERS= spark; echo rc=$?`; `git grep -nE 'kafka:29092\|localhost:9092\|schema-registry:8081\|/data/lake' -- 'spark/app/*.py'` | `rc=2` and one line naming the missing variable; the grep finds nothing in job code (addresses and paths only in compose / README / tests) |
| AC17 | **Resources** | during `make test`: `docker stats --no-stream`; afterwards `docker inspect -f '{{.Name}} {{.State.OOMKilled}}' $(docker compose ps -aq)`; sum of all container peaks | `spark` has an explicit `mem_limit` (ADR) and peak < 90 % of it; no `OOMKilled=true`; whole stack peak ≤ 6 GB (leaves room for MinIO in Task 5 within the 6–8 GB budget) |
| AC18 | **Compose conventions, no new exposure** | `docker compose config` (spark section); `docker compose ps --format '{{.Name}} {{.Ports}}'`; `docker inspect -f '{{json .HostConfig.LogConfig}}' $(docker compose ps -q spark)` | `restart: unless-stopped`, network `platform`, healthcheck, `depends_on` kafka + schema-registry `service_healthy`, named volume for output + checkpoints, no `container_name`, only `127.0.0.1:4040` published, any bind mount with `:z`; log rotation `max-size`/`max-file` |
| AC19 | **`make test` covers Task 4** | `make test` | Task 2 and Task 3 lines unchanged and PASS; new lines `PASS T4-AC3`, `T4-AC4`, `T4-AC5`, `T4-AC6`, `T4-AC8`, `T4-AC10`, `T4-AC17` (at least); `SMOKE TEST: ALL PASS`, exit 0 |
| AC20 | **Kafka + Schema Registry restart: Spark continues** | `docker compose restart kafka schema-registry`; wait healthy + 90 s; `docker compose ps spark`; `docker inspect -f '{{.RestartCount}}' $(docker compose ps -q spark)`; AC4 checks (simulator stopped afterwards) | `spark` `(healthy)` (recovered by Kafka client retries or by one job restart – documented which); `RestartCount` ≤ 1; 0 gaps; 0 quarantine rows |
| AC21 | **Reset procedure** | `make spark-reset`; wait healthy + 2 min; AC4, AC7 | output and checkpoints of every Task 4 query were deleted together (log shows the queries starting without a checkpoint, from `earliest`); AC4 and AC7 pass again on the rebuilt output |
| AC22 | **No customer PII in Spark logs** (Q5 a) | `docker compose logs spark \| grep -c '@example.com'`; value check with 5 real surnames from the source: `docker compose logs --no-log-prefix spark > /tmp/t4-spark.log`; `echo "SELECT DISTINCT last_name FROM customers ORDER BY 1 LIMIT 5" \| PSQL \| while read -r n; do printf '%s %s\n' "$n" "$(grep -cwF -- "$n" /tmp/t4-spark.log)"; done` | `0`; five lines `<last_name> 0` (no surname value appears in the logs; column **names** such as `last_name` may legitimately appear in plans or schema dumps and are not checked – modeler issue I2). Console shows orders samples, the order flow and progress lines only (S10) |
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
- [x] `## Data model` section filled by data-modeler (S1–S13, issues I1–I6, MA1–MA8)
- [x] ADR 0004 for Task 4 decisions by data-architect (`docs/adr/0004-task-4-spark-structured-streaming.md`, APPROVED)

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

---

## Addendum after ADR 0004 (orchestrator, 2026-11-26, Design approved)

These architect notes are not blocking. Where they conflict with an earlier line of this spec, they take precedence:
- **S10:** a fifth query, `order_flow_1m_console` (update mode, console only, Q7 a), with its own checkpoint. For both order-flow queries `input=` counts change rows read from `changes/orders`, not Kafka rows (ADR 0004 MA8).
- **S7 reason texts:** step 4 (`avro_decode_error`) is `avro decode error (malformed)`. Step 3 (`unknown_schema_id`) has a second text, `schema id <id> not registered under <subject>`, next to `unknown schema id <id>`. *(Corrected 2026-11-27 by the data-architect: this line said "step 2" by mistake; step 2 stays `magic byte <n> != 0`.)*
- `LAKE_ROOT` and `CHECKPOINT_ROOT` are **required** env variables, with no defaults in code (AC16). MA4 is verified in Spark 3.5.9, so drop its "(verify)" marker.
- **AC9:** a window is final about 2.5–2.75 min after it ends. If the check is flaky with `T1 = now − 180 s`, use `now − 240 s`. When run after AC12 (hard kill), read the output with `SELECT DISTINCT` (at-least-once, ADR 0004 MA6).
- **I3:** after a column is added upstream, run `make spark-reset` or read once with `mergeSchema=true` (runbook).
