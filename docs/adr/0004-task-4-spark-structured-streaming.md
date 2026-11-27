# ADR 0004: Task 4 – Spark Structured Streaming on one `local[2]` node (Spark 3.5.9, baked jars, `from_avro` per schema id)

- Status: accepted (pending Head of Data approval after Design)
- Date: 2026-11-26
- Task: 4
- Author: data-architect (agent), approved by: <human>

## Verdict

**APPROVED.** The spec (`docs/specs/task-4.md`: blocks 1–5, F1–F15, AC1–AC23, N1–N7, Q1–Q10 = (a)) and the data model
(S1–S13, MA1–MA8) fit the platform. Task 4 adds one service (`spark`) and one named volume, reads only what Tasks 2–3
publish, and changes nothing in Tasks 1–3 (F15). Build may start. All eight modeler decisions MA1–MA8 and the issues I3
and I6 are ruled in section 11. Nothing **blocking** has to go back to the `analyst` or the `data-modeler`. Section 13
lists five non-blocking notes, with an owner for each (one AC9 timing recommendation for the analyst, who is editing the
Acceptance section in parallel; four additive model notes for the modeler).

Before writing this ADR I checked every version against Docker Hub, Maven Central (`.sha1` + own SHA-256) and the Spark
docs. I also ran the decisive Spark behaviours as offline probes in the pinned image (section 12). Four points in the
design rest on probe results rather than on the docs: MA4, the `from_avro` reader schema, PERMISSIVE mode and batch-time
determinism.

| # | Topic | Section |
|---|---|---|
| 1 | Image, Java, Python, jars, how the jars get in | 1 |
| 2 | Topology: one `spark` service in `local[2]` (Q2) | 2 |
| 3 | Serialization: header, writer schema per id, target schema, SR client, new ids, SR outage | 3 |
| 4 | Queries, sources, sink, checkpoints, output layout | 4 |
| 5 | Delivery guarantees: idempotency, graceful stop, hard kill (MA6, I6) | 5 |
| 6 | Process model, signals, exit codes, healthcheck | 6 |
| 7 | Memory, cores, Spark configuration | 7 |
| 8 | Environment variables (F13 final names) | 8 |
| 9 | Compose service, volume, Makefile, operations | 9 |
| 10 | File ownership for Build (data-engineer ∥ devops-engineer) | 10 |
| 11 | Rulings MA1–MA8, I3, I6 | 11 |
| 12 | Probe results | 12 |
| 13 | Notes for other roles (non-blocking) | 13 |

## Context

Task 4 (`docs/TASKS.md`): a Spark container in compose, a Spark job that reads AVRO (or JSON) from Kafka, and a basic
transformation. CLAUDE.md asks for more: Structured Streaming that reads the CDC topics, strips the 5-byte Confluent
header, decodes with the schema from Schema Registry, unwraps the Debezium envelope in Spark (ADR 0002: no SMT) and
transforms the result (types, enrichment, aggregation). It also requires one checkpoint per query, a Spark 3.5.x / Scala
2.12 jar set with matching versions, the official `spark:3.5.x-python3` image, no bitnami, no `:latest`, and a Spark UI
that is not on 8081.

Constraints:
- Head of Data (2026-11-26): Q1–Q10 = (a). Q1: Parquet + console on a named volume behind one writer; Delta/MinIO is
  Task 5. Q2: one `spark` service in local mode. Q4: quarantine. Q5: raw PII in outputs, never in logs. Q6: `earliest`
  + `failOnDataLoss=true`. Q7: console with order flow in update mode, 5 sample orders rows and progress lines. Q8:
  accept the image's Python and record the exception here.
- Event contract (Task 2 E1–E10, Task 3 MR6). Today each topic has one value schema id (`orders-value` → id 6, probe),
  and E8 can add a second id in the same topic.
- Laptop budget 6–8 GB in total. Measured stack before Spark is about 1.6–1.8 GB, and MinIO comes in Task 5 (N4, AC17).
- Lecturer's lab (`reference/kafka-spark-tutorial.md`): `spark:3.5.1-python3`, master + worker + spark-submit app,
  `--packages spark-sql-kafka-0-10_2.12:3.5.1`, JSON `from_json`, console + Parquet sink with a checkpoint in a named
  volume. We keep its **shape** (official image, Kafka source, console + checkpointed Parquet, named volume) and
  deviate where our stack needs it (sections 1–3).

## Options

### O1. Image line, Java, Spark patch
1. **`spark:3.5.9-scala2.12-java17-python3-ubuntu` – chosen.** It is the newest 3.5.x with an official image
   (pushed 2026-11-20, amd64 + arm64). Java 17 is the newest LTS that Spark 3.5 supports. Delta 3.2.x (Task 5) and
   Hadoop 3.3.4 run on 17. The image already contains Hadoop 3.3.4 client jars, Avro 1.11.5, py4j 0.10.9.7 and `tini`.
2. `…-java11-python3-ubuntu` (same patch). Works, but Java 11 is older and the newer GC/container ergonomics of 17
   help a 2 GB cgroup. Rejected.
3. **Spark 3.5.10.** It was released on 2026-11-22 (spark.apache.org news) and its jars are on Maven Central, but
   Docker Hub has **no** official 3.5.10 image yet (tag search = 0 results). The jars must equal the image's Spark
   version (R1), so 3.5.10 is not possible today. Upgrade path: see Consequences.

### O2. How the connector jars get into the container
1. **Baked at build time from a checksummed lock file (`spark/jars.lock`), like `connect/jars.lock` – chosen.** Pros:
   a restart and a clean start never need the internet (AC15, R2). The jar set is exact: 5 jars, each with its
   SHA-256 verified against the Maven `.sha1`. There is no Ivy cache volume, and the image is identical on every
   machine. It also keeps old duplicates off the classpath. `kafka-clients` 3.4.1 declares runtime deps
   `zstd-jni 1.5.2-1`, `snappy-java 1.1.8.4`, `lz4-java 1.8.0` and `slf4j-api 1.7.36`. `--packages` would download
   these **next to** the newer copies the image already ships (`zstd-jni-1.5.5-4`, `snappy-java-1.1.10.5`,
   `lz4-java-1.8.0`, `slf4j-api-2.0.7`), so two versions of each would be on the classpath. Cons: a version bump
   means editing the lock file (the procedure is documented in the lock header).
2. **`--packages` at start + an Ivy cache named volume (lab style).** Pros: a one-line config. Cons: the first start
   and every start after `down -v` need Maven Central, there is no checksum pin, and duplicate transitive jars end
   up on the classpath (see above). It also adds startup latency to AC15.

### O3. Topology (Q2) – see section 2
1. **One `spark` service, the driver runs `local[2]` – chosen.**
2. Lab layout: `spark-master` + `spark-worker` (+ a submit/driver container). Rejected (section 2).

### O4. Decoding and the Schema Registry client
1. **JVM-native `from_avro(payload, <writer schema of id k>, {"mode": "PERMISSIVE", "avroSchema": <target>})`, one
   branch per schema id known at query start, combined with `coalesce(when(id = k, …))`. The SR client is Python
   stdlib on the driver – chosen.** Pros: decoding runs inside Spark's codegen and the plan is fully streaming (needed
   for the stateful order flow). Avro's own writer→reader resolution does the projection to the target schema (F4).
   This was probed: a v1 row read with a v2 target gives `note = null` (section 12, P1). No third-party Python
   package, no Python UDF workers, and no extra JVM jars. Cons: the id set is fixed when the plan is built, so a new
   id needs a plan rebuild (O5).
2. **A Python UDF with `fastavro` and a per-id SR fetch (the Task 3 decoder).** Pros: handles any id dynamically.
   Cons: `pip install` into the Spark image (Python 3.10, a new pin), Python worker processes (memory) and row-wise
   serialization. The output type still has to be declared statically, so new fields still need a restart. Rejected.
3. **A JVM Schema Registry client / ABRiS** (`kafka-schema-registry-client` or `za.co.absa:abris`). Pros: native
   Confluent support. Cons: 10+ extra jars (Jackson/Guava/Avro version clashes with Spark's own), a third-party
   Scala library tied to specific Spark versions, and it cannot be called directly from PySpark. Rejected; the REST
   calls we need are three stable GETs.

### O5. A schema id that appears at runtime (MA2)
1. **Fail fast and rebuild the plan on restart – chosen.** If the id is registered under this topic's subject, the
   batch handler raises **before writing anything**. The driver exits 1, Docker restarts it, and the start-up reads
   all versions again, so the new id becomes a decode branch and the target becomes the new latest version. An id
   that SR does not know (404) is quarantined. No silent drop, no crash loop (the new id is known after one restart),
   and the plan stays static. Cost: one job restart (about 40–60 s) per schema evolution, which is rare (E8).
2. Refresh on the fly in `foreachBatch` (rebuild the decode expression per batch). Pros: no restart. Cons: decoding
   would have to move out of the streaming plan into the handler, so the stateful order flow could not share it. The
   output schema would also change mid-query. Rejected.

### O6. Source of the order-flow query (MA8)
1. **Chain it on the `changes/orders` output: a streaming Parquet file source with an explicit schema – chosen.**
   Pros: decoding, validation and the new-id rule live in exactly **one** query (`changes_orders`). The order flow can
   only ever see S7-valid rows (S7 "same validation" holds by construction), and Kafka is read once per topic. The S5 `unmapped column` WARNING is therefore logged exactly once per
   table, as AC13 expects; a second decoding query would log it twice.
   Duplicate files from a hard-killed `changes_orders` batch carry the same `cdc_lsn` and are removed by the S9 dedup.
   In Task 5 this becomes the canonical bronze → gold Delta stream. Probed: a source directory that is empty at start
   picks up later `ingest_date=` partitions (P5). Cons: about 10 s more latency on the aggregate (section 13, N-A1);
   the source path must exist at start (the job creates it, P4); and `changes_orders` and the order-flow queries must
   be reset together.
2. Read `shop.public.orders` again with the same decode function. Cons: a new schema id would be **silently
   excluded** from the aggregate until `changes_orders` fails, because the two queries race. Making the order flow
   `raise_error` on unknown ids instead would crash-loop on a bogus id. Rejected.

### O7. Sink idempotency (MA6, I6)
1. **Documented at-least-once, limited to the one batch in flight, with byte-identical duplicates. Graceful stop
   drains, so it produces 0 duplicates – chosen.** `ingest_ts` comes from `current_timestamp()` in the streaming plan,
   which Spark binds to `batchTimestampMs` from the offset WAL. A re-run of batch N therefore produces exactly the
   same rows (probed, P6). Readers deduplicate with `DISTINCT` or by physical key. Exactly-once writes are explicitly
   out of scope for Task 4 (spec, "Out of scope"). Task 5 closes the gap with Delta `txnAppId`/`txnVersion`.
2. Partition by `ingest_batch_id` with dynamic partition overwrite. Pros: idempotent. Cons: about 26 000 directories
   per day, a column order and partitioning that differ from the S3/S11 contract, and slow partition discovery for
   `SQL`. Rejected.
3. Stage plus deterministic rename (`part-<batchId>.parquet`) via the Hadoop FS API. Pros: idempotent. Cons: a custom
   commit protocol (about 30 lines of py4j FS code) for a guarantee that the spec scoped out and that Task 5 replaces.
   Rejected (kept as the fallback if the Head of Data wants 0 duplicates after a hard kill in Task 4).

### O8. Healthcheck
1. **A heartbeat file per query, touched by a Python `StreamingQueryListener` (`onQueryProgress` + `onQueryIdle`),
   checked by a small Python script – chosen.** It fails when **any** query stops progressing, which is what F12
   asks for. It follows the same pattern as the simulator and consumer and needs no extra tool.
2. Spark UI REST. Rejected: in 3.5 it exposes no Structured Streaming query status (only jobs, stages and SQL), so it
   proves only that the driver is alive.

## Decision

### 1. Image, Java, Python, jars

| Item | Decision |
|---|---|
| Base image | `FROM spark:3.5.9-scala2.12-java17-python3-ubuntu` (index digest `sha256:8901b8427694267ed719f27aa1498815dbd3573efb3cde447246fbff29d07272`, amd64 + arm64). Ubuntu 22.04.5, OpenJDK 17.0.21.1, Scala 2.12.18, Hadoop client 3.3.4, Avro 1.11.5, py4j 0.10.9.7, default user `spark` (uid 185), `/usr/bin/tini` present |
| Spark version | **3.5.9** everywhere: image, the two Spark connector jars and the token provider. AC1 compares them |
| Jars baked (exactly 5) into `/opt/spark/jars/` | `spark-sql-kafka-0-10_2.12-3.5.9.jar`, `spark-token-provider-kafka-0-10_2.12-3.5.9.jar`, `spark-avro_2.12-3.5.9.jar`, `kafka-clients-3.4.1.jar`, `commons-pool2-2.11.1.jar`. SHA-256 values are in "Verified versions". This is the complete compile/runtime closure **minus** what the image already has: `spark-tags`, `xz-1.9` (spark-avro), `hadoop-client-runtime-3.3.4` (token provider), and `zstd-jni`/`lz4-java`/`snappy-java`/`slf4j-api` (newer copies in the image). `kafka-clients` 3.4.1 is the version that `spark-sql-kafka-0-10_2.12:3.5.9` declares (pom) and talks to broker 3.7.2 (Kafka clients/brokers are bidirectionally compatible since 0.10.2; the Spark docs require brokers ≥ 0.11 for AdminClient offset fetching) |
| Jar delivery | O2.1. `spark/jars.lock` (format of `connect/jars.lock`: `<sha256>  <url>`, comments allowed). A multi-stage `curlimages/curl:8.23.0` fetch stage downloads, runs `sha256sum -c`, checks the count is 5, and checks that `org/apache/spark/sql/kafka010/KafkaSourceProvider.class` and `org/apache/spark/sql/avro/AvroDataToCatalyst.class` are present. Then `COPY --from=fetch … /opt/spark/jars/`. No `--packages`, no `--jars`, no Ivy |
| Python | **3.10.12** (Ubuntu 22.04 `python3`; verified with `python3 --version` in the image). **Exception to the CLAUDE.md 3.11 convention, Spark job only (Q8 = a).** Rules: the code under `spark/` must run on 3.10. No `datetime.UTC` (use `timezone.utc`), no `tomllib`, no `typing.Self`, no `except*`/`ExceptionGroup`. Type hints in the `X | None` style are fine on 3.10. The 3.11 convention stays for all other services. PySpark 3.5 supports Python ≥ 3.8 |
| Python packages | **None.** No `pip install` in the Spark image and no `requirements.txt`. Only stdlib + the bundled `pyspark`. Tests are `unittest` and build Confluent frames with Spark's own `to_avro` + a 5-byte header (no `fastavro`) |
| `PYTHONPATH` | `/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark-app`. The image's `python3` cannot import `pyspark` without it (verified) |
| Task 5 versions (noted now, **not installed in Task 4**) | `io.delta:delta-spark_2.12:3.2.1` + `io.delta:delta-storage:3.2.1` (latest 3.2.x; Delta compatibility table: 3.2.x ↔ Spark 3.5.x; built against Spark 3.5.3, `provided`; its `antlr4-runtime 4.9.3` is already in the image). `org.apache.hadoop:hadoop-aws:3.3.4` (= the image's `hadoop-client-api-3.3.4`). `com.amazonaws:aws-java-sdk-bundle:1.12.262` (= `aws-java-sdk.version` in `hadoop-project-3.3.4.pom`). The Task 5 ADR adds them to `spark/jars.lock` with checksums. Delta 3.3.x also supports Spark 3.5, but the CLAUDE.md baseline says 3.2.x; the Task 5 architect may revisit |

### 2. Topology (Q2): one `spark` service running `local[2]`

**This matches the course architecture diagram, which shows "Spark single node".** One container (`spark`) runs one
driver JVM in local mode (`local[2]`). The driver and executor are the same JVM, with 2 task slots. The lab's
`spark-master` + `spark-worker` (+ `spark-submit` app) topology was **deliberately rejected**, for these reasons:

1. **RAM.** A master (≈ 0.5 GB), a worker daemon (≈ 0.3 GB) plus an executor JVM, and a separate driver container add
   about 1–1.5 GB over a single local JVM. The stack must stay ≤ 6 GB peak **before** MinIO arrives in Task 5 (AC17,
   N4). Local mode fits in one 2 GB limit (section 7).
2. **Moving parts.** A cluster adds three containers, master/worker registration, driver↔executor networking
   (`spark.driver.host`, block-manager ports) and startup ordering. Each of these is a Task 6 reliability risk
   (restart order, healthchecks) with no business value here.
3. **No benefit at our load.** About 60 events/min on 3 single-partition topics fit easily in 2 local task slots. A
   batch takes about 1–2 s per 10 s trigger. A cluster only helps when the data or the parallelism exceeds one machine.
4. **Python consistency.** In cluster mode the driver and every executor must run the same Python minor version
   (R11). Local mode has a single interpreter.
5. **Portability is kept.** The same code runs on a cluster by changing only the master (`SPARK_MASTER=spark://…`,
   or `--master` with `spark-submit`). Nothing in the job assumes local mode. Paths are URIs (`LAKE_ROOT`), and Task 5
   moves them to `s3a://`, which every executor could reach.

"Spark container added to docker-compose.yml" (course guide) is met. The demo shows the Spark UI on
`127.0.0.1:4040` with the Structured Streaming tab (all queries, rates, batch durations).

### 3. Serialization (MA2, MA3)

**Wire format (F3, S7 steps 1–2, in the streaming plan).** For a non-null value `v`:
- `length(v) < 5` → `too_short`.
- `substring(v,1,1) <> X'00'` → `magic_byte`. The reason text uses the unsigned byte value, e.g. `magic byte 110 != 0`.
- Schema id = bytes 2–5 big-endian, unsigned → `kafka_value_schema_id`. For example
  `cast(conv(hex(substring(v,2,4)),16,10) as int)`; ids are < 2³¹.
- Payload = `substring(v, 6)`.
- The key gets the same header parse, only for `kafka_key_schema_id` (C15). A bad key is never a quarantine reason.
- Tombstones (`v IS NULL`) are counted and filtered out before step 1.

**Start-up: schemas per table (Python stdlib `urllib.request` on the driver, 5 s timeout).** For each configured
topic `t` and subject `s = <t>-value`:
1. `GET /subjects/{s}/versions` → `[1, 2, …]`.
2. `GET /subjects/{s}/versions/{v}` → `id`, `schema` for each version. The **known ids** of `t` are these ids.
3. **Target schema** = the schema of the highest version (S5 "latest at query start").
4. Classify each known id's writer schema. If it is not a record with fields `before`, `after`, `source` and `op`, the
   id gets **no** decode branch and its rows get `not_envelope` (S7 step 5). This is decided when the plan is built,
   so schema resolution never runs against a non-envelope.
5. Log the S5 `WARNING unmapped column …` once for every target `before`/`after` field that is not in the type map. A
   type-map column missing from the target fails the start (exit 1, clear message).

If the subject does not exist yet (clean start: the connector has not produced its first record), the job **waits**.
It polls every 5 s and logs `WARNING waiting for schema registry subject <s>` every 30 s. A wait is healthy (section
6). Queries start only when every configured subject exists. This is how AC15 works without a restart: the subject
appears with the first record, so the topic exists by then.

**Decoding (in the streaming plan, `spark/app` decode function shared by all `changes_<t>` queries).**
```
env = coalesce( when(id = k1, from_avro(payload, writer_k1, {"mode":"PERMISSIVE","avroSchema": target})),
                when(id = k2, from_avro(payload, writer_k2, {"mode":"PERMISSIVE","avroSchema": target})), … )
```
- Each message is decoded with **its own** writer schema and resolved by Avro to the **one** target schema (F4).
  Fields missing in an older writer get their default (`null`). Probed (P1).
- **Decode failure:** `PERMISSIVE` mode returns an **all-null struct** for a corrupt payload in 3.5.9. That is not
  `NULL`, contrary to the docs' wording "processed as null result" (P1). The binding detection is therefore
  `env IS NULL OR env.op IS NULL` (`op` is a non-null string in every Debezium envelope) → `avro_decode_error`, with
  the fixed reason text `avro decode error (malformed)` (PERMISSIVE exposes no exception class; see 11/MA2).
  `FAILFAST` (the default) is forbidden: one bad message would fail the query and crash-loop the job.
- An id that is not among the known ids → provisional reason `unknown_schema_id`, resolved in the batch handler (next
  item).
- Unions come out as plain nullable Spark fields (no wrapper structs). `city` null stays null.

**A schema id unknown at runtime (MA2 = O5.1, fail fast; never a silent drop).** In the `changes_<t>` `foreachBatch`
handler, **before any write**, collect the distinct provisional-unknown ids (a tiny driver-side `collect`). For each,
call `GET /schemas/ids/{id}/versions`:
- **404** → final quarantine `unknown_schema_id`, text `unknown schema id <id>` (S7 step 3). Not cached, so a later
  registration is still seen.
- **200 and the list contains subject `<t>-value`** → raise `NewSchemaVersion` (log `ERROR new schema id <id> for
  <subject>, restarting to rebuild the decoder`). The batch is not committed, the driver exits 1 (section 6), Docker
  restarts it, and the start-up picks the id up as a known id and the new latest as the target. The batch is then
  re-read. Nothing is lost.
- **200 but under another subject only** (impossible with TopicNameStrategy, ADR 0002) → quarantine
  `unknown_schema_id`, text `schema id <id> not registered under <subject>`. This also prevents a restart loop.

**Schema Registry outage.**
- At start-up: retry forever with backoff 1, 2, 4, 8, 16, 30, 30 … s. Log one WARNING per attempt
  (`schema registry unreachable (<reason>), retry in <s> s`) and touch the start-up heartbeat.
- At runtime: SR is **not** on the hot path. Schemas live in the plan, so an SR restart (AC20) has no effect unless an
  unknown id arrives during the outage. In that case: up to 5 attempts (1, 2, 4, 8, 16 s ≈ 31 s), then raise → exit
  1 → restart → start-up wait.
- An outage is **never** a quarantine reason and never skips a message (F4, S7).

**Casts (MA3).** The S5 regex-then-cast rules apply as written. `spark.sql.session.timeZone=UTC` is pinned in code,
and `spark.sql.ansi.enabled=false` is set explicitly. The regex pre-check makes results independent of ANSI, but
pinning the value keeps plans identical across environments. `-Duser.timezone=UTC` is set on the JVM (section 7).

**Envelope unwrap** happens in Spark (ADR 0002). Change rows keep `cdc_op`, raw `before`/`after`, `cdc_source` and
`cdc_transaction` (bronze auditability, S3).

### 4. Queries, sources, sink, checkpoints, output layout (MA1, MA5, MA7, MA8)

| Query name (= checkpoint dir) | Source | Mode | Writes (via one `foreachBatch` writer) |
|---|---|---|---|
| `changes_customers` | Kafka `subscribePattern` `^shop\.public\.customers$` | append | `changes/customers`, `quarantine/customers` |
| `changes_products` | Kafka `^shop\.public\.products$` | append | `changes/products`, `quarantine/products` |
| `changes_orders` | Kafka `^shop\.public\.orders$` | append | `changes/orders`, `quarantine/orders`, console orders sample (≤ `SPARK_CONSOLE_ROWS`) |
| `order_flow_1m` | **Parquet file stream on `LAKE_ROOT/changes/orders`** (explicit schema, O6) | append | `agg/order_flow_1m` + console closed windows |
| `order_flow_1m_console` | same file stream | **update** | console only (live open windows, Q7 a); nothing persisted |

- **Kafka source options** (all queries reading Kafka):

  | Option | Value |
  |---|---|
  | `kafka.bootstrap.servers` | `$KAFKA_BOOTSTRAP_SERVERS` |
  | `subscribePattern` | `^` + regex-escaped topic + `$`, one topic per query |
  | `startingOffsets` | `$SPARK_STARTING_OFFSETS` (default `earliest`; only used without a checkpoint, Q6) |
  | `failOnDataLoss` | `true` |
  | `maxOffsetsPerTrigger` | `$SPARK_MAX_OFFSETS_PER_TRIGGER` (default `20000`) |
  | `fetchOffset.numRetries` | `10` |
  | `fetchOffset.retryIntervalMs` | `3000` |
  | `includeHeaders` | `false` |

  Notes:
  - `subscribePattern` (not `subscribe`) tolerates a topic that does not exist yet. "Newly discovered partitions
    during a query will start at earliest" (Spark docs).
  - `maxOffsetsPerTrigger` bounds the first batch after a long outage (7 days ≈ 600 k messages) so it cannot blow
    the heap.
  - The two `fetchOffset` values give about 30 s of tolerance for a broker restart (AC20), instead of the default
    3 × 10 ms.
  - Spark never commits group offsets and never creates topics.
  - Heartbeat and internal topics are never matched.
- **Topics:** `SPARK_TOPICS` is an explicit comma list (default: the 3 CDC topics). Table name = last topic segment
  (S1). The order-flow queries exist only if a topic with the last segment `orders` is configured (AC13's scratch
  topic `t4test.public.orders` qualifies).
- **Order-flow file source (MA8):**
  - Path: `LAKE_ROOT/changes/orders`. The job `mkdirs` it before starting the queries, because a missing path is
    `PATH_NOT_FOUND` (P4).
  - The explicit schema has only the columns S9 needs: `order_id`, `status`, `status_transition`, `total_amount`,
    `cdc_op`, `cdc_table`, `cdc_lsn`, `cdc_source_ts` **and the partition column `ingest_date`** (mandatory: without
    it the query dies on the first partition directory that appears while it runs; amendment A2, section 14).
  - The plan follows S9 exactly: `cdc_op IN ('c','u','d')`, then `withWatermark('cdc_source_ts', $SPARK_WATERMARK)`,
    then `dropDuplicatesWithinWatermark(['cdc_table','order_id','cdc_lsn'])`, then
    `groupBy(window('cdc_source_ts', $SPARK_WINDOW))`.
  - `ingest_ts` is added **in the streaming plan** after the aggregation (section 5).
  - The progress line's `input=` for these queries = change rows read (not Kafka rows).
- **Writer (MA5):** one module holds `LAKE_ROOT`, the format (`SPARK_OUTPUT_FORMAT`, only `parquet` is valid in Task
  4) and the map `logical output → relative path` (`changes/<t>`, `quarantine/<t>`, `agg/order_flow_1m`). Every
  persisted write goes through one function. The handler:
  1. `persist()`s the batch DataFrame.
  2. Runs the unknown-id check (section 3).
  3. Writes quarantine, then changes, each `coalesce(1)` (one file per output per batch; all rows of a batch share
     one `ingest_date`) and `mode("append")`, with `partitionBy("ingest_date")` for `changes`/`quarantine`.
  4. Prints the console sample.
  5. Logs the S10 lines and `unpersist()`s.

  Task 5 swaps the format to Delta, `LAKE_ROOT` to `s3a://lake` and the path map to `bronze/…`, and adds the silver
  MERGE + gold in the same handler (S11.2).
- **Parquet (MA7):** `spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS` (in code), default snappy compression.
  `changes`/`quarantine` are partitioned by `ingest_date`; `agg` is not partitioned.
- **Checkpoints:** `CHECKPOINT_ROOT/<query name>`, one per query, never shared. A checkpoint is bound to its query's
  plan, and `spark.sql.shuffle.partitions` is frozen into it on the first batch. Changing the output schema/format,
  the window/watermark, or the shuffle partitions = reset (F11).
- **Reset coupling (new, binding for the runbook):** `order_flow_1m` and `order_flow_1m_console` read the **files** of
  `changes/orders`. Resetting `changes_orders` without also resetting both order-flow queries would leave their file
  source logs pointing at deleted files. Rule: the unit of reset is **all Task 4 queries + all outputs** (`make
  spark-reset`). Partial resets are not supported in Task 4.
- **Volume layout** (named volume `spark_data` mounted at `/data`, owned by uid 185):
  ```
  /data/lake/changes/{customers,products,orders}/ingest_date=YYYY-MM-DD/part-*.snappy.parquet
  /data/lake/quarantine/<table>/ingest_date=YYYY-MM-DD/…      (exists only after the first quarantined row)
  /data/lake/agg/order_flow_1m/part-*.snappy.parquet
  /data/checkpoints/{changes_customers,changes_products,changes_orders,order_flow_1m,order_flow_1m_console}/
  /data/t4test/…                                               (AC13 only, deleted by the test)
  ```
  The Dockerfile must `mkdir -p /data && chown 185:185 /data`. Docker copies the image directory's ownership into a
  new empty named volume. Without this the volume is root-owned and the job (uid 185) cannot write.

### 5. Delivery guarantees (MA6, I6)

- **Graceful stop (`docker compose stop spark`, AC11): 0 duplicates.**
  1. SIGTERM sets a flag.
  2. The main loop (`awaitAnyTermination(timeout=2)` in a loop) waits for each query, up to 30 s, until
     `query.status["isTriggerActive"]` is false.
  3. Then `query.stop()` in this order: order-flow queries first, then `changes_*`.
  4. Then `spark.stop()`, exit 0.

  `spark.sql.streaming.stopTimeout=30000` bounds a stuck stop. `stop_grace_period: 60s`. A trigger that starts in the
  few ms between the check and `stop()` is interrupted before its commit and re-runs identically (next item), so the
  remaining risk is a byte-identical duplicate. This risk is not zero.
- **Hard kill (AC12): at-least-once, bounded.** Only the batch in flight per query can be written twice: written, but
  not yet in `commits/`. The re-run reads the same offsets (offset WAL), uses the same `ingest_ts` (Spark replaces
  `current_timestamp()` with the WAL's `batchTimestampMs`; probed, P6) and the same `ingest_batch_id`. The duplicate
  rows are therefore **byte-identical** and removable with `SELECT DISTINCT *` or by (`kafka_topic`,
  `kafka_partition`, `kafka_offset`).
  - Builders **must** add `ingest_ts` in the streaming plan (before `foreachBatch`), never inside the handler.
    Inside the handler it would be wall-clock time and the duplicate would differ.
  - Leftover `_temporary/` directories from a killed write are hidden from readers (leading `_`).
- **Aggregation after a hard kill (I6):** the re-run batch emits the same closed windows again, as identical rows
  (same state version, same input files, same `ingest_ts`/`ingest_batch_id`). So `agg/order_flow_1m` can contain a
  window **twice, with identical values, never with different counts**. Readers (and AC9 after an AC12 run) use
  `SELECT DISTINCT` or deduplicate on `window_start`.
- **Double counting through the chain is impossible.** A duplicate `changes/orders` file has the same `cdc_lsn`, so
  `dropDuplicatesWithinWatermark` drops it within the watermark; beyond the watermark it is dropped as late.
- **Task 5** closes the last gap with Delta's idempotent `foreachBatch` writes (`txnAppId = <query name>`,
  `txnVersion = batchId`).
- AC12's wording ("if this cannot be guaranteed for Parquet in Task 4, the ADR says so") is answered by this section.

### 6. Process model, signals, exit codes, healthcheck

- **PID 1 = `tini`, then `python3 -m app`.** The Dockerfile sets `ENTRYPOINT ["/usr/bin/tini", "--"]` and
  `CMD ["python3", "-m", "app"]`, with `WORKDIR /opt/spark-app`. The **Python driver** starts the JVM itself (PySpark
  `launch_gateway` → `spark-submit pyspark-shell`). The launcher still reads `$SPARK_HOME/conf/spark-defaults.conf`
  and `SPARK_DRIVER_MEMORY`.
  - Why not `spark-submit app.py` as PID 1 (lab style): the JVM would be the parent. SIGTERM would run Spark's
    shutdown hook and kill the SparkContext under the Python driver, so a draining stop (section 5) would be
    impossible.
  - Why `tini` without `-g`: it reaps zombies and forwards SIGTERM to Python only. The gateway JVM exits by itself
    when Python closes its stdin.
- **Master:** set in code from `SPARK_MASTER` (default `local[2]`).
- **Exit codes:**

  | Code | When |
  |---|---|
  | `0` | graceful stop (SIGTERM/SIGINT), or all queries finished in `availableNow` mode |
  | `1` | any query terminated with an exception (log ERROR with the query name and the exception class; stop the others, then exit), `NewSchemaVersion`, an SR runtime outage beyond its retries, a start-up type-map/target mismatch, or a JVM OOM (`-XX:+ExitOnOutOfMemoryError`) |
  | `2` | configuration error: a required variable is missing or invalid; one line names it (AC16) |

  Docker's `unless-stopped` restarts after 1 and 2. A configuration error therefore restart-loops visibly, as in the
  other services.
- **`availableNow` mode (AC13, N7):**
  1. Run the `changes_*` queries and wait for them to terminate.
  2. Then `order_flow_1m`. The console query is skipped.
  3. Exit 0.

  The compose service fixes `SPARK_TRIGGER=processingTime`, so `.env` cannot turn the service into a one-shot loop.
- **Healthcheck (O8.1):**
  - At start the job writes `/tmp/spark-health/expected` (the query names). A `StreamingQueryListener` touches
    `/tmp/spark-health/<query>` in `onQueryProgress` **and** `onQueryIdle`. Both exist in PySpark 3.5.9 (P3). An idle
    event comes every `spark.sql.streaming.noDataProgressEventInterval` (10 s default).
  - During the start-up SR wait, the main thread touches `/tmp/spark-health/starting` every ≤ 5 s.
  - `spark/app/healthcheck.py` (stdlib) exits 0 if `starting` is younger than 60 s, **or** if every expected query
    file is younger than 60 s. Otherwise it exits 1.
  - Compose settings: `test: ["CMD", "python3", "/opt/spark-app/app/healthcheck.py"]`, `interval: 15s`,
    `timeout: 5s`, `retries: 4`, `start_period: 120s`.
  - A query that dies makes the driver exit (exit 1), so "unhealthy" catches only a **hung** driver or query.
- **Logging:**
  - Python `logging` to stderr, format `%(asctime)s %(levelname)s %(message)s`, ISO UTC (as in the consumer). The S10
    wording is binding. Level from `SPARK_LOG_LEVEL`.
  - Spark/JVM logging goes to stderr at WARN via `spark/conf/log4j2.properties`, with
    `org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider` set to ERROR (it logs a WARN per
    state partition on every restart; P2 output).
  - Code also calls `sparkContext.setLogLevel("WARN")`.
  - No row values in any log line (AC22). Console output = orders sample + order flow only.

### 7. Memory, cores, Spark configuration

| Setting | Value | Where | Why |
|---|---|---|---|
| `mem_limit` | `2g` | compose | N4 |
| Driver heap | `SPARK_DRIVER_MEMORY=1g` at design; **768m allowed** after build (amendment A3) | compose env (read by Spark's launcher; **not** in `spark-defaults.conf`, because there it would win over the env and `-e SPARK_DRIVER_MEMORY=512m` overrides in one-shot runs would stop working) | local mode: driver = executor |
| JVM options | `spark.driver.extraJavaOptions=-Duser.timezone=UTC -XX:+ExitOnOutOfMemoryError -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=256m` (+ `-XX:ReservedCodeCacheSize=128m` allowed after build, A3) | `spark/conf/spark-defaults.conf` | caps the JVM's tracked memory pools. **The design's "worst case ≈ 1.7 GB" was wrong:** it left out untracked native memory (glibc malloc arenas), which build measured at ≈ 470 MB over ≈ 308 threads, for a peak of 1975 MiB = 96.5 % of 2g. See the next row and A3 |
| `MALLOC_ARENA_MAX` | `2` (**mandatory**, added after build, A3) | process environment of the service and of every one-shot run of the image (devops chooses Dockerfile `ENV` or compose; the Dockerfile reaches `make spark-sql`/`spark-test`/AC13 too) | glibc creates up to 8 × cores malloc arenas, and with ~300 JVM threads they hold hundreds of MB that no `-XX` flag bounds. A/B test in build: −300 to −400 MB |
| Cores | `local[2]` (`SPARK_MASTER`) | code default | 5 small queries; batches ≈ 1–2 s per 10 s trigger |
| `spark.sql.shuffle.partitions` | `2` | code (frozen into the checkpoint) | the default 200 would create 200 state-store partitions per stateful operator (×2 operators ×2 queries), i.e. thousands of tiny state files per batch |
| `spark.sql.adaptive.enabled` | `false` | code | not supported for streaming anyway; avoids a WARN per query start (P2) |
| `spark.sql.session.timeZone` / `spark.sql.ansi.enabled` / `spark.sql.parquet.outputTimestampType` | `UTC` / `false` / `TIMESTAMP_MICROS` | code (MA3, MA7) | the same session config in the job and in `make spark-test` |
| `spark.sql.streaming.stopTimeout` | `30000` | code | bounds a stuck `stop()` (section 5) |
| UI | `spark.ui.port=4040`, `spark.ui.retainedJobs=200`, `spark.ui.retainedStages=200`, `spark.ui.retainedTasks=2000`, `spark.sql.ui.retainedExecutions=50`, `spark.sql.streaming.ui.retainedQueries=20`, `spark.sql.streaming.ui.retainedProgressUpdates=100` | `spark-defaults.conf` | a long-running streaming driver otherwise accumulates UI state (about 8 600 batches/day × 5 queries) until the heap is full |
| `spark.security.credentials.kafka.enabled` | `false` | `spark-defaults.conf` | PLAINTEXT Kafka, no delegation tokens; skips the token-provider probe |
| App name | `mini-data-platform-cdc-stream` | code | AC2 |

**Memory acceptance (A3):** AC17's measured `spark` peak during `make test` must be < 90 % of `mem_limit` (< 1843 MiB) with
the settings above. The 2g limit is **not** raised: the stack budget (≤ 6 GB before MinIO) is the constraint. If the peak
is still ≥ 90 % after `MALLOC_ARENA_MAX=2`, apply `SPARK_DRIVER_MEMORY=768m` and `ReservedCodeCacheSize=128m` (both
are accepted now and can be applied directly). If it is still over after that, it comes back to the architect.

State store: the default HDFS-backed provider, kept in memory. The dedup state ≈ watermark (2 min) × 60 events/min,
and the window state is a handful of windows. RocksDB is not needed.

### 8. Environment variables (F13 – final names)

| Variable | Required | Default (code) | Valid values / note |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | yes | – | `host:port[,…]`; compose: `kafka:29092` |
| `SCHEMA_REGISTRY_URL` | yes | – | `http(s)://host:port`, trailing `/` stripped; compose: `http://schema-registry:8081` |
| `LAKE_ROOT` | **yes** | – | path/URI; compose: `/data/lake`. Required (not optional as F13 suggested) because AC16 forbids `/data/lake` in job code |
| `CHECKPOINT_ROOT` | **yes** | – | compose: `/data/checkpoints`; same reason |
| `SPARK_TOPICS` | no | `shop.public.customers,shop.public.products,shop.public.orders` | comma list, ≥ 1 topic, last segments unique |
| `SPARK_OUTPUT_FORMAT` | no | `parquet` | `parquet` (Task 5 adds `delta`) |
| `SPARK_TRIGGER` | no | `processingTime` | `processingTime` \| `availableNow`; **fixed** to `processingTime` for the compose service |
| `SPARK_TRIGGER_INTERVAL_SEC` | no | `10` | integer ≥ 1 |
| `SPARK_STARTING_OFFSETS` | no | `earliest` | `earliest` \| `latest` |
| `SPARK_MAX_OFFSETS_PER_TRIGGER` | no | `20000` | integer ≥ 1 |
| `SPARK_WINDOW` / `SPARK_WATERMARK` | no | `1 minute` / `2 minutes` | Spark interval strings; a change = reset |
| `SPARK_CONSOLE_ROWS` | no | `5` | integer ≥ 0 (0 = no orders sample) |
| `SPARK_MASTER` | no | `local[2]` | any Spark master URL |
| `SPARK_LOG_LEVEL` | no | `INFO` | `DEBUG` \| `INFO` \| `WARNING` \| `ERROR` (job logger only; not `LOG_LEVEL`, which `.env` shares with the consumer) |
| `SPARK_DRIVER_MEMORY` | no | Spark default `1g` | read by Spark's launcher, not by our code; compose sets `768m` (A3; `1g` at design) |
| `SPARK_UI_HOST_PORT` | – | compose `4040` | compose interpolation only |

Empty string = unset (same rule as the simulator and consumer). Invalid → exit 2 with one line naming the variable.
No secrets in Task 4.

### 9. Compose service, volume, Makefile, operations

```yaml
  spark:
    <<: *service-defaults                       # restart: unless-stopped, network platform
    build:
      context: ./spark
    depends_on:
      kafka:           {condition: service_healthy}
      schema-registry: {condition: service_healthy}   # not connect: the job waits for the subjects itself (AC15)
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:29092
      SCHEMA_REGISTRY_URL: http://schema-registry:8081
      LAKE_ROOT: /data/lake
      CHECKPOINT_ROOT: /data/checkpoints
      SPARK_TRIGGER: processingTime             # fixed: availableNow + restart policy would loop
      SPARK_DRIVER_MEMORY: 768m                 # A3 (was 1g at design)
      SPARK_TOPICS: ${SPARK_TOPICS:-}
      SPARK_TRIGGER_INTERVAL_SEC: ${SPARK_TRIGGER_INTERVAL_SEC:-}
      SPARK_CONSOLE_ROWS: ${SPARK_CONSOLE_ROWS:-}
      SPARK_LOG_LEVEL: ${SPARK_LOG_LEVEL:-}
    volumes:
      - spark_data:/data
    ports:
      - "127.0.0.1:${SPARK_UI_HOST_PORT:-4040}:4040"
    mem_limit: 2g
    healthcheck:
      test: ["CMD", "python3", "/opt/spark-app/app/healthcheck.py"]
      interval: 15s
      timeout: 5s
      retries: 4
      start_period: 120s
    stop_grace_period: 60s
    logging:
      driver: json-file
      options: {max-size: "10m", max-file: "3"}
```
- The top-level `volumes:` gets `spark_data:` with a comment ("Spark outputs + checkpoints; removed only by `down -v` or
  `make spark-reset`").
- No bind mount, no `container_name`. Only 4040 is published, on loopback.
- `SPARK_WINDOW`, `SPARK_WATERMARK`, `SPARK_STARTING_OFFSETS` and `SPARK_MAX_OFFSETS_PER_TRIGGER` are deliberately not
  passed from `.env`. They change checkpoint semantics and belong in `compose run -e` test runs only.
- **Makefile** (devops):

  | Target | Does |
  |---|---|
  | `spark-logs` | `$(COMPOSE) logs -f spark` |
  | `spark-test` | `$(COMPOSE) run --rm --no-deps -T -e SPARK_DRIVER_MEMORY=512m --entrypoint python3 spark -m unittest discover -s tests -t . -v` (run from WORKDIR `/opt/spark-app`) |
  | `spark-sql` | `Q="…"` runs the spec's `SQL` helper command (one-shot `--entrypoint /opt/spark/bin/spark-sql`, `local[1]`, 512m, UI off, UTC); without `Q`, an interactive `spark-sql` shell in the same one-shot form. Never `exec` into the running job (R12) |
  | `spark-reset` | `$(COMPOSE) stop spark`, then `$(COMPOSE) run --rm --no-deps -T --entrypoint sh spark -c 'rm -rf /data/lake /data/checkpoints /data/t4test'`, then `$(COMPOSE) up -d spark`. Output and checkpoints of **all** queries are always reset together (section 4) |
  | `test-ac13` | `COMPOSE="$(COMPOSE)" bash infra/t4_ac13.sh` (not part of `make test`, like `test-ac14`) |
- **Runbook items** (devops → README):
  - UI `http://localhost:4040` → "Structured Streaming" tab.
  - Reset after any output/schema/window change (`make spark-reset`).
  - Reading the output: `make spark-sql Q="SELECT … FROM parquet.\`/data/lake/changes/orders\`"`.
  - Hard-kill duplicates: use `DISTINCT` (section 5).
  - E8 column add on Parquet (I3): `make spark-reset` or `mergeSchema` (section 11).
  - A new schema version causes one automatic job restart (section 3).
  - Kafka wiped but checkpoints kept → `failOnDataLoss` error → `make spark-reset`.
  - The first build downloads about 1.9 GB of image + 6 MB of jars; restarts need no internet.
- **RAM line for README "Deploy from scratch":** Spark 2 GB limit, ≈ 1–1.3 GB typical.

### 10. File ownership for Build (parallel, no shared file)

| Owner | Files (create/modify) | Not allowed to touch |
|---|---|---|
| **data-engineer** | `spark/app/**` (package `app`: `__main__.py`, config, registry (SR REST), wire/decode, validate (S7), transform (S5/S8), aggregate (S9), writer (MA5 path map), listener + `healthcheck.py`, lifecycle/signals); `spark/tests/**` (`unittest`, offline, local SparkSession, frames built with `to_avro` + header); `spark/README.md`; `infra/smoke_test.sh` (Task 4 `T4-` section); `infra/t4_ac13.sh` | compose, Makefile, root README, `.env.example`, `spark/Dockerfile`, `spark/jars.lock`, `spark/conf/**`, `spark/.dockerignore` |
| **devops-engineer** | **`spark/Dockerfile`** (owner: devops-engineer), `spark/jars.lock`, `spark/conf/spark-defaults.conf`, `spark/conf/log4j2.properties`, `spark/.dockerignore`, `docker-compose.yml` (service + volume exactly as section 9, header comment line for Task 4), `Makefile` (section 9 targets), root `README.md` (Task 4 section + runbook + RAM line + checklist), `.env.example` (commented optional `SPARK_*` block + `SPARK_UI_HOST_PORT`) | `spark/app/**`, `spark/tests/**`, `infra/` |

**Build contract (both follow it, so they can work in parallel):**

| Item | Value |
|---|---|
| Base / user | `FROM spark:3.5.9-scala2.12-java17-python3-ubuntu`; build steps as `USER root`; final `USER 185` |
| Jars | stage `fetch` from `curlimages/curl:8.23.0` + `jars.lock` (5 lines, section 1 + Verified versions) → `/opt/spark/jars/` |
| Conf | `COPY conf/ /opt/spark/conf/` (`spark-defaults.conf`, `log4j2.properties`) |
| App paths | `WORKDIR /opt/spark-app`; `COPY app/ /opt/spark-app/app/`; `COPY tests/ /opt/spark-app/tests/` (tests stay in the image: `make spark-test`) |
| Volume dir | `RUN mkdir -p /data /tmp/spark-health && chown 185:185 /data /tmp/spark-health` |
| Env in image | `PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark-app`, `PYSPARK_PYTHON=python3`, `PYTHONUNBUFFERED=1`, `PYTHONDONTWRITEBYTECODE=1`, `PYTHONIOENCODING=utf-8`, `LANG=C.UTF-8`, `TZ=UTC` |
| Entrypoint | `ENTRYPOINT ["/usr/bin/tini", "--"]`, `CMD ["python3", "-m", "app"]`; `HEALTHCHECK` repeats the compose test (compose wins) |
| Heartbeats | `/tmp/spark-health/{expected,starting,<query>}` (section 6) |
| Exit codes / env names | sections 6 and 8 |

Integration: until the image exists, the data-engineer can run the code in the stock base image with `-v
./spark:/opt/spark-app:z` and the five jars passed via `PYSPARK_SUBMIT_ARGS="--jars …"` (as in the probes). Devops can
build against a stub `app/__main__.py` that only touches the heartbeat, but must not commit the stub. Whoever finishes
last runs AC1/AC14. Both append their own entry to `docs/agent-log.md` (re-read the file right before editing).

## Verified versions

All checked on 2026-11-26.

| Component | Version / tag | Source (link) |
|---|---|---|
| Spark image | `spark:3.5.9-scala2.12-java17-python3-ubuntu`, index digest `sha256:8901b8427694267ed719f27aa1498815dbd3573efb3cde447246fbff29d07272`, pushed 2026-11-20, linux/amd64 + linux/arm64 (`docker manifest inspect` OK, pulled). Contents verified: Python 3.10.12, OpenJDK 17.0.21.1, Ubuntu 22.04.5, `scala-library-2.12.18`, `hadoop-client-api/runtime-3.3.4`, `avro-1.11.5`, `py4j-0.10.9.7`, `antlr4-runtime-4.9.3`, `xz-1.9`, `/usr/bin/tini`, user `spark` uid 185 | https://hub.docker.com/_/spark/tags?name=3.5.9-scala2.12-java17-python3-ubuntu |
| Spark 3.5.10 (not used) | released 2026-11-22; jars on Maven Central 2026-11-13; **no** official image (Hub tag search `3.5.10` = 0) | https://spark.apache.org/news/spark-3-5-10-released.html |
| Spark 3.5.9 release | 2026-07-16 | https://spark.apache.org/releases/spark-release-3-5-9.html |
| spark-sql-kafka-0-10_2.12 | `3.5.9`, sha256 `fed393dcc3ef70611fe3d4f35ae78a8ea7c55301fd4cdd66c5dc97fcfaa5a00f` (Maven `.sha1` matched). Pom: `kafka-clients 3.4.1`, `commons-pool2 2.11.1`, `spark-token-provider-kafka-0-10_2.12 3.5.9` (compile) | https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.9/ |
| spark-token-provider-kafka-0-10_2.12 | `3.5.9`, sha256 `e82612e6070438c5ea48b08c74f367a6d214a390bdf6dcf3ff316dca592ddda5` (`.sha1` matched). Deps `kafka-clients 3.4.1`, `hadoop-client-runtime 3.3.4` (in image) | https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.9/ |
| spark-avro_2.12 | `3.5.9`, sha256 `9dda7512c1052bcd3774cbe247572cd481d4481eb8a90b7c4865b23a12bbecf8` (`.sha1` matched). Deps `spark-tags`, `xz 1.9` (both in image), Avro `provided` (1.11.5 in image) | https://repo1.maven.org/maven2/org/apache/spark/spark-avro_2.12/3.5.9/ |
| kafka-clients | `3.4.1`, sha256 `9d0a9058c8ede79db6e54ae378ed16fe8d1bead2894635a4aa6aa0b7981668c6` (`.sha1` matched). Runtime deps `zstd-jni 1.5.2-1`, `lz4-java 1.8.0`, `snappy-java 1.1.8.4`, `slf4j-api 1.7.36` → newer/equal copies already in image | https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/ |
| commons-pool2 | `2.11.1`, sha256 `ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83` (`.sha1` matched) | https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/ |
| Kafka source options used | `subscribePattern`, `startingOffsets` ("Newly discovered partitions during a query will start at earliest"), `failOnDataLoss` (default true), `maxOffsetsPerTrigger`, `fetchOffset.numRetries` (default 3), `fetchOffset.retryIntervalMs` (default 10), `includeHeaders`; AdminClient offset fetching needs brokers ≥ 0.11 | https://spark.apache.org/docs/3.5.9/structured-streaming-kafka-integration.html |
| `from_avro` options | `avroSchema` = evolved reader schema ("you still need to pass the actual Avro schema as a parameter"); `mode` `FAILFAST` (default) / `PERMISSIVE` | https://spark.apache.org/docs/3.5.9/sql-data-sources-avro.html |
| Streaming guide | `dropDuplicatesWithinWatermark`; chaining stateful operators allowed in Append; file source partition directories | https://spark.apache.org/docs/3.5.9/structured-streaming-programming-guide.html |
| SQL configs | `spark.sql.streaming.stopTimeout`, `…noDataProgressEventInterval`, `…numRecentProgressUpdates`, `…noDataMicroBatches.enabled`, `spark.sql.parquet.outputTimestampType` (in `SQLConf`); `spark.sql.streaming.ui.retainedQueries`, `…ui.retainedProgressUpdates`, `spark.sql.ui.retainedExecutions` (in `StaticSQLConf`) – key strings found in `spark-catalyst_2.12-3.5.9.jar` | image `/opt/spark/jars/spark-catalyst_2.12-3.5.9.jar` |
| Schema Registry API | `GET /subjects/{s}/versions`, `GET /subjects/{s}/versions/{v}`, `GET /schemas/ids/{id}/versions` (live: id 6 → `[{"subject":"shop.public.orders-value","version":1}]`, id 9999 → 404) on `cp-schema-registry:7.7.13` | https://docs.confluent.io/platform/7.7/schema-registry/develop/api.html |
| Fetch-stage image | `curlimages/curl:8.23.0` (already pinned, ADR 0002) | ADR 0002 |
| Task 5: delta-spark_2.12 / delta-storage | `3.2.1` (latest 3.2.x; 3.3.0–3.3.3 also exist); pom: Spark `3.5.3` provided, `antlr4-runtime 4.9.3`. Compatibility table: Delta 3.2.x ↔ Spark 3.5.x | https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/ ; https://docs.delta.io/latest/releases.html |
| Task 5: hadoop-aws | `3.3.4` (= image Hadoop) | https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/ |
| Task 5: aws-java-sdk-bundle | `1.12.262` (= `<aws-java-sdk.version>` in `hadoop-project-3.3.4.pom`) | https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-project/3.3.4/hadoop-project-3.3.4.pom |

## 11. Rulings on MA1–MA8 and on issues I3, I6

| # | Ruling |
|---|---|
| MA1 | **Accepted, with one addition.** Four queries with the S10 names, one checkpoint each, and quarantine written by the `changes_<t>` query. **Plus** `order_flow_1m_console` (update mode, console only), because the Head of Data chose Q7 (a) "order flow (update mode, each trigger)". `order_flow_1m` itself must stay append. Its progress line uses the `order_flow_1m` wording with its own name. AC3 ("at least" the four) is unaffected |
| MA2 | **Accepted, decided:** per-id writer schema via `from_avro` branches with `avroSchema` = latest target at start (probed); a new id at runtime → fail fast + restart (O5.1); SR 404 → quarantine; SR outage → retry, then restart, never skip (section 3). The S5 map is one constant in `spark/app`. Wording: S7 step 4 text becomes `avro decode error (malformed)` (PERMISSIVE gives no exception class) |
| MA3 | **Accepted.** S5 regex-then-cast; session TZ `UTC` + JVM `-Duser.timezone=UTC`; `spark.sql.ansi.enabled=false` set explicitly, and results do not depend on it |
| MA4 | **Verified – works as designed.** In 3.5.9, `withWatermark` → `dropDuplicatesWithinWatermark` → `groupBy(window)` is accepted in **append** mode and gives correct results: a duplicate within the batch and a re-sent duplicate in a later batch were both dropped, windows were emitted only after the watermark passed, and open windows were not emitted (P2). The same chain is also accepted in update mode (P7; the docs are more conservative). No alternative is needed |
| MA5 | **Accepted** (section 4, writer) |
| MA6 | **Decided: documented at-least-once, limited to the in-flight batch, byte-identical duplicates; graceful stop drains** (O7.1, section 5). The only binding builder rule: `ingest_ts` is computed in the streaming plan |
| MA7 | **Accepted.** `TIMESTAMP_MICROS`, `ingest_date` partitions for changes/quarantine |
| MA8 | **Decided: the order flow reads the `changes/orders` output as a file stream** (O6.1). S9's output is unchanged; S7 "same validation" holds by construction |
| I3 | **Decided:** the `SQL` helper does **not** get `mergeSchema=true` globally (it reads every footer on every call and gets slower as files accumulate, and AC13 uses a fresh path anyway). Runbook: after an E8 column add on Parquet, either `make spark-reset` (recommended; typing the column needs a reset anyway, S5) or read ad hoc with `--conf spark.sql.parquet.mergeSchema=true`. Task 5 Delta keeps the schema in its log, which removes the issue |
| I6 | **Decided** (section 5): after a hard kill a closed window may appear twice with **identical** values. AC9 after AC12 uses `SELECT DISTINCT`. After a graceful stop it appears once. Task 5 Delta `txnVersion` gives exactly-once |

## 12. Probe results (offline, in the pinned image, 2026-11-26)

Throwaway containers of `spark:3.5.9-scala2.12-java17-python3-ubuntu` with `--network none`, `-m 2g`, and the
verified jars passed via `PYSPARK_SUBMIT_ARGS`. Nothing touched the running stack except the read-only SR `curl` calls
listed under "Verified versions".

| # | Check | Result |
|---|---|---|
| P1 | `from_avro(p, writer_vN, {"mode":"PERMISSIVE","avroSchema": v2})` for v1 + v2 frames, plus 3 garbage bytes | v1 rows → `note = null`, `city` null preserved; v2 row → `note = 'hi'`; one output type for both ids. Garbage → **all-null struct** `{id: null, city: null, note: null}`, **not** a null struct |
| P2 | `withWatermark('ts','2 minutes')` → `dropDuplicatesWithinWatermark(['k','lsn'])` → `groupBy(window('ts','1 minute'))` → append, `availableNow`, 3 runs | accepted; final rows `10:00 events=2 new=1`, `10:01 events=1 new=1`; the in-batch duplicate and a re-sent duplicate in a later batch (inside the watermark) were dropped by the dedup state; 10:05 window (open) not emitted |
| P3 | `pyspark.sql.streaming.StreamingQueryListener` methods | `onQueryStarted`, `onQueryProgress`, `onQueryIdle`, `onQueryTerminated` |
| P4 | streaming Parquet source on a missing path (explicit schema) | `AnalysisException [PATH_NOT_FOUND]` → the job must `mkdirs` first |
| P5 (**invalid**, see A2) | streaming Parquet source on an **empty** dir that later receives `ingest_date=2026-11-26/` and `ingest_date=2026-11-27/` (with and without the partition column in the schema) | both batches read; partition value appended; new partition values picked up. **Flaw:** the probe restarted the query (`availableNow`) between the writes, so each start rediscovered the partitions. It never tested a partition directory appearing while a single query runs, which is the clean-start case and the one that fails (A2) |
| P6 | `current_timestamp()` in the streaming plan, `foreachBatch` raises after reading, query restarted on the same checkpoint | the re-run of batch 0 saw **the identical** timestamp (`…21:16:32.052`), equal to `batchTimestampMs` in `offsets/0` |
| P7 | the P2 chain in **update** mode | accepted, correct count (1 after dedup) |
| P8 | `--network none` without a hosts entry | the JVM fails (`UnknownHostException` for the container hostname). Not relevant in compose (DNS on `platform`), but tests that use `--network none` need `--add-host <hostname>:127.0.0.1` |

## 13. Notes for other roles (non-blocking)

| # | For | Note |
|---|---|---|
| N-A1 | analyst (AC9; the Acceptance section is being edited in parallel) | With the order flow chained on `changes/orders` (MA8), a window is final about `window_end` + 2 min watermark + 2–3 triggers (≈ 2 m 30 s–2 m 45 s). AC9's `T1 = now − 180 s` leaves ≈ 15–30 s of margin. If it proves flaky in build, widen it to `now − 240 s`. Also: after an AC12 hard kill, AC9 reads with `SELECT DISTINCT` (I6) |
| N-M1 | data-modeler (S10) | Add `order_flow_1m_console` (update, console only) to the query table; `input=` of both order-flow queries = change rows read |
| N-M2 | data-modeler (S7) | Step 4 text `avro decode error (malformed)`; step 3 has a second text `schema id <id> not registered under <subject>` (section 3) |
| N-M3 | data-modeler (F13/S-table) | `LAKE_ROOT`, `CHECKPOINT_ROOT` are **required** (AC16 forbids path defaults in code) |
| N-M4 | data-modeler (S9 / MA4) | the *(verify)* marker on MA4 can be removed: verified (P2) |

## Consequences

**Easier:**
- One container, one JVM, one checkpoint root. Clean starts and restarts need no internet. Five checksummed jars,
  with no duplicate transitive jars on the classpath.
- Decoding, validation and the new-id policy live in one query per table. The order flow inherits valid rows, and Task
  5 turns the chain into bronze → gold without new decode code.
- SR is off the hot path: an SR restart does not touch a running job.
- Re-run batches are byte-identical, so duplicates are trivial to find and remove, and Delta's `txnVersion` in Task 5
  maps one-to-one onto `ingest_batch_id`.

**Harder / watch out:**
- Memory headroom is small: `MALLOC_ARENA_MAX=2` is required, and AC17 is the guard (A3).
- Python 3.10 inside Spark vs 3.11 elsewhere: no 3.11-only syntax or stdlib in `spark/`.
- `ingest_ts` **must** be computed in the streaming plan (section 5). A handler-side timestamp breaks the identical-
  duplicate property.
- PERMISSIVE decode failures are all-null structs; detect them with `env.op IS NULL`, not `env IS NULL` alone.
- A schema evolution restarts the job once (about 40–60 s of downtime). This is expected and appears in the log as
  `ERROR new schema id …`.
- Resets are all-or-nothing (`make spark-reset`) because the order flow reads the changes files.
- The update-mode console query relies on a chain that the 3.5.9 analyzer accepts but the guide does not promise.
  If a future Spark rejects it, drop `order_flow_1m_console`; it is demo-only and persists nothing.
- Many small files: one Parquet file per output per batch (accepted, R5; compaction is Task 5/6).

**Builders must follow:** sections 1–10 exactly: the image tag, the 5-jar lock, no pip, the env names, the compose
block, the contract table and the ownership split.

**Upgrade path (3.5.10 or later):** when Docker Hub publishes `spark:3.5.10-scala2.12-java17-python3-ubuntu`:
1. Bump the `FROM` tag and the three Spark jars to 3.5.10. Take `kafka-clients`/`commons-pool2` from the new
   `spark-sql-kafka` pom.
2. Re-checksum the jars.
3. Re-run AC1 and AC14.

Checkpoints are compatible within 3.5.x.

**Rollback:** the `spark` service is additive. Removing it, the `spark_data` volume, `spark/`, the Makefile targets and
the `T4-` section restores Task 3. Spark leaves no state in Kafka (no committed groups, no topics) or in Schema
Registry (read-only).

## 14. Amendments after build (2026-11-27)

The data-engineer and the devops-engineer found three deviations from this ADR during Build. The rest of the ADR is
updated where noted (sections 4, 7, 12, Consequences). Where an earlier line conflicts with this section, this section
wins.

| # | Deviation | Ruling | Changed in |
|---|---|---|---|
| A1 | **Whole-stage codegen is off:** `spark.sql.codegen.wholeStage=false` in `spark/app/session.py`. The decode/validate/cast/enrich step is one projection with ≈ 90 output fields plus the 11-step S7 chain. Fused, it exceeds the JVM's 64 KB method limit. Spark then falls back to non-fused execution by itself, but logs a WARN with a ≈ 300-line plan and stack trace on every micro-batch. Splitting the projection was not enough | **Accepted.** The result is identical, because the fallback Spark already used is exactly this mode; the setting only removes the per-batch log flood (which would also bury the S10 lines and fill the 30 MB log rotation). Expression-level codegen stays on. At ≈ 60 events/min and ≈ 1–2 s batches, the cost cannot be measured. It is a session-wide setting, so `make spark-test` runs the same way. Revisit if Task 5 volume grows by orders of magnitude (then: split the stage with a `localCheckpoint`/two projections, or raise `spark.sql.codegen.methodSplitThreshold`). **Nit for the data-engineer:** the comment above `reason_key` in `spark/app/transform.py` still says "whole-stage codegen stays enabled"; correct it to match `session.py` | section 7 (this row); code already done |
| A2 | **Probe P5 was wrong.** On a clean start, `order_flow_1m` started on an empty `changes/orders` directory. Its explicit schema had no `ingest_date`. The first `ingest_date=` directory that appeared while the query ran killed it with `assertion failed: Invalid batch` | **Accepted; architect error acknowledged.** P5 restarted the query between writes, so it never tested a partition appearing mid-query (section 12, P5 marked invalid). Binding now: the order-flow file-source schema **includes** `ingest_date` (`DateType`), and the regression test (start on an empty directory, then write a partition while the same query runs) stays in `spark/tests/`. The Task 5 Delta source keeps its schema in the Delta log, so this class of bug goes away there | section 4 (order-flow schema bullet), section 12 (P5) |
| A3 | **The memory estimate missed native memory.** Untracked glibc malloc arenas held ≈ 470 MB across ≈ 308 threads. Measured `spark` peak 1975 MiB = 96.5 % of 2g, so AC17 (< 90 %) fails | **Accepted; architect error acknowledged.** The section 7 estimate counted only JVM-tracked pools. Decision: `MALLOC_ARENA_MAX=2` is **mandatory** (A/B: −300 to −400 MB). `SPARK_DRIVER_MEMORY=768m` and `-XX:ReservedCodeCacheSize=128m` are **accepted**: the heap holds tiny state (dedup ≈ 120 keys, a few windows), and with whole-stage codegen off (A1) there is less generated code. `mem_limit` stays 2g. Acceptance = AC17 measured peak < 1843 MiB (90 %); the measured number goes into the release handover. Lesson for Task 5 (MinIO, s3a, Delta add threads and buffers): size from a measured `docker stats` peak, not from a heap sum | section 7 (rows + "Memory acceptance") |

The spec addendum (`docs/specs/task-4.md`, "Addendum after ADR 0004") is corrected: `avro decode error (malformed)`
is the text of S7 **step 4** (`avro_decode_error`), not step 2.

