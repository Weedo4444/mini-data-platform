# Task 3 – Kafka + Schema Registry hardening and a Python AVRO consumer

| | |
|---|---|
| Author | `analyst` (stages 1 Discover, 2 Specify), 2026-11-26 |
| Status | **READY** – Head of Data approved Q1–Q9 with the recommended defaults on 2026-11-26 |
| Branch | `task-3-kafka-schema-registry-consumer` |
| Course guide | `docs/TASKS.md` Task 3: "Running Kafka cluster in docker-compose.yml", "Kafka configured with AVRO or JSON serialization", "Schema Registry set up to manage AVRO or JSON schemas", "Kafka consumer script that reads AVRO or JSON messages and decodes them" |
| Depends on | Task 2 (merged to `main`, release PASS): `docs/specs/task-2.md` (incl. `## Data model` E1–E10 = the event contract), `docs/adr/0002-task-2-cdc-debezium-kafka-avro.md`, `docs/handovers/task-2-release.md`. Head of Data decision D1 (Task 2): Task 2 adds a minimal production-shaped Kafka + Schema Registry, **Task 3 adds the Python consumer and owns the Kafka/SR hardening and acceptance** |
| Next stage | `data-modeler` (fill in "Data model": the consumer output contract), then `data-architect` (ADR 0003) |

## Discovery findings (what is in the "lake" today)

| Item | State | Consequence for Task 3 |
|---|---|---|
| `kafka` service | **Have.** `apache/kafka:3.7.2`, KRaft combined broker+controller, node id 1, fixed `CLUSTER_ID`, listeners `INTERNAL://kafka:29092`, `EXTERNAL://localhost:${KAFKA_HOST_PORT:-9092}` (published on `127.0.0.1` only), `CONTROLLER://:9093` (not published), RF 1 for every internal topic, `auto.create.topics.enable=false`, 512 MB heap, `mem_limit 1g`, volume `kafka_data`, JVM healthcheck (30 s, 5 s while starting) | The Task 3 DoD items "running Kafka cluster" and "single node KRaft, dual listeners" are already **built**; Task 3 has to **prove** them (AC2–AC4, AC15) and close the gaps below. No rebuild of the broker |
| `schema-registry` service | **Have.** `confluentinc/cp-schema-registry:7.7.13`, store `_schemas` (RF 1), global compatibility `BACKWARD`, 256 MB heap, `mem_limit 768m`, port `127.0.0.1:8081` | "Schema Registry set up" is built; Task 3 proves it **manages** schemas (versions, ids, compatibility check, AC5) |
| AVRO on the wire | **Have.** Debezium 2.7.4 + Confluent `AvroConverter` 7.7.13 for key **and** value, `TopicNameStrategy`, auto-register, Confluent wire format (byte 0 = magic `0`, bytes 1–4 = schema id big-endian, then AVRO binary) | "Kafka configured with AVRO serialization" is met. The consumer must decode exactly this format (CLAUDE.md pitfall) |
| CDC topics | **Have.** `shop.public.customers`, `shop.public.products`, `shop.public.orders`: 1 partition, RF 1, `cleanup.policy=delete`, `retention.ms=604800000` (7 d), created by Connect. Plus `__debezium-heartbeat.shop` (AVRO, not business data) and the internal `_connect-*`, `_schemas`, `__consumer_offsets` | The consumer reads the 3 CDC topics and must ignore heartbeat and internal topics (Q2) |
| Event contract | **Have** (binding, Task 2 `## Data model` E2–E8): key = PK record, value = full Debezium envelope `before/after/source/op/ts_ms/ts_us/ts_ns/transaction`, decimals as exact strings, `TIMESTAMPTZ` as ISO-8601 UTC strings with a **variable** fraction length, `customers.city` the only nullable row field, **no tombstones** (`tombstones.on.delete=false`), `op ∈ {r,c,u,d}` with the before/after invariants of E6 | The consumer prints this contract; it does not unwrap it into tables (that is Task 4) |
| Change stream | **Have.** About 60 events/min in `normal` mode, all ops on `orders`, only `u` on customers/products from the simulator (`c`/`d` only from the Task 2 AC9 fixture) | Enough traffic for live checks; master-data `c`/`d` again need the AC9 fixture |
| Key generations | **Known issue** (Task 2 R13): after a simulator `RESET_DATA` the topics hold two generations of the same keys | Any reconciliation done by the consumer output must start at `GEN_START` (AC9) |
| `consumer/` | **Does not exist** | To build: Python 3.11 consumer, Dockerfile, pinned requirements, unit tests, README |
| AVRO verification today | `kafka-avro-console-consumer` exec'd inside the `schema-registry` container (Task 2 AC22, `make test`) | Release open item: SR container peaked at **682 / 768 MiB** during `make test` because the console-consumer JVM shares the SR memory limit; "Task 3 should keep heavy reads out of the SR container or raise `mem_limit`" (F10) |
| `make test` (`infra/smoke_test.sh`) | **Have.** Task 2 checks only (15 checks, ALL PASS) | Extend with the Task 3 checks (F12, Q9) |
| Makefile | `topics`, `subjects`, `cdc-*`, `test` | Add consumer targets (F12) |
| Host tooling | Host Python is 3.15 (Fedora 45, seen in Task 1/2 runs); no Kafka/AVRO libraries installed on the host | A **native** host run of the consumer may not find wheels for 3.15; the host proof of the EXTERNAL listener therefore uses the consumer **image** with `--network host` (AC15). A native venv run is documented, not required (Q1) |
| Reference `reference/kafka-tutorial.md` | Lecturer's lab: `apache/kafka:latest`, one `PLAINTEXT://localhost:9092` listener, Python **`kafka-python`** consumer from the host, group `demo.group`, `auto_offset_reset="earliest"`, auto-commit, JSON values, `Ctrl+C` to stop; the lab mentions `confluent-kafka` "for production" | We follow the lab's shape (Python consumer, consumer group, earliest, print every record with partition/offset/key/value) and add what our stack needs: AVRO + Schema Registry decoding, dual listeners, container run, env config, graceful stop. Client library = ADR 0003 |

---

## 1. Business goal and KPIs

**Problem / goal.** Since Task 2, every change in the shop database is an AVRO event in Kafka, but the only way to
read it is a Confluent Java tool run inside the Schema Registry container. Task 3 delivers **our own Python
consumer** that subscribes to the CDC topics, decodes the Confluent wire format through Schema Registry (schema id from
the message, writer schema fetched and cached by id), and prints every event in a readable form (`op`, key, `before`,
`after`, commit time). At the same time Task 3 closes the Kafka + Schema Registry part of the course guide: it proves
that the broker is a single-node KRaft cluster with working listeners for containers **and** the host, that the topics
carry the agreed contract settings, and that Schema Registry really manages schema versions and compatibility. The
consumer is also the first independent check of the Task 2 contract by a non-Java client, which de-risks Task 4 (Spark
has to do the same 5-byte header strip and schema lookup).

**Users / consumers.** The Head of Data in the demo ("change a row in Postgres, see the decoded event printed by our
consumer"), the team when debugging (`docker compose logs -f consumer`), the `make test` smoke test, and indirectly
the Task 4 Spark job (same decoding rules, tested first here).

**Decisions supported.** None directly (plumbing and verification). Task 3 must not lose any information the later KPIs
need: the consumer shows the full envelope (status changes `before.status → after.status`, purged rows in `d` events,
exact decimals, commit time).

**Measurable outcome of Task 3:**

| KPI | Target | Checked by |
|---|---|---|
| Kafka is a single-node KRaft cluster reachable on both listeners | 1 voter, leader = node 1; Python client works from a container (`kafka:29092`) **and** from the host (`localhost:9092`) | AC2, AC3, AC6, AC15 |
| Topic contract enforced by the broker | 3 / 3 CDC topics: 1 partition, RF 1, `delete`, 7 d | AC4 |
| Schema Registry manages schemas | 6 / 6 CDC subjects registered, `BACKWARD`; an incompatible schema is rejected; a compatible new version gets a new id | AC5, AC14 |
| CDC topics decoded by the Python consumer | 3 / 3 topics, **0** decode errors on CDC topics over a 10-min run | AC6, AC7 |
| Completeness of a from-beginning read | 100 % of messages per topic (contiguous offsets from log start to end, 0 gaps, 0 duplicates) | AC7 |
| Fidelity of decoded values | 0 envelope-invariant violations, 0 AVRO union wrappers left in the output, 0 decimals not in exact `NNN.NN` / `NNN.NNN` form, key = PK of the row on 100 % of events | AC8 |
| Reconciliation with PostgreSQL (consumer output replayed per key, current key generation) | row counts 3 / 3 equal, orders status distribution equal | AC9 |
| End-to-end freshness (PG commit → printed) | p95 ≤ 5 s over ≥ 20 streamed events | AC11 |
| Resume after a consumer restart | 0 skipped offsets, lag back to ≤ 5 within 30 s | AC12 |
| Robustness: schema evolution, tombstone, non-AVRO message | all three handled without a crash, consumer exits 0 | AC14 |
| Manual steps after `docker compose down -v && docker compose up -d --build` | 0; consumer healthy and printing ≤ 3 min | AC18 |

---

## 2. Data needed and availability

### Sources and components

| Item | Owner | Location | Availability |
|---|---|---|---|
| Kafka broker (KRaft, dual listeners) | devops-engineer | compose `kafka` | **Have** (Task 2). Task 3: verification + small hardening only (F9) |
| Schema Registry | devops-engineer | compose `schema-registry` | **Have** (Task 2). Task 3: verification + memory headroom (F10) |
| CDC topics + `-key`/`-value` subjects | Debezium / Connect (Task 2) | Kafka, SR | **Have** |
| Event contract (envelope, types, op semantics, evolution) | data-modeler (Task 2) | `docs/specs/task-2.md` E2–E8 | **Have**, binding |
| Python consumer (code, tests, README) | data-engineer | `consumer/` | **To build** |
| Consumer image + compose service + Makefile targets | devops-engineer | `consumer/Dockerfile`, `docker-compose.yml`, `Makefile` | **To build** |
| Consumer group offsets | broker (`__consumer_offsets`, RF 1) | Kafka | **Have** (topic exists); the group is created at first run |
| Task 3 checks in `make test` | data-engineer | `infra/smoke_test.sh` | **To build** (F12) |
| Scratch topic for robustness tests `t3test.events` | created and deleted by the test (AC14) | Kafka, SR | **To build at test time** (auto-create is off on purpose) |
| Spark, MinIO, Delta | – | – | **Does not exist – Tasks 4–5** |

### Functional requirements

| # | Requirement |
|---|---|
| F1 | **Python 3.11 consumer in `consumer/`**, packaged as an image built on the same pinned Python base as the simulator (`python:3.11.18-slim-trixie`, ADR 0001), non-root, unbuffered stdout, all Python dependencies pinned to exact versions (`requirements.txt`). Client library choice (`confluent-kafka` with its Schema Registry/AVRO deserializer, or `kafka-python` + `fastavro` + an explicit wire-format parser like the lecturer's lab) → **ADR 0003** with verified versions. Type hints; comments explain WHY. |
| F2 | **Subscription (Q2):** the consumer subscribes by **regex** `CONSUMER_TOPIC_PATTERN`, default `^shop\.public\..+` – the 3 CDC topics today, and any table added to the connector later, without a code change. Heartbeat (`__debezium-heartbeat.shop`) and internal topics (`_*`, `__*`) are **not** matched. The consumer never creates topics (client-side auto-create off; the broker forbids it anyway). |
| F3 | **Confluent wire format decoding, key and value.** For each non-null key and value: check byte 0 = `0` (magic), read bytes 1–4 as a big-endian schema id, fetch the **writer schema by id** from Schema Registry (`GET /schemas/ids/<id>`), cache it per id for the life of the process, decode the remaining bytes as AVRO binary with that writer schema. No reader schema is imposed, so new optional fields simply appear (F7). The value schema id (and key schema id) is part of the output (shows the Schema Registry is really used). |
| F4 | **Readable output of the full envelope (Q4).** One output record per Kafka message, two formats selected by `CONSUMER_OUTPUT`: **`pretty`** (default, for humans and `docker compose logs`) and **`json`** (one JSON object per line on stdout, for tests and tools). Both formats include: topic, partition, offset, key, value schema id, `op` (pretty: with its name: `r`=SNAPSHOT, `c`=INSERT, `u`=UPDATE, `d`=DELETE), commit time `source.ts_ms` as ISO-8601 UTC, and the row data: pretty shows the full `after` for `r`/`c`, the full `before` for `d`, and for `u` every changed column as `col: old -> new` (unchanged columns are not repeated, so a status change fits on one line); json always carries the full `before` and `after`. AVRO unions are **unwrapped** (plain `null` / value, never `{"string": …}`); decimals and timestamps are printed **exactly as received** (strings like `"19.90"`, `"2026-11-25T10:01:40.5Z"`; no float conversion, no fixed-pattern re-formatting – Task 2 MR3). The pretty line starts with `<topic>[<partition>]@<offset>` so that AC12 can find offsets in the logs. Binding field list of the json record: data-modeler (`## Data model`). |
| F5 | **Logs vs data.** Decoded events go to **stdout**; start-up info, warnings, errors and the final summary go to **stderr** (Python `logging`). In json mode stdout contains only JSON lines, so `… > file.jsonl` is machine-readable. |
| F6 | **Tombstones and null values.** The connector emits no tombstones (B1), but the consumer must handle a message with a `null` value without crashing: print it as a tombstone record (`TOMBSTONE` in pretty; `"tombstone": true`, `op` absent in json) with its decoded key. A `null` key is printed as `null`. |
| F7 | **Schema evolution.** A new schema id on a topic (e.g. a nullable column added, BACKWARD-compatible, Task 2 E8) is fetched on first sight and decoded without a restart; the consumer logs one INFO line `schema change on <topic>: value schema id <old> -> <new>`. A schema id that Schema Registry does not know (`404`) is a decode error (F8). |
| F8 | **Undecodable messages (Q6).** A message whose key or value is not Confluent AVRO (magic byte ≠ 0, too short, AVRO decode error, unknown schema id): **value** → log one ERROR line with topic/partition/offset and the reason, count it, **skip** it and continue (default `CONSUMER_ON_ERROR=skip`; `fail` = exit 1 without committing the failing message (records already printed are committed), for strict runs); **key only** → print the record with the raw key (UTF-8 or hex) and a WARNING, because the value can still be shown. Schema Registry **unreachable** is not a message error: retry with backoff (no skip, no data loss) until it answers. |
| F9 | **Consumer group, offsets, delivery (Q3).** Long-running mode: group `CONSUMER_GROUP_ID` (default `shop-cdc-printer`), `auto.offset.reset` from `CONSUMER_AUTO_OFFSET_RESET` (default `earliest`, so a new group prints the snapshot + all history still in the 7-day topics), offsets committed **after** the record is printed (at-least-once: after a crash a few events may print twice, never zero times). On-demand mode (`CONSUMER_FROM_BEGINNING=true`): reads every assigned partition from its log start **without** a committed group (no group offsets are read or written), so a test run never moves the long-running service's position. `CONSUMER_EXIT_AT_END=true`: take the end offsets of the matched partitions at start, exit 0 once all are reached (deterministic test runs without `timeout` guesses – Task 2 review nit 2). `CONSUMER_MAX_MESSAGES` and `CONSUMER_MAX_SECONDS` (0 = unlimited) as extra stop conditions (clean exit 0 with summary, so tests never need to kill `docker compose run` with `timeout`). |
| F10 | **Schema Registry memory headroom** (Task 2 release open item). Task 3 checks must not exec extra JVMs inside the `schema-registry` container; the AVRO reads in the new checks use the Python consumer. The existing Task 2 AC22 console-consumer check stays (it is the Task 2 DoD), but the architect decides in ADR 0003 how it stays within limits (raise SR `mem_limit`, or run the console consumer in a separate one-shot container from the SR image). Measured peak of SR during `make test` < 90 % of its limit, no OOM kill (AC20). |
| F11 | **Run modes (Q1).** (a) **compose service `consumer`** (long-running, default pretty output, `restart: unless-stopped`, starts after healthy `kafka` + `schema-registry`; it does **not** wait for Connect: an empty or late topic is fine because the pattern subscription picks topics up when they appear); (b) **on-demand** `docker compose run --rm --no-deps consumer` with env overrides (json, from-beginning, exit-at-end) for tests and the demo; (c) **host** via the EXTERNAL listener: the same image with `docker run --network host` and `KAFKA_BOOTSTRAP_SERVERS=localhost:<KAFKA_HOST_PORT>`, `SCHEMA_REGISTRY_URL=http://localhost:<SCHEMA_REGISTRY_HOST_PORT>` (AC15). A native host `venv` run is documented in `consumer/README.md` as optional (host Python 3.15 may lack wheels). |
| F12 | **Configuration only from environment variables** (CLAUDE.md), no hardcoded hosts in code: `KAFKA_BOOTSTRAP_SERVERS` and `SCHEMA_REGISTRY_URL` are **required** (missing → exit 2 with a clear message, like the simulator); compose sets the in-network values `kafka:29092` / `http://schema-registry:8081`. Optional: `CONSUMER_TOPIC_PATTERN`, `CONSUMER_GROUP_ID`, `CONSUMER_AUTO_OFFSET_RESET`, `CONSUMER_FROM_BEGINNING`, `CONSUMER_EXIT_AT_END`, `CONSUMER_MAX_MESSAGES`, `CONSUMER_MAX_SECONDS`, `CONSUMER_OUTPUT`, `CONSUMER_ON_ERROR`, `CONSUMER_MASK_PII` (Q5), `LOG_LEVEL`. Empty string = unset (same rule as the simulator). Final names: ADR 0003. No secrets are needed (PLAINTEXT, no auth – accepted risk ADR 0002 §10). |
| F13 | **Operations glue.** Makefile targets: `consume` (on-demand pretty read of all CDC topics from the beginning, exit at end), `consume-json` (same, json), `consumer-logs` (`logs -f consumer`), `groups` (describe the consumer group with lag). `make test` gets a Task 3 section (Q9) with PASS/FAIL lines for AC2–AC8, AC11 and AC20. `.env.example`: no new required variable (optional `CONSUMER_*` overrides documented). README: Task 3 section "Read the CDC events" (service logs, on-demand, host) and the Task 3 checklist tick. |
| F14 | **Graceful lifecycle.** On SIGTERM/SIGINT: stop polling, commit the offsets of printed records, close the consumer (leave the group), print a summary to stderr (`consumed=<n> per topic, errors=<n>, tombstones=<n>`), exit 0 within 10 s. Healthcheck: a heartbeat file touched by the poll loop (also while idle, same pattern as the simulator); a stuck loop → unhealthy. |
| F15 | **Kafka/SR hardening scope (Q8)** – verification plus small fixes only: prove single-node KRaft (AC2), listeners (AC3, AC15), topic contract (AC4), SR compatibility enforcement (AC5), consumer-group visibility (AC12), log rotation for the chatty consumer service (`logging` max-size/max-file, AC21). Anything else (multi-broker, TLS/SASL/ACLs, per-subject compatibility overrides, Kafka UI, JMX metrics) is out of scope. |

### Expected output (illustration; binding field list comes from the data-modeler)

Pretty (one line per event; values illustrative):

```
shop.public.orders[0]@5123 sid=3 UPDATE   key={order_id: 1238} commit=2026-11-26T10:02:10.700Z | status: PAID -> CANCELLED, updated_ts: 2026-11-26T10:01:40.5Z -> 2026-11-26T10:02:10.7Z
shop.public.orders[0]@5124 sid=3 INSERT   key={order_id: 1301} commit=2026-11-26T10:02:11.012Z | after={order_id: 1301, customer_id: 12, product_id: 7, quantity: 2, unit_price: 19.90, total_amount: 39.80, status: NEW, payment_method: card, is_gift: false, order_ts: 2026-11-26T10:02:11.01Z, updated_ts: 2026-11-26T10:02:11.01Z}
shop.public.orders[0]@5125 sid=3 DELETE   key={order_id: 1003} commit=2026-11-26T10:02:12.400Z | before={order_id: 1003, ..., status: CANCELLED, ...}
shop.public.customers[0]@61 sid=2 SNAPSHOT key={customer_id: 1} commit=2026-11-26T09:00:03.100Z | after={customer_id: 1, first_name: ..., city: null, ...}
```

JSON (one object per line; abbreviated):

```json
{"topic":"shop.public.orders","partition":0,"offset":5123,"kafka_ts_ms":1795687330800,"key_schema_id":1,"value_schema_id":3,
 "key":{"order_id":1238},"op":"u",
 "before":{"order_id":1238,"customer_id":12,"product_id":7,"quantity":2,"unit_price":"19.90","total_amount":"39.80","status":"PAID","payment_method":"card","is_gift":false,"order_ts":"2026-11-26T10:01:02.123456Z","updated_ts":"2026-11-26T10:01:40.5Z"},
 "after":{"...":"...","status":"CANCELLED","updated_ts":"2026-11-26T10:02:10.7Z"},
 "source":{"ts_ms":1795687330700,"lsn":26843512,"txId":1234,"snapshot":"false","table":"orders","...":"..."},
 "ts_ms":1795687331020,"consumed_ts_ms":1795687331090}
```

---

## 3. Quality and sensitivity

**Known data issues and how the consumer must treat them:**
- **Unions.** Debezium/AVRO nullable fields are unions (`before`, `after`, `ts_ms`, `source.lsn`, `source.txId`,
  `source.snapshot`, `customers.city`, … – complete list in Task 2 E5 "Union fields"). A Python AVRO decoder returns
  plain values, unlike `kafka-avro-console-consumer` (`{"long": …}`). The output must contain plain values (AC8 counts
  leftover wrappers).
- **Decimals** arrive as exact strings (`decimal.handling.mode=string`). Never convert to `float` (money). Print as is.
- **Timestamps** (`ZonedTimestamp`) have a variable fraction length (`…:40Z`, `…:40.5Z`, `…:40.123456Z`). Print as is;
  if the pretty format derives anything from them, parse without a fixed pattern (Task 2 MR3). `source.ts_ms` /
  `ts_ms` are epoch ms (long) and are rendered as ISO-8601 UTC in pretty mode, kept as numbers in json.
- **Snapshot vs history.** Rows that existed before the connector's first snapshot appear as `op=r` (Task 2 D6). The
  pretty output labels them `SNAPSHOT` so nobody reads them as inserts.
- **At-least-once.** Debezium (after a Connect crash) and the consumer itself (after a consumer crash) may deliver a
  message twice. The printer does not deduplicate; it prints the offset, so a duplicate is visible. Logical event id
  for later dedup: (`source.table`, key, `source.lsn`) (Task 2 E7).
- **Two key generations after `RESET_DATA`** (Task 2 R13). A from-beginning read shows both; reconciliation must start at
  `GEN_START` (AC9).
- **Poison messages.** Only possible through manual produces (auto-create is off, only Connect writes `shop.*`). F8
  skips and logs them; AC14 tests it on a scratch topic.
- **Consumer group offset expiry.** Kafka drops committed offsets of an **empty** group after
  `offsets.retention.minutes` (broker default 7 days). If the consumer service is stopped for longer than that, it
  restarts with `auto.offset.reset=earliest` and re-prints the topics (harmless for a printer; runbook note).

**Personal data (GDPR).** `shop.public.customers` events contain `first_name`, `last_name`, `email` (personal data) and
`city` (quasi-identifier) in `before` and `after`. All values are synthetic (`example.com`). New in Task 3: the
consumer **copies** these values into container logs (`docker compose logs`, Docker json-file driver on the host disk),
which is a second store outside Kafka. Options (Q5): (a) print raw by default, consistent with D7 (raw in Kafka,
masking in silver/gold), with an optional `CONSUMER_MASK_PII=true` that replaces `email`, `first_name`, `last_name`
with a short salted hash / `***`; (b) mask by default. **Recommendation (a)**, plus **log rotation** on the consumer
service (e.g. `max-size: 10m`, `max-file: 3`) so the copy is bounded in size and time. No new secret; ports unchanged
(the consumer publishes none).

**Retention.**
- CDC topics: unchanged, 7 days, delete policy (Task 2 D8).
- Consumer group offsets: `__consumer_offsets` (compacted); group offsets expire 7 days after the group became empty.
- Consumer output: container logs only, bounded by log rotation (~30 MB at the proposed values; about 25 MB/day of
  pretty output at 60 events/min, so roughly the last day is kept). No file or volume is written by the consumer.

**Access / security.** No change: PLAINTEXT Kafka and unauthenticated SR on loopback-only host ports (accepted risk,
ADR 0002 §10). The consumer only reads; it needs no credentials and opens no port.

---

## 4. Model suggestion (final model is the data-modeler's job)

- **Entity:** the **decoded change event** = one Task 2 change event (E1) as seen by the consumer, plus Kafka
  coordinates and decode metadata. No new business entity, no persistence.
- **Keys:** physical id = (`topic`, `partition`, `offset`) – unique per message, printed on every line; logical id
  = (`source.table`, key, `source.lsn`) (Task 2 E7) for dedup later. The decoded Kafka key is the PK record.
- **Grain:** one output record per Kafka message on the matched topics (no aggregation, no filtering by op). Tombstones
  and skipped poison messages are counted in the summary; tombstones also get an output record.
- **Output contract (json mode)** – to be fixed by the modeler: top-level `topic`, `partition`, `offset`, `kafka_ts_ms`,
  `key_schema_id`, `value_schema_id`, `key`, `op`, `before`, `after`, `source` (all fields, unions unwrapped), `ts_ms`
  (+ `ts_us`/`ts_ns` if present), `transaction`, `consumed_ts_ms`; tombstone variant; names follow Task 1 M6 /
  Task 2 E9 where they overlap (`kafka_*` prefix for Kafka coordinates). Field order of `before`/`after` = writer
  schema order = PG column order.
- **Pretty format** – modeler confirms the op labels (`SNAPSHOT/INSERT/UPDATE/DELETE/TOMBSTONE`), the `u` diff rule
  (only changed columns, `old -> new`) and the line prefix `<topic>[<partition>]@<offset> sid=<value schema id>`.
- **History needs:** none in the consumer (stateless printer apart from the committed group offset and the schema
  cache). History stays in Kafka (7 d) and later bronze.
- **Links to existing models:** Task 2 E3 (topics), E4 (envelope), E5 (types), E6 (op invariants – AC8 checks them on
  the consumer output), E8 (evolution – F7, AC14), E9 (bronze naming – reuse `kafka_*` names so the Task 4 mapping is
  the same).

## Data model

| | |
|---|---|
| Author | `data-modeler` (stage 3 Design – model), 2026-11-26 |
| Inputs | Blocks 1–5, Q1–Q9 (approved defaults); Task 2 `## Data model` E1–E10 (binding event contract); ADR 0002 (§5 connector properties, B1/B6/B8 rulings); Task 1 M6 naming |
| Scope | **Binding** for Task 3: the consumer's json record (K3–K5), the pretty line (K6), stderr lines the ACs grep (K7), type rendering (K8), evolution behaviour (K9), replay rule (K10). Nothing is persisted, so no PG tables, no lake objects; K11 maps the record to the Task 4 bronze columns as a **direction** |
| Marker | **→ ADR** = needs the data-architect's decision in ADR 0003. *(verify)* = Debezium/client fact to check against the live stack during build and correct here if it differs |

### K1. Logical model

No new business entity. The consumer adds one technical entity: the **decoded message** = one Kafka message of a
matched topic, decoded through Schema Registry and rendered as one output record.

```
 topic shop.public.<t> ──poll──► [5-byte header → schema id → writer schema (SR, cached) → AVRO decode → unwrap unions]
   1 Kafka message                 ──► 1 output record: json line (stdout) | pretty line (stdout)
                                   ──► or 1 ERROR line (stderr, value not decodable, message skipped)
```

| Item | Rule |
|---|---|
| Entity | `decoded_message` (one per Kafka message on a topic matching `CONSUMER_TOPIC_PATTERN`) |
| Grain | exactly one stdout record per message, **except** a message whose value cannot be decoded: no stdout record, one stderr ERROR line (K7), counted in `errors`. No filtering by op, no aggregation |
| Physical id | (`topic`, `partition`, `offset`) – unique per message; printed on every record |
| Logical id (dedup later) | (`source.table`, `key`, `source.lsn`) – Task 2 E7; only for `value_format = debezium` |
| History rule | **none in the consumer** (stateless printer: output goes to stdout / container logs, bounded by log rotation). History stays in Kafka (7 d, Task 2 E1) and later in bronze (append-only). In-process state = schema cache by id + last value schema id per topic (for the K7 change line) |
| Order of records | per partition = offset order (the consumer prints in poll order and never reorders). Across topics: interleaved, no order (Task 2 E7). All CDC topics have 1 partition, so file order = offset order per topic |
| Duplicates | possible only in the long-running group mode after a consumer crash (at-least-once, F9); visible as a repeated (`topic`, `partition`, `offset`). The on-demand mode (no group) never prints duplicates |

### K2. Naming in the output

| Rule | Applied as |
|---|---|
| Envelope, row and `source` fields | **verbatim** Debezium/PG names (`op`, `before`, `after`, `source`, `ts_ms`, `ts_us`, `ts_ns`, `transaction`, `source.txId` …). The consumer renames nothing inside the value, so the json shows the Kafka contract as it is. Renaming to `cdc_*` happens in bronze (K11) |
| Kafka coordinates | `topic`, `partition`, `offset` (Kafka client vocabulary; required by the approved helpers `JSTAT`/`JREPLAY`). The message timestamp is `kafka_ts_ms` (prefix needed because `ts_ms` is already the envelope field) |
| Consumer-added fields | `snake_case`; `<part>_schema_id` for Schema Registry ids; `<part>_format` for "how this part was decoded"; `consumed_ts_ms` for the consumer's wall clock |
| Time suffixes | `_ts_ms` / `_ts_us` / `_ts_ns` = epoch number (long) in that unit; `_ts` = a typed timestamp (bronze/silver only). `_at` is not used |

### K3. Json record – binding field list and order

One JSON object per line on stdout, field order **exactly** as listed (Python insertion order, `sort_keys` off). Three
record shapes share the same leading and trailing fields; `value_format` and `tombstone` tell them apart.

| # | Field | JSON type | Null? | Present in shape | Source | Spark type if read as json (direction) | Notes |
|---|---|---|---|---|---|---|---|
| 1 | `topic` | string | no | all | Kafka message topic | `StringType` | |
| 2 | `partition` | integer | no | all | Kafka message partition | `IntegerType` | |
| 3 | `offset` | integer | no | all | Kafka message offset | `LongType` | |
| 4 | `kafka_ts_ms` | integer | no | all | Kafka message timestamp (epoch ms; CreateTime set by the Connect producer) | `LongType` | not the commit time; see `source.ts_ms` |
| 5 | `headers` | array of objects | no (`[]` when none) | all | Kafka message headers, in wire order (keys may repeat) | `ArrayType(Struct(key String, value String, format String))` | element: `{"key": <str>, "value": <str or null>, "format": "utf8" \| "hex" \| null}` (raw-bytes rule K8.3). Expected `[]` for our connector (verified 2026-11-26, ADR 0003 §10: `headers()` is `None` → `[]`); Debezium adds `__debezium.oldkey`/`newkey` only on a PK change, which never happens (Task 2 E6) |
| 6 | `key_format` | string | yes | all | how the key was decoded | `StringType` | `"avro"` (Confluent AVRO), `"raw_utf8"`, `"raw_hex"` (key not Confluent AVRO, F8 WARNING), `null` (key is null) |
| 7 | `key_schema_id` | integer | yes | all | key bytes 1–4 (big-endian) | `IntegerType` | `null` unless `key_format = "avro"` |
| 8 | `key` | object \| string \| null | yes | all | decoded key | `StructType` (avro) | avro: object of the key record, fields in writer order (CDC: `{"order_id": 1238}`); raw: the UTF-8 text or lowercase hex string; `null` for a null key |
| 9 | `value_format` | string | yes | all | how the value was decoded | `StringType` | `"debezium"` = value is a Debezium envelope (K4.1), `"avro"` = any other AVRO value (scratch topic, heartbeat if a pattern override includes it), `null` = tombstone |
| 10 | `value_schema_id` | integer | yes | all | value bytes 1–4 (big-endian) | `IntegerType` | `null` only for a tombstone |
| 11 | `tombstone` | boolean | no | all | value is `null` | `BooleanType` | `false` on every non-tombstone record (always present, so `e.get("tombstone")` and `e["tombstone"]` both work) |
| 12 | `op` | string | no | `debezium` | envelope `op` | `StringType` | `r` / `c` / `u` / `d` (Task 2 E6); any other value is printed as received |
| 13 | `before` | object \| null | yes | `debezium` | envelope `before` (union unwrapped) | `StructType` of the row | full row, fields in writer order = PG column order (Task 2 E5.2–E5.4) |
| 14 | `after` | object \| null | yes | `debezium` | envelope `after` (union unwrapped) | `StructType` of the row | same |
| 15 | `source` | object | no | `debezium` | envelope `source` | `StructType` | **all** fields of the writer schema, writer order, unions unwrapped (Task 2 E4: `version`, `connector`, `name`, `ts_ms`, `snapshot`, `db`, `sequence`, `ts_us`, `ts_ns`, `schema`, `table`, `txId`, `lsn`, `xmin`; order verified 2026-11-26, ADR 0003 §10) |
| 16 | `ts_ms` | integer \| null | yes | `debezium` | envelope `ts_ms` | `LongType` | Debezium processing time |
| 17 | `ts_us` | integer \| null | yes | `debezium`, if in writer schema | envelope `ts_us` | `LongType` | omitted (not `null`) when the writer schema has no such field |
| 18 | `ts_ns` | integer \| null | yes | `debezium`, if in writer schema | envelope `ts_ns` | `LongType` | same |
| 19 | `transaction` | object \| null | yes | `debezium` | envelope `transaction` | `StructType` | always `null` (B6, `provide.transaction.metadata=false`) |
| 20 | *other envelope fields* | as K8 | – | `debezium`, if in writer schema | any envelope field not in 12–19 (future Debezium versions) | – | appended in writer order, so nothing is ever dropped |
| 12' | `value` | object (or any K8 type) | no | `avro` | the whole decoded value | depends on schema | e.g. `{"id": 3, "note": "x"}` on `t3test.events` |
| last | `consumed_ts_ms` | integer | no | all | consumer wall clock (epoch ms) taken just before the record is written | `LongType` | used for latency (AC11): host and container share one kernel clock |

Shapes (abbreviated):

```json
{"topic":"shop.public.orders","partition":0,"offset":5123,"kafka_ts_ms":1795687330800,"headers":[],"key_format":"avro","key_schema_id":1,"key":{"order_id":1238},"value_format":"debezium","value_schema_id":3,"tombstone":false,"op":"u","before":{…},"after":{…},"source":{…},"ts_ms":1795687331020,"ts_us":1795687331020123,"ts_ns":1795687331020123000,"transaction":null,"consumed_ts_ms":1795687331090}
{"topic":"t3test.events","partition":0,"offset":2,"kafka_ts_ms":1795690000000,"headers":[],"key_format":null,"key_schema_id":null,"key":null,"value_format":"avro","value_schema_id":12,"tombstone":false,"value":{"id":3,"note":"x"},"consumed_ts_ms":1795690000050}
{"topic":"t3test.events","partition":0,"offset":4,"kafka_ts_ms":1795690000100,"headers":[],"key_format":"raw_utf8","key_schema_id":null,"key":"k1","value_format":null,"value_schema_id":null,"tombstone":true,"consumed_ts_ms":1795690000150}
```

Serialization rules (binding, the AC helpers depend on them):
- Compact separators `,` and `:` (no spaces) – AC9 greps `'"topic":"shop.public.products"'`.
- UTF-8 output, non-ASCII **not** escaped (`"Kraków"`, not `"Kraków"`); control characters escaped by the JSON
  encoder, so one record is always one line.
- No `NaN`/`Infinity` literals (invalid JSON): rendered as strings (K8, not in use).
- stdout carries only these lines in json mode (F5); everything else goes to stderr.

### K4. Mapping: Kafka message → json record

#### K4.1 Envelope detection

`value_format = "debezium"` when the writer schema of the value is an AVRO `record` whose field names include all of
`before`, `after`, `source`, `op`. The rule uses field names, not the record name, so it does not depend on
`topic.prefix` or the namespace. Everything else that decodes is `"avro"`. The 3 CDC topics are always `debezium`.

#### K4.2 Source-to-target mapping

| Source (Kafka message / Confluent / Debezium) | Decoding step | Json field | Pretty element (K6) |
|---|---|---|---|
| topic, partition, offset | – | `topic`, `partition`, `offset` | prefix `<topic>[<partition>]@<offset>` |
| message timestamp | – | `kafka_ts_ms` | `kafka_ts=` only when there is no `source.ts_ms` (tombstone, `avro`) |
| headers | raw-bytes rule K8.3 | `headers` | not shown |
| key bytes 0 | must be `0x00`, else key is raw (F8 WARNING) | `key_format` | – |
| key bytes 1–4 | big-endian unsigned int | `key_schema_id` | – |
| key bytes 5… | AVRO binary, writer schema = SR `GET /schemas/ids/<id>` (cached per id) | `key` | `key={…}` |
| value = `null` | – | `tombstone: true`, `value_format: null`, `value_schema_id: null`, fields 12–20 absent | label `TOMBSTONE` |
| value byte 0 / length < 5 / unknown id / AVRO error | – | **no record** | **no line**; stderr ERROR (K7) |
| value bytes 1–4 | big-endian unsigned int | `value_schema_id` | `sid=<id>` |
| value bytes 5… | AVRO binary with the writer schema; unions unwrapped (K8.1) | K4.1 decides `debezium` (fields 12–20) or `avro` (`value`) | – |
| envelope `op` | – | `op` | label (K6.1) |
| envelope `before` / `after` (`["null", Value]`) | unwrap union; row record → object in writer order; `customers.city` unwrapped | `before` / `after` | per op (K6.2) |
| envelope `source` | record → object, all fields, inner unions unwrapped (`lsn`, `txId`, `snapshot`, `sequence`, `ts_us`, `ts_ns`, `xmin`) | `source` | `commit=` from `source.ts_ms` |
| envelope `ts_ms` / `ts_us` / `ts_ns` (`["null","long"]`) | unwrap | `ts_ms` / `ts_us` / `ts_ns` | not shown |
| envelope `transaction` | unwrap (`null`) | `transaction` | not shown |
| – (consumer clock) | – | `consumed_ts_ms` | not shown |
| `CONSUMER_MASK_PII=true` | K5 | masked values in `key`/`before`/`after`/`value` | same masked values |

### K5. PII masking (`CONSUMER_MASK_PII=true`, Q5 option a)

| Item | Rule |
|---|---|
| Fields | any **top-level** field named `first_name`, `last_name` or `email` inside `before`, `after` (and `value` for `avro` records), on any topic. `city` and keys are not masked (Q5 lists only the three) |
| Masked value | `"***"` + first 8 lowercase hex chars of `HMAC-SHA256(k, value)`, e.g. `"***3fa9c01b"`; `null` stays `null` |
| Key `k` | random, generated at process start, never logged or stored → no new secret. Same input gives the same mask **within one run**, so a `u` diff still shows whether `email` changed; masks differ between runs, so they cannot be joined across runs |
| Default | off (raw values, consistent with Task 2 D7) |
| Logs | stderr lines never contain row values in either mode (K7), so masking is only needed on stdout |

### K6. Pretty format – binding rules

#### K6.1 Line layout and op labels

```
<topic>[<partition>]@<offset> sid=<value_schema_id|-> <LABEL> key=<key> <time> | <payload>
```

- `<LABEL>` is left-aligned and padded to 8 characters, followed by one space (`UPDATE   key=…`, `SNAPSHOT key=…`);
  `TOMBSTONE` (9 characters) is followed by one space. AC10 greps `" <LABEL> "`.

| Record | Label | `<time>` | `<payload>` |
|---|---|---|---|
| `op = r` | `SNAPSHOT` | `commit=<source.ts_ms>` (for `r` this is the snapshot read time, Task 2 E6) | `after={…}` |
| `op = c` | `INSERT` | `commit=<source.ts_ms>` | `after={…}` |
| `op = u` | `UPDATE` | `commit=<source.ts_ms>` | changed columns, K6.2 |
| `op = d` | `DELETE` | `commit=<source.ts_ms>` | `before={…}` |
| any other `op` (`t`, `m`, unknown) | `OP:<op>` | `commit=<source.ts_ms>` | `before={…} after={…}` |
| tombstone | `TOMBSTONE` | `kafka_ts=<kafka_ts_ms>` | `(no value)` |
| `value_format = avro` | `RECORD` | `kafka_ts=<kafka_ts_ms>` | `value={…}` |

Times in `<time>` are epoch ms rendered as ISO-8601 UTC with exactly 3 fraction digits: `2026-11-26T10:02:10.700Z`
(we generate this string, so a fixed form is fine; MR3 is about parsing Debezium's strings, which are never
re-formatted).

#### K6.2 Payload rules

| Rule | Detail |
|---|---|
| Row / record rendering | `{name: value, name: value}`: field names unquoted, `: ` and `, ` separators, writer order, **no truncation** (the `...` in the block 2 example is illustration only) |
| `u` changed columns | for each field of `after` in writer order: if `before[f] != after[f]` (comparison of the decoded values as received – strings compared as strings, so `"19.90"` vs `"21.50"` is a change, no numeric parsing) print `f: <old> -> <new>`; join with `, `. Orders normally show `status` and `updated_ts` (Task 2 E6). If no field differs (an `UPDATE` that sets the same values still produces `u` under `REPLICA IDENTITY FULL`): `(no column changed)` |
| Op/image mismatch | if `before`/`after` do not match the Task 2 E6 invariant for the op (e.g. `u` with `before = null`), print `before=… after=…` in full instead of the normal payload, so nothing is hidden. Json is unchanged (it always carries both); `JSTAT` counts the violation |
| `key=` | avro: `{order_id: 1238}`; raw key: `raw:"k1"` (UTF-8) or `hex:6b31ff`; null key: `null` |
| Scalars | `null` for null; `true`/`false`; numbers as digits; strings **unquoted and verbatim** (`PAID`, `19.90`, `2026-11-25T10:01:40.5Z`), except the empty string → `""` and the string `null` → `"null"` (so they cannot be read as null); newline, tab, CR and other control characters escaped (`\n`, `\t`, `\r`, `\uXXXX`), so one record = one line |
| Nested records / arrays / maps | `{…}` / `[a, b]` with the same rules (not in use in rows) |
| Masking | K5 applies before rendering |

AC22 greps `order_id: <M>[,}]` – satisfied by both `key={order_id: M}` and `after={order_id: M, …}`.

### K7. Stderr lines the acceptance criteria rely on (binding wording)

Python `logging` format: `<ISO time> <LEVEL> <message>`. Never any row value or raw payload (PII, K5).

| Event | Level | Message (binding parts in `code`) |
|---|---|---|
| value not decodable | ERROR | `decode error topic=<t> partition=<p> offset=<o> part=value reason=<reason>`; `<reason>` ∈ `magic byte <n> != 0`, `message too short (<n> bytes)`, `unknown schema id <id>`, `avro decode error (<exception class>)`. With `CONSUMER_ON_ERROR=fail` the same line, then exit 1; the failing message is not committed, records already printed are (review N1) |
| key not decodable (value printed) | WARNING | `decode error topic=<t> partition=<p> offset=<o> part=key reason=<reason> – key printed raw` |
| new value schema id on a topic | INFO | `schema change on <topic>: value schema id <old> -> <new>` (F7). Logged only when a previous id exists for that topic in this process and differs; the first id seen per topic logs nothing; tombstones and errors do not update the last id. Same rule with `key schema id` for keys |
| exit (normal, stop condition, signal) | INFO | `summary consumed=<n> printed=<n> errors=<n> tombstones=<n> key_warnings=<n> per_topic=<topic>:<n>,…` – `consumed` = all messages read, `printed` = records on stdout (`consumed - errors`) |
| Schema Registry unreachable | WARNING | retry line with backoff; not an `errors` count (F8) |

### K8. AVRO → JSON / pretty type mapping

#### K8.1 Types used by the CDC contract (Task 2 E4/E5, connector settings ADR 0002 §5)

| AVRO type (Debezium semantic type) | Where | Json | Pretty | Rule |
|---|---|---|---|---|
| `int` | all `*_id`, `quantity`, `stock_qty`; `t3test` `id` | number | `1238` | |
| `long` | `ts_ms`/`ts_us`/`ts_ns`, `source.ts_*`, `source.lsn`, `source.txId`, `source.xmin` | number (exact Python int, no float) | `26843512` | |
| `boolean` | `is_*` | `true`/`false` | `true`/`false` | |
| `string` | names, codes, `status`, `source.*` texts | string | verbatim | |
| `string` (`decimal.handling.mode=string`, D3) | `unit_price`, `total_amount` (`NUMERIC(10,2)`), `weight_kg` (`NUMERIC(10,3)`) | **string, verbatim** (`"19.90"`, `"0.350"`) | `19.90` | never converted to float, never re-scaled (AC8 `bad_decimals`) |
| `string` (`io.debezium.time.ZonedTimestamp`) | all `*_ts` (`TIMESTAMPTZ`) | **string, verbatim**, variable fraction (`"…:40Z"`, `"…:40.5Z"`, `"…:40.123456Z"`) | verbatim | never parsed or re-formatted by the consumer (MR3) |
| `string` (`io.debezium.data.Enum`) | `source.snapshot` | string (`"true"`, `"first"`, `"last"`, `"false"`, …) | verbatim | |
| `string` (JSON text) | `source.sequence` | string (`"[\"…\",\"…\"]"`), **not** parsed into an array | verbatim | |
| `["null", T]` union | `before`, `after`, `ts_*`, `transaction`, `source.{snapshot,lsn,txId,sequence,ts_us,ts_ns,xmin}`, `customers.city` (complete list Task 2 E5) | plain `null` or plain `T` – **never** `{"long": …}` or `{"shop.public.<t>.Value": {…}}` | `null` / value | AC8 `union_wrapped = 0`. The decoder must not tag unions with branch/record names **→ ADR KA1** |
| `record` | key, `Value` row, `Source`, `Envelope` | object, writer field order | `{…}` | the record name is not shown |

Debezium semantic types are identified only by `connect.name`/`connect.parameters` in the schema. **The consumer
never interprets `connect.name`**: it prints the AVRO primitive as received (so a future `MicroTimestamp` stays a
`long`, a Debezium `Date` stays an `int`, a `Json` stays a string). Interpreting them is Task 4 silver's job (Task 2 E5).

#### K8.2 AVRO types and logical types not used today (rule fixed so that a future column does not change the record shape by accident)

| AVRO type | Json / pretty | Note |
|---|---|---|
| `float`, `double` | number; `NaN`/`±Infinity` → strings `"NaN"`, `"Infinity"`, `"-Infinity"` | |
| `bytes`, `fixed` (`binary.handling.mode=bytes`) | lowercase hex string | same rule as raw keys (K8.3) |
| `enum` | symbol string | Debezium does not emit AVRO enums with default settings |
| `array`, `map` | array / object | |
| union with several non-null branches | the branch value, unwrapped | branch name is lost; acceptable for a printer, not for bronze |
| logical `decimal` (`precise` mode, or `VariableScaleDecimal`) | plain decimal string with full scale, no exponent (`"19.90"`) | `VariableScaleDecimal` is a record `{scale, value}` and would print as an object (AC8 would flag it) – both forbidden by Task 2 E8 without a full reset |
| logical `date` | `"YYYY-MM-DD"` | appears only with `time.precision.mode=connect` |
| logical `time-millis` / `time-micros` | `"HH:MM:SS.fff"` / `"HH:MM:SS.ffffff"` | same |
| logical `timestamp-millis` / `timestamp-micros` (and `local-*`) | ISO-8601, 3 / 6 fraction digits, `Z` for UTC (no `Z` for `local-*`) | same |
| logical `uuid` | canonical string | |

AVRO logical types are rendered as above whatever Python object the library returns (custom JSON default) **→ ADR KA2**.

#### K8.3 Raw bytes (keys that are not Confluent AVRO, header values)

UTF-8 text if the bytes decode as strict UTF-8 (`format`/`key_format` = `utf8`/`raw_utf8`), otherwise lowercase hex
without prefix (`hex`/`raw_hex`). A `null` header value → `"value": null, "format": null`.

### K9. Schema evolution in the output

| Topic | Rule |
|---|---|
| No reader schema | every message is decoded with **its own writer schema** (by id). The output is never projected to the latest schema and missing fields are **not** back-filled with defaults: a record shows exactly the fields its writer schema had. Tools reading the json must treat a missing field as "not in that schema version" |
| CDC topics | Task 2 E8 unchanged: the only in-place change is "add a nullable column" → new `-value` version, new `value_schema_id`; the new field appears in `before`/`after` at its writer position (end for `ALTER TABLE ADD COLUMN`; CSV position after a `RESET_DATA`), older records lack it. One INFO change line per topic (K7). Everything else = full reset (not a consumer concern) |
| Scratch topic `t3test.events` (AC14) | subject `t3test.events-value` (`TopicNameStrategy`), global `BACKWARD`; produced without a key → no `-key` subject. v1 `{"type":"record","name":"Evt","fields":[{"name":"id","type":"int"}]}` → id A. v2 adds `{"name":"note","type":["null","string"],"default":null}` → BACKWARD-compatible, id B ≠ A. Expected json: offsets 0–1 `value_format:"avro"`, `value_schema_id:A`, `value:{"id":…}` (no `note`); offset 2 `value_schema_id:B`, `value:{"id":…,"note":…}`; offset 3 no record (ERROR `magic byte 110 != 0` – `n` of `not-avro`); offset 4 tombstone with `key_format:"raw_utf8"`, `key:"k1"`. One INFO `schema change on t3test.events: value schema id A -> B` |
| Safe on the scratch subject (accepted by SR, decoded by the consumer) | add a field **with** default; delete a field; promote `int → long`/`float`/`double`, `string ↔ bytes` |
| Rejected by SR (`BACKWARD`) | add a field without default; rename a field; narrow a type; change the record into a primitive (AC5 checks `"string"` → `is_compatible:false`) |
| Schema ids | global in SR and deduplicated: an identical schema text gets the existing id. After the AC14 cleanup (soft + permanent delete) a re-run may get new ids. **Tests compare A ≠ B, never hard-coded ids** |
| Consumer cache | per schema id for the life of the process; an id is never re-fetched (ids are immutable in SR). A permanently deleted id that is still in Kafka gives `unknown schema id` on a fresh process (ERROR, skip) – only possible on the scratch topic, which is deleted first |

### K10. Replay rule used by AC9 (current state per key from json records)

`JREPLAY` reconstructs the PostgreSQL table from the json lines of one CDC topic. Binding rule (also the reference
behaviour for the Task 4 silver MERGE, minus the LSN guard):

1. **Input:** the json lines of one topic, in file order (= offset order, 1 partition, K1). Records of other topics
   are ignored.
2. **Filter:** `tombstone = false` and `source.ts_ms ≥ GEN_START` (current key generation, Task 2 R13/I1; `GEN_START`
   = 0 after a clean start, else `source.ts_ms` of the reload's `c` event for `customer_id` 1 – helper `JGEN_START`).
3. **Key:** the tuple of the `key` object's values in field order (writer order of the key schema; json object order
   is preserved by `json.loads`). Single-column PK today.
4. **Apply in order:** `r`, `c`, `u` → `state[key] = after` (full row image, replaces, never merges); `d` →
   `state.pop(key)`. Last record per key wins **by offset order**, not by `source.ts_ms`/`lsn`.
5. **Result:** `len(state)` = PG row count; `Counter(after.status)` = orders status mix.

Why it is correct: every `r`/`c`/`u` carries the full row (`REPLICA IDENTITY FULL`), so no merge is needed; Debezium
re-sends after a crash replay a suffix in commit order, so the last record per key is still the newest; the on-demand
run has no group and prints no duplicates. Not handled (and not needed): tombstones (none in CDC, B1), `t`/`m` ops
(not produced, B7).

### K11. Compatibility with Task 4 bronze (direction; Task 2 E9)

The json record keeps everything bronze needs (`op`, `before`, `after`, `ts_ms`, `source`, Kafka coordinates, schema
id), so the consumer is a faithful preview of a bronze row:

| Json field | Bronze column (Task 2 E9) | Note |
|---|---|---|
| `op` | `cdc_op` | |
| `before`, `after` | `before`, `after` (structs) | same field names/order; decimals and timestamps are strings in both (D3) |
| `ts_ms` | `cdc_ts` | epoch ms → `TimestampType` |
| `source.ts_ms` | `cdc_source_ts` | |
| `source.lsn` / `source.txId` / `source.table` | `cdc_lsn` / `cdc_tx_id` / `cdc_table` | |
| `source.snapshot` | `cdc_is_snapshot` (`≠ "false"`) | |
| `topic` / `partition` / `offset` / `kafka_ts_ms` | `kafka_topic` / `kafka_partition` / `kafka_offset` / `kafka_ts` | rename only (K2) |
| `value_schema_id` | `kafka_value_schema_id` | |
| `key_schema_id`, `headers` | optional `kafka_key_schema_id`, `kafka_headers` | new candidates for the Task 4 model; not required |
| `key` | not stored (PK is inside `before`/`after`) | |
| `consumed_ts_ms` | – (bronze has `ingest_ts`) | |
| tombstone record | dropped before decoding (Task 2 E6) | consumer prints it, bronze drops it |
| value decode error | consumer: skip + ERROR; bronze: quarantine (Task 4 decides, Q6) | |

Forward risk for Task 4 (not a Task 3 decision): the consumer decodes each message with its own writer schema; Spark
`from_avro` takes **one** schema per expression, and AVRO binary is not self-describing, so a topic holding two value
schema ids (after an E8 evolution) cannot be decoded with a single "latest" schema. Task 4 must split by
`kafka_value_schema_id` or decode per id (MR6 below).

### K12. Model risks

| # | Risk | Mitigation |
|---|---|---|
| MR1 | The decoding library tags unions with branch/record names (as the console consumer does) | K8.1 forbids it; AC8 `union_wrapped`; unit test (AC17) **→ KA1** |
| MR2 | Library converts AVRO logical types to Python objects that `json.dumps` cannot serialise, or `Decimal` → exponent form (`0E-2`) | K8.2 rendering via a custom default; unit test; not in use today **→ KA2** |
| MR3 | Non-compact separators or sorted keys break the approved grep-based checks (AC9) | K3 serialization rules are binding |
| MR4 | stdout not UTF-8 in the container → `UnicodeEncodeError` on `Kraków` | KA4 |
| MR5 | PII copied to container logs | K5 masking switch, log rotation (F15) |
| MR6 | Multiple value schema ids per topic in Task 4 Spark (K11) | carry to the Task 4 spec / ADR |

### Issues for the analyst (approved blocks not changed)

| # | Severity | Where | Issue | Proposal |
|---|---|---|---|---|
| I1 | medium | AC9 spot check | `grep '"product_id":7'` also matches `"product_id":70`–`79` and `7xx`. Every `make test` run inserts (and deletes) one AC9 fixture product, so ids ≥ 70 appear in the topic after ~30 runs, and `tail -1` may then pick the `d` of product 70 (with `after: null`) | grep the key instead: `grep '"key":{"product_id":7}'` (K3 order and compact separators make this exact) (RESOLVED 2026-11-26 by orchestrator: AC9 now greps `"key":{"product_id":7}`) |
| I2 | low | AC14 expected output | "2 records … and `{"id":…}`" does not say where the value is | with K3: `"value_format":"avro"`, `"value":{"id":…}`; tombstone record `"key_format":"raw_utf8","key":"k1"`; ERROR reason `magic byte 110 != 0` (K7) (RESOLVED 2026-11-26 by data-architect: AC14 expected output reworded, ADR 0003 §11) |
| I3 | info | Block 4 | block 4 proposed a `kafka_*` prefix for the coordinates; the approved helpers use bare `topic`/`partition`/`offset` | model keeps the bare names (helpers are binding) and renames in bronze (K11); `kafka_ts_ms` keeps the prefix to avoid a clash with `ts_ms` |
| I4 | info | `JSTAT` | it assumes every record is `debezium`; with a pattern override that includes a non-envelope topic it raises `KeyError` | none for the ACs (default pattern); the engineer's smoke test may filter on `value_format == "debezium"` |
| I5 | info | F4 / AC13 / AC14 | the summary line is now fixed in K7 (`summary consumed=… printed=… errors=… tombstones=… key_warnings=… per_topic=…`); `errors=1 tombstones=1` and `errors=0` greps still match | none |

### Decisions for the data-architect (→ ADR 0003)

| # | Topic | Modeler requirement |
|---|---|---|
| KA1 | Decoder library behaviour | must decode with the **writer schema by id** and no reader schema, expose the key and value schema ids (bytes 1–4) for K3 fields 7/10, and return unions **unwrapped** (e.g. fastavro `return_record_name=False`; `confluent-kafka`'s `AvroDeserializer` does not return the schema id, so the header may need to be parsed by our code either way) |
| KA2 | Logical types | how logical-type objects (`Decimal`, `datetime`, `date`, `UUID`) are rendered per K8.2 (custom JSON default, or disable logical-type conversion and format the primitives) |
| KA3 | Mask key | confirm the per-process random HMAC key for K5 (no secret, no env variable) |
| KA4 | Output encoding | guarantee UTF-8 stdout in the image (`PYTHONIOENCODING=utf-8` or `C.UTF-8` locale) and line-flushed/unbuffered output (latency AC11) |
| KA5 | Env names | K-sections use the spec's names (`CONSUMER_OUTPUT`, `CONSUMER_MASK_PII`, …); if ADR 0003 renames them, the record shape does not change |

---

## 5. Acceptance and operations

### Assumptions for the commands
- Service names as in Task 2 plus **`consumer`** (assumed; devops may rename it, then the commands change). Consumer
  group `shop-cdc-printer`. Env names as proposed in F9/F12 (final names: ADR 0003; the commands follow).
- All commands run from the repo root in `bash`; `curl` and `python3` on the host, no `jq`. Host ports are the
  defaults (`9092`, `8081`); with other values in `.env`, substitute them.
- Task 2 helpers `PSQL`, `GEN_START`-style logic and the AC9 fixture statements are reused from
  `docs/specs/task-2.md` §5.

```bash
# Kafka CLI inside the broker container with a small heap (exec inherits the broker's 512 MB otherwise; Task 2 finding).
KCLI() { local tool=$1; shift; docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/$tool --bootstrap-server kafka:29092 "$@"; }

# On-demand consumer in the compose network: all matched topics from the beginning, json lines on stdout,
# exits 0 at the end offsets taken at start. $1 = optional topic regex (default: the CDC pattern).
CONSUME() { docker compose run --rm --no-deps -T -e CONSUMER_OUTPUT=json -e CONSUMER_FROM_BEGINNING=true \
  -e CONSUMER_EXIT_AT_END=true ${1:+-e CONSUMER_TOPIC_PATTERN="$1"} consumer; }

# Per-topic statistics of consumer json output. $1 = epoch ms; the latency window only covers streamed events
# committed at or after $1 (same reasoning as Task 2 AC11). Single host => one kernel clock for consumed_ts_ms and
# the Postgres commit time.
JSTAT() { python3 -c '
import sys, json, re, collections
since = int(sys.argv[1]); by = collections.defaultdict(list)
for l in sys.stdin:
    if l.startswith("{"): e = json.loads(l); by[e["topic"]].append(e)
PREC = {"unit_price": 2, "total_amount": 2, "weight_kg": 3}
for t, ev in sorted(by.items()):
    offs = [e["offset"] for e in ev]; s = sorted(offs)
    gaps = sum(1 for a, b in zip(s, s[1:]) if b > a + 1); dups = len(s) - len(set(s))
    ev = [e for e in ev if not e.get("tombstone")]
    ops = collections.Counter(e["op"] for e in ev)
    inv = sum(1 for e in ev if not ((e["op"] in ("r","c") and e["before"] is None and e["after"] is not None)
              or (e["op"] == "u" and e["before"] is not None and e["after"] is not None)
              or (e["op"] == "d" and e["before"] is not None and e["after"] is None)))
    rows = [r for e in ev for r in (e["before"], e["after"]) if r]
    wrapped = sum(1 for r in rows for v in r.values() if isinstance(v, dict))
    baddec = sum(1 for r in rows for k, p in PREC.items() if k in r and not re.fullmatch(r"-?\d+\.\d{%d}" % p, str(r[k])))
    badkey = sum(1 for e in ev if any((e["after"] or e["before"]).get(k) != v for k, v in e["key"].items()))
    lat = sorted(e["consumed_ts_ms"] - e["source"]["ts_ms"] for e in ev if e["op"] != "r" and e["source"]["ts_ms"] >= since)
    p95 = lat[int(0.95 * (len(lat) - 1))] if lat else None
    print(t, "n=%d first=%d last=%d gaps=%d dups=%d" % (len(offs), s[0], s[-1], gaps, dups), dict(sorted(ops.items())),
          "invariant_violations=%d union_wrapped=%d bad_decimals=%d bad_keys=%d latency_p95_ms=%s latency_n=%d"
          % (inv, wrapped, baddec, badkey, p95, len(lat)))' "${1:-0}"; }

# Start of the current key generation (Task 2 I1/R13), from consumer json output of shop.public.customers:
# 0 after a clean start (customer 1 last seen as r), else source.ts_ms of the reload's c event for customer_id 1.
JGEN_START() { python3 -c '
import sys, json
last = None
for l in sys.stdin:
    if not l.startswith("{"): continue
    e = json.loads(l)
    if e["topic"] == "shop.public.customers" and e.get("op") in ("r","c") and e["after"]["customer_id"] == 1: last = e
print(0 if last is None or last["op"] == "r" else last["source"]["ts_ms"])'; }

# Replays consumer json output per key for topic $1 from source.ts_ms >= $2: row count and orders status mix.
JREPLAY() { python3 -c '
import sys, json, collections
topic, since = sys.argv[1], int(sys.argv[2]); state = {}
for l in sys.stdin:
    if not l.startswith("{"): continue
    e = json.loads(l)
    if e["topic"] != topic or e.get("tombstone") or e["source"]["ts_ms"] < since: continue
    k = tuple(e["key"].values())
    if e["op"] == "d": state.pop(k, None)
    else: state[k] = e["after"]
st = collections.Counter(r["status"] for r in state.values() if "status" in r)
print(len(state), "|".join("%s=%d" % kv for kv in sorted(st.items())))' "$1" "${2:-0}"; }
```

### Acceptance criteria

| # | Criterion | Command | Expected output |
|---|---|---|---|
| AC1 | All services up and healthy, every image pinned, consumer built on the pinned Python base | `docker compose ps`; `docker compose config --images`; `grep -E '^FROM' consumer/Dockerfile`; `cat consumer/requirements.txt` | Task 2 services as before plus `consumer` `(healthy)`; `connect-init` `Exited (0)`; no `latest`, no `bitnami`; `FROM python:3.11.18-slim-trixie` (or the tag fixed in ADR 0003); every requirement pinned with `==` |
| AC2 | **Single-node KRaft cluster** (course: single node) | `KCLI kafka-metadata-quorum.sh describe --status`; `docker compose ps --services \| grep -ci zookeeper` | `LeaderId: 1`, `CurrentVoters: [1]` (one voter), `HighWatermark` > 0; `0` (no ZooKeeper) |
| AC3 | **Dual listeners** configured as designed | `docker compose exec -T kafka sh -c 'echo "$KAFKA_LISTENERS"; echo "$KAFKA_ADVERTISED_LISTENERS"'`; `docker compose port kafka 9092` | `INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093`; `INTERNAL://kafka:29092,EXTERNAL://localhost:9092`; `127.0.0.1:9092` (functional proof: AC6 in-network, AC15 from the host) |
| AC4 | **Topic contract** enforced by the broker | `KCLI kafka-topics.sh --describe --topic shop.public.orders` (repeat for `customers`, `products`); `KCLI kafka-topics.sh --describe --topic __consumer_offsets \| head -1` | each CDC topic: `PartitionCount: 1`, `ReplicationFactor: 1`, `Configs:` contains `cleanup.policy=delete` and `retention.ms=604800000`; `__consumer_offsets` `ReplicationFactor: 1` |
| AC5 | **Schema Registry manages schemas** (versions, compatibility) | `curl -s localhost:8081/subjects`; `curl -s localhost:8081/config`; `curl -s localhost:8081/subjects/shop.public.orders-value/versions`; `curl -s -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' --data '{"schema":"\"string\""}' localhost:8081/compatibility/subjects/shop.public.orders-value/versions/latest` | the 6 subjects `shop.public.{customers,products,orders}-{key,value}` (+ heartbeat subjects allowed); `{"compatibilityLevel":"BACKWARD"}`; a version list (≥ `[1]`); `{"is_compatible":false}` (a schema that breaks BACKWARD is rejected) |
| AC6 | **The long-running consumer decodes all CDC topics** (in-network, `kafka:29092`) | after the stack has run ≥ 5 min: `docker compose logs --no-log-prefix consumer \| grep -oE '^shop\.public\.[a-z]+' \| sort \| uniq -c`; `docker compose logs consumer \| grep -cE ' ERROR \|Traceback'`; `docker compose logs --no-log-prefix --tail 5 consumer` | all 3 topics with count > 0 (`orders` ≥ snapshot count); `0`; readable lines as in block 2 (op label, key, commit time, columns with values, decimals like `19.90`) – no binary, no `{"string": …}` |
| AC7 | **Completeness of a from-beginning read** | `KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -1` (record end offsets E); `CONSUME > /tmp/t3.jsonl; echo rc=$?`; `JSTAT < /tmp/t3.jsonl` | `rc=0`; for each of the 3 topics `first=0` (log start offset; `kafka-get-offsets.sh --time -2` if retention has deleted segments), `gaps=0 dups=0`, `last + 1 ≥ E` of that topic; no other topic in the output (pattern excludes heartbeat/internal); stderr summary shows `errors=0` |
| AC8 | **Fidelity of decoded values** (contract E5/E6) | after running the Task 2 AC9 fixture once (6 statements) and ≥ 5 min of simulation: `CONSUME \| JSTAT` | `orders`: `r`, `c`, `u`, `d` all > 0; `customers`, `products`: `r`, `u`, `c`, `d` > 0; for all 3 topics `invariant_violations=0 union_wrapped=0 bad_decimals=0 bad_keys=0` |
| AC9 | **Reconciliation: consumer output replayed per key = PostgreSQL** (current key generation) | `docker compose stop simulator`; `sleep 15`; `CONSUME > /tmp/t3.jsonl`; `S=$(JGEN_START < /tmp/t3.jsonl)`; per table `JREPLAY shop.public.<t> "$S" < /tmp/t3.jsonl` vs `echo "SELECT count(*) FROM <t>" \| PSQL`; orders status mix vs the Task 2 AC12 SQL; spot check: `grep '"topic":"shop.public.products"' /tmp/t3.jsonl \| grep '"key":{"product_id":7}' \| tail -1` vs `echo "SELECT unit_price, weight_kg, stock_qty, is_available FROM products WHERE product_id=7" \| PSQL`; `docker compose start simulator` | counts equal per table (customers 60, products 40, orders = PG count); orders status string identical; the last product 7 event's `after` has the same `unit_price`/`weight_kg` strings (e.g. `"21.50"`/`"0.350"`), `stock_qty` and `is_available` as PG |
| AC10 | **Readable pretty output for every op** | `docker compose run --rm --no-deps -T -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true consumer 2>/dev/null > /tmp/t3.txt`; `for l in SNAPSHOT INSERT UPDATE DELETE; do grep -m1 " $l " /tmp/t3.txt; done` | one sample line per op; `UPDATE` shows `col: old -> new` only for changed columns (orders: `status` and `updated_ts`); `DELETE` shows the full `before` with `status: CANCELLED`; each line starts with `shop.public.<t>[0]@<offset> sid=<id>`; `customers` lines show `city: null` or a plain city name |
| AC11 | **End-to-end freshness** (PG commit → printed), streamed events since T0 | `T0=$(date -u +%s%3N)`; `docker compose run --rm --no-deps -T -e CONSUMER_OUTPUT=json -e CONSUMER_MAX_SECONDS=150 -e CONSUMER_AUTO_OFFSET_RESET=latest -e CONSUMER_GROUP_ID=t3-latency-$RANDOM consumer > /tmp/lat.jsonl` (a throwaway group starting at `latest`, so only new events are read); `JSTAT "$T0" < /tmp/lat.jsonl` | `shop.public.orders … latency_n` ≥ 20 (otherwise repeat longer) and `latency_p95_ms` ≤ 5000 (Task 2 measured ~0.5 s for the CDC part) |
| AC12 | **Resume after a consumer restart**: no skipped offset, lag recovers | `docker compose stop consumer`; `KCLI kafka-consumer-groups.sh --describe --group shop-cdc-printer` (record `CURRENT-OFFSET` C of `shop.public.orders`); `sleep 60`; `T=$(date -u +%Y-%m-%dT%H:%M:%SZ)`; `docker compose start consumer`; `sleep 30`; `docker compose logs --no-log-prefix --since "$T" consumer \| grep -m1 -oE '^shop\.public\.orders\[0\]@[0-9]+'`; `KCLI kafka-consumer-groups.sh --describe --group shop-cdc-printer` | the first orders offset printed after the start = C (graceful stop committed everything; ≤ C would be an allowed at-least-once duplicate, > C is a FAIL); after 30 s `LAG` ≤ 5 on all 3 topics; `docker inspect -f '{{.State.ExitCode}}'` of the stopped container was `0` |
| AC13 | **Graceful stop** | `time docker compose stop consumer`; `docker compose logs --no-log-prefix --tail 3 consumer`; `docker compose start consumer` | stop takes < 10 s (no SIGKILL after the grace period); the last lines contain the summary `consumed=… errors=0 …` |
| AC14 | **Robustness on a scratch topic: schema evolution, tombstone, non-AVRO message** (shop topics untouched) | 1. `KCLI kafka-topics.sh --create --topic t3test.events --partitions 1 --replication-factor 1`; 2. produce 2 records with schema v1 `{"type":"record","name":"Evt","fields":[{"name":"id","type":"int"}]}` and 1 record with v2 (adds `{"name":"note","type":["null","string"],"default":null}`) via `kafka-avro-console-producer` run as a one-shot container from the SR image, not `exec` (ADR 0003 §7, F10): `docker compose run --rm --no-deps -T --entrypoint kafka-avro-console-producer schema-registry --bootstrap-server kafka:29092 --topic t3test.events --property schema.registry.url=http://schema-registry:8081 --property value.schema=…`; 3. produce, in this order, one raw text value and one `null` value (tombstone) via `kafka-console-producer.sh` (`--property parse.key=true --property key.separator=\| --property null.marker=NULL`, lines `k0\|not-avro` then `k1\|NULL`; offsets 3 and 4) (`null.marker` verified in 3.7.2, ADR 0003 §7); 4. `CONSUME '^t3test\.' > /tmp/evo.jsonl 2> /tmp/evo.err; echo rc=$?`; 5. cleanup: `KCLI kafka-topics.sh --delete --topic t3test.events`; `curl -s -X DELETE localhost:8081/subjects/t3test.events-value`; `curl -s -X DELETE 'localhost:8081/subjects/t3test.events-value?permanent=true'` | `rc=0`; `/tmp/evo.jsonl` (K3 shapes, K9): offsets 0–1 with `"value_format":"avro"`, `value_schema_id` = A and `"value":{"id":…}` (no `note`); offset 2 with a **different** `value_schema_id` B and `"value":{"id":…,"note":…}` (decoded without restart); no record for offset 3; offset 4 `"tombstone":true` with `"key_format":"raw_utf8","key":"k1"` (raw key + WARNING, F8); `/tmp/evo.err`: one INFO `schema change on t3test.events: value schema id A -> B` and one ERROR `decode error topic=t3test.events partition=0 offset=3 part=value reason=magic byte 110 != 0` (K7); summary `errors=1 tombstones=1`; after cleanup `make topics` and `make subjects` show no `t3test` entry |
| AC15 | **Host access through the EXTERNAL listener with the Python client** (dual listeners, CLAUDE.md pitfall) | `docker run --rm --network host -e KAFKA_BOOTSTRAP_SERVERS=localhost:9092 -e SCHEMA_REGISTRY_URL=http://localhost:8081 -e CONSUMER_OUTPUT=json -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true <consumer image from docker compose config --images> > /tmp/host.jsonl; echo rc=$?`; `JSTAT < /tmp/host.jsonl` | `rc=0`; 3 topics, `gaps=0 dups=0`, counts ≥ the AC7 counts (more if the simulator wrote in between); proves `localhost:9092` + `localhost:8081` work from the host network while the service uses `kafka:29092` |
| AC16 | **Config only from env; fail fast** | `docker compose run --rm --no-deps -e KAFKA_BOOTSTRAP_SERVERS= consumer; echo rc=$?`; `git grep -nE 'kafka:29092\|localhost:9092\|schema-registry:8081' -- consumer/*.py consumer/**/*.py` | `rc=2` and a one-line message naming the missing variable; the grep finds nothing in Python code (addresses only in compose / README / tests) |
| AC17 | **Unit tests** (offline, no broker) | `docker compose run --rm --no-deps --entrypoint python consumer -m unittest discover -s consumer/tests -v` (exact invocation per the engineer's README) | all pass; tests cover at least: wire-format header (magic byte, big-endian schema id, too-short message), schema cache (one SR call per id), union unwrapping, `r/c/u/d` pretty rendering incl. the `u` diff, tombstone, unknown magic byte → skip, unknown schema id (404) → error, SR unreachable → retry not skip, decimal and variable-fraction timestamp strings kept verbatim, PII masking flag |
| AC18 | **Clean start without manual steps** | `docker compose down -v && docker compose up -d --build`; wait ≤ 3 min; AC1, AC6 | all pass; the consumer started before or after the connector created the topics and picked them up via the pattern (no restart needed); nothing typed by hand |
| AC19 | **`make test` covers Task 3** | `make test` | Task 2 checks unchanged and PASS; new Task 3 lines `PASS AC2 … AC8, AC11, AC20`; `SMOKE TEST: ALL PASS`, exit 0; the Task 3 checks use the Python consumer (`CONSUME`), not `kafka-avro-console-consumer` |
| AC20 | **Resources** | during `make test`: `docker stats --no-stream`; afterwards `docker inspect -f '{{.Name}} {{.State.OOMKilled}}' $(docker compose ps -aq)` | consumer RSS < 200 MB with an explicit `mem_limit`; `schema-registry` peak < 90 % of its limit (F10); no container `OOMKilled=true` |
| AC21 | **Compose conventions and no new exposure** | `docker compose config` (consumer section); `docker compose ps --format '{{.Name}} {{.Ports}}'`; `docker inspect -f '{{json .HostConfig.LogConfig}}' $(docker compose ps -q consumer)` | consumer: `restart: unless-stopped`, network `platform`, healthcheck, `depends_on` kafka + schema-registry `service_healthy`, no `container_name`, no published port; log options with `max-size` and `max-file` |
| AC22 | **Broker / Schema Registry restart: consumer continues** | `docker compose restart kafka schema-registry`; wait until healthy + 60 s; `docker compose ps consumer`; `KCLI kafka-consumer-groups.sh --describe --group shop-cdc-printer`; `M=$(echo "SELECT max(order_id) FROM orders" \| PSQL)`; `sleep 15`; `docker compose logs --no-log-prefix --since 30s consumer \| grep -c "order_id: $M[,}]"` | consumer `(healthy)` (recovered by client retries or by `restart: unless-stopped`, documented which); `LAG` ≤ 5; count ≥ 1 (the newest order was printed); no crash loop (`RestartCount` ≤ 1) |

### Non-functional requirements

| # | Requirement |
|---|---|
| N1 | **Pinned versions:** Python base image tag, every Python package (`==`), client library ↔ broker 3.7 / SR 7.7 compatibility verified in the official docs and recorded in ADR 0003. No `:latest`, no bitnami. |
| N2 | **Compose conventions** (CLAUDE.md, ADR 0001/0002): `x-service-defaults` anchor, healthcheck, `restart: unless-stopped`, single `platform` network, no `container_name`, no `version:` key, no published port, explicit `mem_limit`, log rotation (F15). Any bind mount gets `:z`. |
| N3 | **Latency:** p95 ≤ 5 s PG commit → printed (AC11). **Freshness on start:** consumer healthy and printing ≤ 3 min after `up -d` on a clean machine (AC18). |
| N4 | **Delivery:** at-least-once for the long-running group (commit after print); 0 skipped offsets across a graceful restart (AC12); decode errors skip only the single bad message and are always logged (F8). |
| N5 | **Resources:** consumer ≤ 256 MB `mem_limit`; the whole stack stays inside the 6–8 GB laptop budget once Spark comes (Task 2 steady state ~1.9 GB for the Kafka trio). |
| N6 | **Observability:** consumer logs at INFO by default (`LOG_LEVEL`), start-up line with bootstrap servers, SR URL, pattern, group, mode; summary on exit; group lag visible with `make groups`. No alerting (out of scope). |
| N7 | **Task 2 untouched:** no change to the connector config, topics, subjects, simulator or Postgres. If a change seems needed, it goes back to the analyst as an issue first. |

### Operations / refresh
- **Refresh:** continuous; the consumer prints each event within seconds of the PG commit (N3).
- **Availability:** `restart: unless-stopped`; state = committed group offsets in Kafka (survive `down`, wiped by
  `down -v`); schema cache in memory only.
- **Runbook items** (devops-engineer → README + `docs/handovers/task-3-release.md`): watch events
  (`make consumer-logs`), one-off full read (`make consume`, `make consume-json`), host read (AC15 command), group lag
  (`make groups`), **replay the service from the beginning** (stop the service, `kafka-consumer-groups.sh
  --reset-offsets --to-earliest --group shop-cdc-printer --all-topics --execute`, start), PII masking switch, what an
  `ERROR … magic byte` line means (a non-Confluent message was skipped), group offset expiry after 7 days stopped, and
  the reminder that after `RESET_DATA` the output shows two key generations.
- **Alerts:** none. The human checks `docker compose ps`, `make groups` and `make test`.

### Out of scope (Task 3)
- Writing the decoded events anywhere (files, DB, lake) – Spark/Delta are Tasks 4–5. Unwrapping into tables (Task 4).
- Producing to Kafka from Python (the consumer only reads; AC14 produces with the Confluent/Kafka CLI tools).
- Exactly-once processing, deduplication.
- Multi-broker Kafka, TLS/SASL/ACLs, SR authentication, per-subject compatibility overrides, Kafka UI, metrics
  exporters (Task 6 or never).
- Changes to Task 2 (connector, topic settings, subjects) and to the simulator.
- Postgres-side Task 2 leftovers (L1 clean stop, L2 watchdog) – Task 6.

### Risks

| # | Risk | Impact | Mitigation / owner |
|---|---|---|---|
| R1 | Client library ↔ broker/SR version mismatch, or a library that needs native `librdkafka` without wheels for the pinned Python | build or runtime failure | ADR 0003 verifies versions and wheels for `python:3.11.18-slim-trixie` (amd64); N1 |
| R2 | Wire format parsed wrongly (forgetting the 5-byte header, little-endian id) | garbage or decode errors | F3; unit tests (AC17); AC7/AC8 on live data |
| R3 | Union values left wrapped or decimals turned into floats | wrong values in output; the same bug would later hit Task 4 | AC8 counts wrappers and checks decimal precision |
| R4 | A from-beginning test run commits offsets into the service's group and moves its position | the long-running service skips events | F9: on-demand mode uses no committed group; AC12 |
| R5 | Unbounded container logs from a chatty consumer (~25 MB/day) with PII | disk use, PII copy kept forever | log rotation (F15, AC21); `CONSUMER_MASK_PII` (Q5) |
| R6 | Schema Registry OOM when Task 2 and Task 3 checks both run JVMs in the SR container | SR restart → Connect converter retries, test flakiness | F10; AC20 |
| R7 | Host Python 3.15 cannot install the pinned libraries | native host run fails | AC15 uses the image with `--network host`; native run optional (F11) |
| R8 | Consumer started before the CDC topics exist (clean start) and a library that does not refresh pattern subscriptions | consumer prints nothing until restarted | F11 requirement; AC18 checks it on a clean start; metadata refresh interval set in ADR 0003 |
| R9 | `kafka-console-producer` `null.marker` not available in Kafka 3.7 tools | AC14 tombstone step cannot be produced that way | **Resolved** (ADR 0003 §7): `null.marker` is in the 3.7.2 tool's help text |
| R10 | Group offsets expire after 7 days of the service being stopped | re-print of the whole retained topics | runbook note; harmless for a printer |

---

## Definition of ready (checklist)

- [x] Block 1 Business goal and KPIs – filled, measurable targets
- [x] Block 2 Data needed and availability – have / to build / missing, functional requirements F1–F15
- [x] Block 3 Quality and sensitivity – known issues, PII + masking option, retention, access
- [x] Block 4 Model suggestion – entity, keys, grain, output contract direction, links to Task 2 E1–E9
- [x] Block 5 Acceptance and operations – 22 testable criteria with commands, NFRs, runbook items, out of scope, risks
- [x] Upstream exists and is released (Task 2 release PASS: topics, subjects, AVRO wire format, dual listeners)
- [x] Nothing contradicts `docs/TASKS.md` or `CLAUDE.md` (AVRO + Schema Registry, single-node KRaft, dual listeners, Python 3.11, env-only config, pinned tags)
- [x] Open questions Q1–Q9 answered by Head of Data (2026-11-26: all recommended defaults approved)
- [x] `## Data model` section filled by data-modeler
- [x] ADR 0003 for Task 3 decisions by data-architect (`docs/adr/0003-task-3-kafka-schema-registry-consumer.md`, APPROVED)

---

## Open questions for the Head of Data

| # | Question | Options | Analyst recommendation |
|---|---|---|---|
| Q1 | **How does the consumer run?** | (a) Long-running compose service (pretty output in `docker compose logs`) **plus** on-demand `docker compose run` for tests/demo **plus** host access via the same image with `--network host`; native host venv documented only. (b) On-demand only (no permanent service). (c) Host script only, like the lecturer's lab. | **(a).** Task 6 requires everything to come up with `docker compose up -d`; a permanent service makes the demo "change a row, watch the log" immediate; on-demand runs make tests deterministic; the image-based host run proves the EXTERNAL listener without depending on host Python 3.15 wheels. |
| Q2 | **Which topics?** | (a) Regex `^shop\.public\..+` (all CDC topics, future tables included, heartbeat/internal excluded), overridable by env. (b) Explicit list of the 3 topics. | **(a).** No code change when a table is added; the pattern is the same rule as the topic naming contract (E2). |
| Q3 | **Consumer group and offsets** | (a) Service group `shop-cdc-printer`, `earliest`, commit after print (at-least-once); on-demand runs from the beginning without a committed group. (b) Service with `latest` (only new events). (c) No group at all, always from the beginning. | **(a).** A new group prints the snapshot and the retained history once, then streams; restarts resume exactly (AC12); tests never disturb the service. |
| Q4 | **Output format** | (a) Pretty one-liners by default (op label, key, commit time, `u` as `col: old -> new`), JSON lines as an option. (b) JSON only. (c) Pretty with full `before` and `after` on every `u`. | **(a).** Readable in the demo, machine-checkable in tests; JSON keeps the full envelope. (c) makes every status change ~600 characters wide. |
| Q5 | **Personal data in the consumer output** | (a) Raw by default (consistent with D7), optional `CONSUMER_MASK_PII=true`, plus log rotation. (b) Masked by default, raw on request. | **(a).** Synthetic data, loopback-only stack, and the task is to show decoded values; rotation bounds the copy. Choose (b) if you want the logs treated as a shared artefact. |
| Q6 | **Undecodable message** | (a) Log ERROR, count, skip, continue (`CONSUMER_ON_ERROR=skip` default; `fail` available). (b) Stop the consumer. | **(a).** The consumer is a printer, not a system of record; stopping on one bad manual message would block the demo. Task 4 Spark decides its own policy (quarantine). |
| Q7 | **How to prove schema evolution, tombstones and bad messages live** | (a) Scratch topic `t3test.events` with Confluent/Kafka CLI producers, deleted afterwards (AC14). (b) `ALTER TABLE customers ADD COLUMN …` on the real source. (c) Unit tests only. | **(a)** plus unit tests. (b) would add a permanent subject version to `shop.public.customers-value` and touch Task 1/2 artefacts. |
| Q8 | **Scope of Kafka/SR "hardening" in Task 3** | (a) Verify + small fixes only (KRaft quorum, listeners, topic contract, SR compatibility, SR memory headroom, log rotation, Makefile/README). (b) Also TLS/SASL, Kafka UI, metrics, multi-broker. | **(a).** Task 2 already built the production-shaped broker and SR (D1); the course DoD for Task 3 is met by proving it. (b) items are Task 6 or out of scope. |
| Q9 | **Smoke test** | (a) Extend `make test` with a Task 3 section (one command checks everything). (b) Separate `make test-consumer`. | **(a)**, with the Task 3 reads done by the Python consumer (also relieves the SR memory limit, F10). |

Technical points left to design (not questions for the Head of Data): client library and versions
(`confluent-kafka` vs `kafka-python` + `fastavro`), SR client caching and retry/backoff values, how the console
consumer of Task 2 AC22 stays within SR memory (F10), pattern-subscription metadata refresh, `mem_limit` and log
rotation values, healthcheck details, final env variable names, json output field list → `data-modeler` /
`data-architect`.
