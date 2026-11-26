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
| F8 | **Undecodable messages (Q6).** A message whose key or value is not Confluent AVRO (magic byte ≠ 0, too short, AVRO decode error, unknown schema id): **value** → log one ERROR line with topic/partition/offset and the reason, count it, **skip** it and continue (default `CONSUMER_ON_ERROR=skip`; `fail` = exit 1 without committing, for strict runs); **key only** → print the record with the raw key (UTF-8 or hex) and a WARNING, because the value can still be shown. Schema Registry **unreachable** is not a message error: retry with backoff (no skip, no data loss) until it answers. |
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

*Placeholder – to be filled by `data-modeler` (stage 3 Design – model): binding json output contract, pretty format
rules, op labels, tombstone/error record shapes, mapping envelope field → output field, and any issues for the
analyst.*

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
| AC9 | **Reconciliation: consumer output replayed per key = PostgreSQL** (current key generation) | `docker compose stop simulator`; `sleep 15`; `CONSUME > /tmp/t3.jsonl`; `S=$(JGEN_START < /tmp/t3.jsonl)`; per table `JREPLAY shop.public.<t> "$S" < /tmp/t3.jsonl` vs `echo "SELECT count(*) FROM <t>" \| PSQL`; orders status mix vs the Task 2 AC12 SQL; spot check: `grep '"topic":"shop.public.products"' /tmp/t3.jsonl \| grep '"product_id":7' \| tail -1` vs `echo "SELECT unit_price, weight_kg, stock_qty, is_available FROM products WHERE product_id=7" \| PSQL`; `docker compose start simulator` | counts equal per table (customers 60, products 40, orders = PG count); orders status string identical; the last product 7 event's `after` has the same `unit_price`/`weight_kg` strings (e.g. `"21.50"`/`"0.350"`), `stock_qty` and `is_available` as PG |
| AC10 | **Readable pretty output for every op** | `docker compose run --rm --no-deps -T -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true consumer 2>/dev/null > /tmp/t3.txt`; `for l in SNAPSHOT INSERT UPDATE DELETE; do grep -m1 " $l " /tmp/t3.txt; done` | one sample line per op; `UPDATE` shows `col: old -> new` only for changed columns (orders: `status` and `updated_ts`); `DELETE` shows the full `before` with `status: CANCELLED`; each line starts with `shop.public.<t>[0]@<offset> sid=<id>`; `customers` lines show `city: null` or a plain city name |
| AC11 | **End-to-end freshness** (PG commit → printed), streamed events since T0 | `T0=$(date -u +%s%3N)`; `docker compose run --rm --no-deps -T -e CONSUMER_OUTPUT=json -e CONSUMER_MAX_SECONDS=150 -e CONSUMER_AUTO_OFFSET_RESET=latest -e CONSUMER_GROUP_ID=t3-latency-$RANDOM consumer > /tmp/lat.jsonl` (a throwaway group starting at `latest`, so only new events are read); `JSTAT "$T0" < /tmp/lat.jsonl` | `shop.public.orders … latency_n` ≥ 20 (otherwise repeat longer) and `latency_p95_ms` ≤ 5000 (Task 2 measured ~0.5 s for the CDC part) |
| AC12 | **Resume after a consumer restart**: no skipped offset, lag recovers | `docker compose stop consumer`; `KCLI kafka-consumer-groups.sh --describe --group shop-cdc-printer` (record `CURRENT-OFFSET` C of `shop.public.orders`); `sleep 60`; `T=$(date -u +%Y-%m-%dT%H:%M:%SZ)`; `docker compose start consumer`; `sleep 30`; `docker compose logs --no-log-prefix --since "$T" consumer \| grep -m1 -oE '^shop\.public\.orders\[0\]@[0-9]+'`; `KCLI kafka-consumer-groups.sh --describe --group shop-cdc-printer` | the first orders offset printed after the start = C (graceful stop committed everything; ≤ C would be an allowed at-least-once duplicate, > C is a FAIL); after 30 s `LAG` ≤ 5 on all 3 topics; `docker inspect -f '{{.State.ExitCode}}'` of the stopped container was `0` |
| AC13 | **Graceful stop** | `time docker compose stop consumer`; `docker compose logs --no-log-prefix --tail 3 consumer`; `docker compose start consumer` | stop takes < 10 s (no SIGKILL after the grace period); the last lines contain the summary `consumed=… errors=0 …` |
| AC14 | **Robustness on a scratch topic: schema evolution, tombstone, non-AVRO message** (shop topics untouched) | 1. `KCLI kafka-topics.sh --create --topic t3test.events --partitions 1 --replication-factor 1`; 2. produce 2 records with schema v1 `{"type":"record","name":"Evt","fields":[{"name":"id","type":"int"}]}` and 1 record with v2 (adds `{"name":"note","type":["null","string"],"default":null}`) via `kafka-avro-console-producer` (`--property value.schema=…`, broker `kafka:29092`, SR `http://localhost:8081`; run per ADR 0003 F10 so SR memory is respected); 3. produce, in this order, one raw text value and one `null` value (tombstone) via `kafka-console-producer.sh` (`--property parse.key=true --property key.separator=\| --property null.marker=NULL`, lines `k0\|not-avro` then `k1\|NULL`; offsets 3 and 4) *(verify `null.marker` in 3.7)*; 4. `CONSUME '^t3test\.' > /tmp/evo.jsonl 2> /tmp/evo.err; echo rc=$?`; 5. cleanup: `KCLI kafka-topics.sh --delete --topic t3test.events`; `curl -s -X DELETE localhost:8081/subjects/t3test.events-value`; `curl -s -X DELETE 'localhost:8081/subjects/t3test.events-value?permanent=true'` | `rc=0`; `/tmp/evo.jsonl`: 2 records with `value_schema_id` = A and `{"id":…}`, 1 record with a **different** id B and `"note"` present (decoded without restart); 1 record `"tombstone": true` with key `k1` (raw key + WARNING, F8); `/tmp/evo.err`: one INFO `schema change on t3test.events: value schema id A -> B` and one ERROR naming offset 3 and "magic byte"; summary `errors=1 tombstones=1`; after cleanup `make topics` and `make subjects` show no `t3test` entry |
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
| R9 | `kafka-console-producer` `null.marker` not available in Kafka 3.7 tools | AC14 tombstone step cannot be produced that way | verify during build; fallback: a tiny produce with the consumer image's library in a test script (test-only code) |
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
- [ ] `## Data model` section filled by data-modeler
- [ ] ADR 0003 for Task 3 decisions by data-architect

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
