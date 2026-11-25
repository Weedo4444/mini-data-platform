# Task 2 – Capturing PostgreSQL changes with Debezium (PostgreSQL → Debezium / Kafka Connect → Kafka in AVRO)

| | |
|---|---|
| Author | `analyst` (stages 1 Discover, 2 Specify), 2026-11-25 |
| Status | **READY for design** – Specify approved by Head of Data with additions (2026-11-25), see "Decisions (Head of Data, 2026-11-25)" |
| Branch | `task-2-debezium-cdc` |
| Course guide | `docs/TASKS.md` Task 2: "Configured Debezium service in docker-compose.yml", "PostgreSQL configured with logical replication enabled", "Debezium configured to use AVRO or JSON format for messages", "Verified that changes in PostgreSQL are captured by Debezium and sent to Kafka in AVRO or JSON format" |
| Depends on | Task 1 (merged to `main`, release PASS): `docs/specs/task-1.md`, `docs/adr/0001-task-1-source-db-and-simulator.md`, `docs/handovers/task-1-release.md` |
| Next stage | `data-modeler` (fill in "Data model"), then `data-architect` (ADR 0002) |

## Discovery findings (what is in the "lake" today)

| Item | State | Consequence for Task 2 |
|---|---|---|
| `postgres` service | **Have.** `postgres:16.16-trixie`, started with `wal_level=logical`, `max_wal_senders=10`, `max_replication_slots=10`, `max_slot_wal_keep_size=1024MB`, `timezone=UTC`, named volume `pg_data`, loopback port 5432 (ADR 0001 §2, release AC2 PASS) | No Postgres restart or reconfiguration is needed. The CDC server prerequisites are already in place |
| Source tables `customers`, `products`, `orders` (schema `public`) | **Have.** Created by the simulator from the CSVs. `REPLICA IDENTITY FULL` on all three (`relreplident = f`, checked on every simulator start), identity PKs, `NUMERIC(10,2)` / `NUMERIC(10,3)` money and weight columns, `TIMESTAMPTZ` | UPDATE and DELETE events can carry full `before` images. The decimal columns hit the CLAUDE.md "bytes-encoded decimals" pitfall unless `decimal.handling.mode` is set |
| Change stream | **Have.** About 60 DML/min in `normal` mode (12–14 INSERT, 44–46 UPDATE, ~1.8 DELETE per minute, all in `orders`; `customers`/`products` only get UPDATEs). About 300/min in `demo`. One transaction per event | There is a steady, explainable stream to capture. `customers`/`products` never get INSERT or DELETE from the simulator, so their `c`/`d` events have to be produced by a manual test (AC9) |
| Simulator `RESET_DATA=true` | **Have.** Drops and recreates the 3 tables | A Debezium publication created `FOR TABLE …` loses dropped tables (flagged in ADR 0001 §3.4). Task 2 must say how capture continues (Q5, AC16) |
| Kafka broker, Schema Registry, Kafka Connect / Debezium | **Do not exist.** Not in `docker-compose.yml` | To build (scope split with Task 3: Q1) |
| `connect/`, `infra/`, `consumer/` | **Do not exist** | `connect/` (custom image, connector config, registration) and `infra/` (init / smoke test) are to be built |
| `.env.example` | Has the Postgres and simulator variables, plus MinIO placeholders. No Kafka, Connect or Schema Registry variables | Host-port variables for the new services are to be added (devops) |
| `Makefile` | `up`, `down`, `reset`, `clean-start`, `logs`, `ps`, `psql`. **No** `test` / `topics` target | The Task 1 release handover (nit 7) planned a scripted smoke test **with Task 2** (block 5, "Automation") |
| Lake (MinIO bronze / silver / gold) | Does not exist (Tasks 4–5) | Kafka topics are the only CDC store at the end of Task 2 |
| Reference `reference/debezium-tutorial.md` | Lecturer's lab: `apache/kafka:latest` with **one** `PLAINTEXT` listener advertised as `localhost:9092`, `auto.create.topics.enable=true`, `quay.io/debezium/connect:2.7` with **JSON without schemas**, connector registered by hand with `curl`, `publication.autocreate.mode=filtered`, `decimal.handling.mode=string`, `tombstones.on.delete=false`, `heartbeat.interval.ms=3000` | We follow the lab's shape (same Connect image family, same REST registration, same decimal mode), with these fixes from CLAUDE.md: pinned tags, dual listeners, AVRO + Schema Registry instead of schemaless JSON, and automatic registration instead of a manual `curl` |
| Reference `reference/kafka-tutorial.md`, `reference/kafka-spark-tutorial.md` | Single-node KRaft broker; the Spark lab maps the Spark master UI to host port **8081** | Host port 8081 is the Schema Registry default. Task 4 must remap the Spark UI (risk R7) |

---

## 1. Business goal and KPIs

**Problem / goal.** The shop database (Task 1) changes all the time, but nothing outside PostgreSQL can see those
changes. Task 2 makes every committed change (INSERT, UPDATE, DELETE) in the three shop tables available as an
**event in Kafka**, captured from the PostgreSQL write-ahead log by Debezium (log-based change data capture: no
polling, no triggers, no change to the simulator). The events are serialised in **AVRO** with their schemas managed by
**Confluent Schema Registry** (CLAUDE.md default). Each event carries the full Debezium envelope (`op`, `before`,
`after`, `source`, `ts_ms`). The task proves that the source system can be mirrored downstream **completely, in order
per key, with exact types, and without manual steps**. Bronze (Task 4/5) and the KPIs of Task 1 (orders and revenue
per day, cancellation rate) depend on that.

**Users / consumers.** The Python consumer (Task 3), the Spark streaming job (Task 4, bronze/silver/gold), and the
Head of Data in the demo ("change a row in Postgres, see the event in Kafka").

**Decisions supported.** None directly (Task 2 is plumbing). Task 2 has to keep the information that the later KPIs need:
- the cancellation history: `op=u` with `before.status → after.status = CANCELLED`, and the later purge `op=d` with the
  full old row (Task 1 M8: gold ignores purges, so the event must say what was deleted);
- exact money values (`unit_price`, `total_amount`) for revenue;
- commit time (`source.ts_ms`) and log position (`source.lsn`) for ordering and dedup in silver.

**Measurable outcome of Task 2:**

| KPI | Target | Checked by |
|---|---|---|
| Source tables captured | 3 / 3 (`customers`, `products`, `orders`), each with its own topic and AVRO subjects | AC4, AC5 |
| Completeness: Kafka replay = current PG state | 100 % (row count per table and order status distribution equal, simulator paused) | AC12 |
| Operations observed per table, decoded from AVRO by `kafka-avro-console-consumer` | `orders`: `r`, `c`, `u`, `d` from the simulator; `customers`, `products`: `r`, `u` from the simulator plus `c`, `u`, `d` from a manual test | AC7–AC9, AC22 |
| Capture after a simulator `RESET_DATA` | `c`, `u`, `d` for 3 / 3 tables, 0 manual steps | AC16 |
| `before` image on UPDATE/DELETE | present on 100 % of `u` and `d` events | AC10 |
| Decimal columns encoded as AVRO `bytes` | 0 | AC6 |
| Capture latency (commit in PG → event in Kafka), streamed events | p95 ≤ 5 s | AC11 |
| Events lost or re-snapshotted across a graceful Connect restart | 0 lost, 0 new `r` events | AC13 |
| Manual steps after `docker compose down -v && docker compose up -d --build` | 0 (connector registers itself) | AC17 |

---

## 2. Data needed and availability

### Sources and components

| Item | Owner | Location | Availability |
|---|---|---|---|
| PostgreSQL 16 `shop.public.customers / products / orders` | devops-engineer / simulator (Task 1) | compose service `postgres` | **Have** (CDC-ready, see Discovery) |
| Logical replication slot + publication for Debezium | created by the connector (or an init step – ADR) | inside `postgres` | **To build** |
| Kafka broker, single node, KRaft, dual listeners | devops-engineer | compose service `kafka` (name assumed) | **To build** (minimal, Q1) |
| Confluent Schema Registry | devops-engineer | compose service `schema-registry` | **To build** (minimal, Q1) |
| Kafka Connect + Debezium PostgreSQL connector 2.7 + Confluent AVRO converter | devops-engineer (image), data-engineer (connector config) | `connect/` (custom image built `FROM quay.io/debezium/connect:2.7.x`), compose service `connect` | **To build** |
| Automatic connector registration through the Connect REST API | data-engineer (script), devops-engineer (one-shot service) | `connect/` or `infra/`, compose service e.g. `connect-init` | **To build** |
| CDC topics `<prefix>.public.<table>` and AVRO subjects `<topic>-key` / `<topic>-value` | created by Connect / Debezium / AVRO converter at runtime | Kafka, Schema Registry | **To build** (runtime artefacts) |
| Python consumer that decodes and prints events | – | `consumer/` | **Does not exist – Task 3** (out of scope here) |
| Spark, MinIO, Delta | – | – | **Does not exist – Tasks 4–5** |

### Functional requirements

| # | Requirement |
|---|---|
| F1 | **Log-based CDC with Debezium.** The Debezium PostgreSQL connector (Debezium 2.7 line, `quay.io/debezium/connect:2.7.x` image family, exact tag pinned in the ADR) runs in Kafka Connect and reads the WAL through the built-in `pgoutput` plugin (no extra Postgres extension). Postgres keeps `wal_level=logical` and enough slots/senders (already in place: 10/10; Task 2 needs 1 slot + 1 spare). |
| F2 | **Captured tables:** exactly `public.customers`, `public.products`, `public.orders` (an explicit include list, so a future test table does not leak into Kafka). |
| F3 | **Initial snapshot, then streaming.** On first registration the connector snapshots the current rows (`op=r`) and then streams changes. It does **not** re-snapshot on later restarts (offsets are stored in Kafka). The seed rows therefore appear as `r`, not `c`. This is accepted (Q6). |
| F4 | **Full envelope in Kafka.** The value of each event keeps the Debezium envelope `before`, `after`, `op`, `ts_ms`, `source` (with at least `ts_ms`, `lsn`, `txId`, `schema`, `table`). **No `ExtractNewRecordState` unwrap in Connect**: bronze must keep `op` and `before` (CLAUDE.md, Task 1 M5/M7). Unwrapping happens in Spark (Task 4). The key of each event is the table's primary key. |
| F5 | **AVRO + Schema Registry** for key and value (Confluent wire format: magic byte + 4-byte schema id). Subjects use the default `TopicNameStrategy` (`<topic>-key`, `<topic>-value`). Schemas are registered automatically by the converter. JSON is allowed only as a fallback justified in an ADR (Q2). |
| F6 | **Exact decimals, not bytes.** `NUMERIC` columns (`unit_price`, `total_amount`, `weight_kg`) must not be AVRO `bytes`. `decimal.handling.mode=string` (ADR 0001 A6 preference, same as the lecturer's lab). `double` is **forbidden** for money (Task 1 block 3). See Q3. |
| F7 | **Before images.** UPDATE and DELETE events carry the full old row (`REPLICA IDENTITY FULL`, already set by the simulator). Task 2 adds nothing in Postgres for this; it only verifies it end to end. |
| F8 | **Topic naming:** `topic.prefix = shop` (= `POSTGRES_DB` default, proposed) → topics `shop.public.customers`, `shop.public.products`, `shop.public.orders`. Final names: data-modeler / ADR. |
| F9 | **Automatic, idempotent registration.** A one-shot step registers (or updates) the connector through the Connect REST API after Connect is healthy **and after the simulator has created the 3 tables** (a filtered publication cannot include tables that do not exist yet; risk R4). Running it again must not fail, create a second connector, or trigger a new snapshot. Use `PUT /connectors/<name>/config` (create or update), not a blind `POST`. |
| F10 | **No secrets in the repo.** The DB password reaches the connector from `.env`, for example through a Kafka Connect config provider (`EnvVarConfigProvider` / `FileConfigProvider`) or by templating at registration time. The connector JSON in git contains no password. Mechanism: ADR. |
| F11 | **Kafka minimal setup** (scope Q1): `apache/kafka` single node in KRaft combined mode (broker + controller), two listeners `INTERNAL://kafka:29092` (containers) and `EXTERNAL://localhost:9092` (host, bound to `127.0.0.1`), replication factor 1 for every internal topic (Connect `configs`/`offsets`/`status`, `__consumer_offsets`, `_schemas`), named volume for the log directory. |
| F12 | **Schema Registry minimal setup** (scope Q1): `confluentinc/cp-schema-registry`, stores schemas in Kafka (`_schemas`, RF 1), REST on `127.0.0.1:8081`, default compatibility `BACKWARD` (Task 1 M9). |
| F13 | **Capture survives `RESET_DATA=true`** on the simulator (D5): the simulator drops and re-creates the 3 tables, and the `pgoutput` publication must **not silently lose** the re-created tables. After the reset, new `c`/`u`/`d` events for all 3 tables keep reaching Kafka with **no manual step** (AC16). The architect designs the mechanism in ADR 0002 (e.g. `publication.autocreate.mode=all_tables`, or a filtered publication that is re-synced automatically). |
| F14 | **Connector-restart strategy (D10).** A simple, designed strategy brings a `FAILED` connector or task back to `RUNNING` after a Postgres / Kafka / Schema Registry restart: Debezium retry settings for retriable errors (e.g. `errors.max.retries`, `retriable.restart.connector.wait.ms`) and/or a scripted restart of FAILED instances (`POST /connectors/<name>/restart?includeTasks=true&onlyFailed=true`), run automatically or as one documented command (e.g. `make cdc-restart`). No ad-hoc REST calls typed by hand. Full resilience (watchdog, alerting) is Task 6. Verified by AC14, AC15, AC23. |

### Expected event shape (illustration; the binding mapping comes from the data-modeler)

Rendered as JSON by `kafka-avro-console-consumer` (AVRO unions are shown as `{"<type>": value}`):

```json
{"before": {"shop.public.orders.Value": {"order_id": 1238, "customer_id": 12, "product_id": 7, "quantity": 2,
            "unit_price": "19.90", "total_amount": "39.80", "status": "PAID", "payment_method": "card",
            "is_gift": false, "order_ts": "2026-11-25T10:01:02.123456Z", "updated_ts": "2026-11-25T10:01:40.5Z"}},
 "after":  {"shop.public.orders.Value": {"order_id": 1238, "...": "...", "status": "CANCELLED",
            "updated_ts": "2026-11-25T10:02:10.7Z"}},
 "source": {"version": "2.7.x.Final", "connector": "postgresql", "name": "shop", "ts_ms": 1795600930700,
            "db": "shop", "schema": "public", "table": "orders", "txId": {"long": 1234}, "lsn": {"long": 26843512}, "...": "..."},
 "op": "u", "ts_ms": {"long": 1795600931020}, "transaction": null}
```

---

## 3. Quality and sensitivity

**Known data issues and how Task 2 must treat them:**
- **Decimals.** By default Debezium sends `NUMERIC` as AVRO `bytes` with a `decimal` logical type (or as a
  `VariableScaleDecimal` struct for unconstrained `NUMERIC`). Required: `string` mode (F6), so values like `"19.90"`
  are exact and readable. Downstream casts to `DecimalType(10,2)`. AC6 checks that no value schema contains `bytes`.
- **Timestamps.** `TIMESTAMPTZ` columns arrive as ISO-8601 strings in UTC (`io.debezium.time.ZonedTimestamp`), for
  example `"2026-11-25T10:01:02.123456Z"`. This is expected. Spark parses them in Task 4.
- **Nullable column.** `customers.city` is the only nullable column. Its AVRO type is `["null","string"]`, rendered
  as `{"string": "Kraków"}` or `null`. Consumers must handle the union form.
- **Snapshot vs. history.** Changes committed **before** the connector's first snapshot are only visible as the
  resulting state (`op=r`). For example, seed cancellations purged in the first minutes before registration are gone
  without a `d` event. History in Kafka starts at the snapshot (Q6).
- **At-least-once delivery.** After a crash (not a graceful stop) Debezium can re-send events since the last committed
  offset. Consumers must be idempotent: silver MERGE keyed by PK with the `source.lsn` guard (Task 1 M7). Task 2
  requires **no loss**, but not exactly-once.
- **Deletes.** A purge produces `op=d` with the full `before` row (status `CANCELLED`). With `tombstones.on.delete=true`
  (Debezium default) a second message with the same key and a `null` value follows. Whether tombstones are emitted is
  an ADR decision (the lab disables them). Either way the `d` event itself is required.
- **Schema changes.** A schema change in PG (only through `RESET_DATA` with a changed CSV, or a manual `ALTER`)
  registers a new subject version. A new NOT NULL column is **not** BACKWARD-compatible: registration fails and the
  connector stops (Task 1 M9). Rule (unchanged from Task 1): a schema change needs a downstream reset (topics, subjects,
  and later lake paths with their checkpoints).
- **Slot invalidation.** If the connector is stopped long enough for more than `max_slot_wal_keep_size` (1 GB) of WAL to
  pile up, Postgres invalidates the slot and the connector fails. Recovery = drop the slot and the stored offsets, then
  re-snapshot (runbook item, block 5).

**Personal data (GDPR).** Events for `customers` contain `first_name`, `last_name`, `email` (personal data) and `city`
(quasi-identifier) in **both** `before` and `after`. All values are synthetic (`example.com`, RFC 2606). Masking
option: Debezium's `column.mask.hash.SHA-256.with.salt.<salt>` / `column.mask.with.N.chars` or `column.exclude.list`
could hash or drop `email` and names already at capture. **Recommendation: no masking in Kafka** (the topics are the
internal, raw, bronze-equivalent layer, and bronze must be a faithful copy). Masking is applied in silver/gold
(Task 4/5 ADR, Task 1 block 3). Access to Kafka and Schema Registry is limited by binding the host ports to
`127.0.0.1` only. Q7 asks the Head of Data to confirm this.

**Retention.**
- CDC topics: proposed Kafka default **7 days** (`retention.ms=604800000`), delete policy (not compacted). At about
  60 events/min and under 2 KB per AVRO event this is roughly 120 MB per day, well under 1 GB for the week. Bronze
  (Task 5) is the long-term, append-only history; Kafka is the transport buffer (Q8).
- Connect internal topics: `offsets` / `configs` / `status` **compacted, kept forever** (this is how offsets survive
  restarts). `_schemas`: compacted, forever.
- Everything lives on named volumes. It survives `docker compose down` and is wiped only by `down -v`.

**Access / security.**
- The connector's DB user: the existing `POSTGRES_USER` (superuser) or a dedicated replication role (Q4). ADR 0001 §2
  deferred this to Task 2.
- Secrets only from `.env` (F10). No new secret is introduced unless Q4 picks a dedicated role (then
  `DEBEZIUM_DB_PASSWORD` or similar).
- Kafka, Connect and Schema Registry run without TLS/SASL (single-host lab, ports on loopback only). This is out of
  scope and must be written down in the ADR as accepted risk.

---

## 4. Model suggestion (final model is the data-modeler's job)

- **Entity:** one **change event** per committed row change, per source table. It is not a business entity. The
  business entities stay `customer`, `product`, `order` (Task 1 M1).
- **Keys:** Kafka message key = AVRO record with the PG primary key (`{"customer_id": 5}`, `{"product_id": 7}`,
  `{"order_id": 1238}`). The key decides the partition, so all events of one row stay in order.
  Technical unique id of an event: `(source.lsn, source.txId, key)`; ordering inside a key: Kafka offset or `source.lsn`.
- **Grain:** one message per row change (`c`, `u`, `d`), one per row in the snapshot (`r`), plus an optional tombstone
  after each `d`. A multi-row transaction yields several messages that share `source.txId`. The simulator writes one
  row per transaction.
- **Value schema:** Debezium envelope `Envelope{before: Value?, after: Value?, source: Source, op: string,
  ts_ms: long?, transaction: Block?}`. `Value` has one field per PG column with the types from Task 1 M7 under
  `decimal.handling.mode=string` (int → `int`, `NUMERIC` → `string`, `BOOLEAN` → `boolean`, `TIMESTAMPTZ` → `string`
  (ZonedTimestamp), `TEXT` → `string`, nullable → `["null", T]`).
- **History needs:** Kafka is an append-only log of changes (7-day buffer, block 3). Full history lives in bronze
  (Task 5). Before images make status history (`before.status → after.status`) and price history reconstructable.
- **Naming suggestions** (modeler / architect decide): connector `shop-postgres-cdc`, `topic.prefix=shop`, topics
  `shop.public.<table>`, slot `debezium_shop`, publication `dbz_publication` (Debezium default) or
  `shop_cdc_publication`, Connect group `shop-connect`, internal topics `_connect-configs`, `_connect-offsets`,
  `_connect-status`, heartbeat topic `__debezium-heartbeat.shop` (if heartbeats are enabled).
- **Partitions:** 1 partition per CDC topic is enough (≤ 5 events/s in demo mode) and keeps the global order that the
  console checks rely on. More partitions would be safe (key-based ordering), but bring no benefit now.
- **Links to existing models:** the `## Data model` of Task 1 (M5.3 per-event table, M7 source-to-target mapping, M9
  AVRO evolution) already assumes this topic layout. Task 2 makes it concrete and binding.

## Data model

_Placeholder – to be filled in by `data-modeler` (stage 3 Design – model). Expected content:_
- _topic, key and value contract per table (final topic / subject / connector / slot / publication names);_
- _AVRO field types per column under the chosen `decimal.handling.mode`, nullability, logical types (confirm or
  correct Task 1 M7);_
- _envelope fields that bronze will keep and their target names (`cdc_op`, `cdc_source_ts`, `cdc_lsn`, `cdc_tx_id`, …);_
- _tombstone handling, snapshot `op=r` handling, dedup / ordering rule for at-least-once delivery;_
- _schema evolution rules for the subjects (confirm Task 1 M9 with the compatibility level);_
- _issues for the analyst / decisions for the data-architect._

---

## 5. Acceptance and operations

### Assumptions for the commands
- Service names: `postgres`, `simulator` (exist), `kafka`, `schema-registry`, `connect`, `connect-init` (assumed; the
  devops-engineer may rename them, and then the commands change to match). Connector name `shop-postgres-cdc`, topic
  prefix `shop`. Internal Kafka address `kafka:29092`, host address `localhost:9092`.
- All commands run from the repo root in `bash`, with the helpers below. `curl` and `python3` are on the host. `jq` is
  **not** required.

```bash
# SQL on stdin; the variables expand inside the container, so no credentials appear on the host.
PSQL() { docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tA -v ON_ERROR_STOP=1'; }

# All events of a topic as JSON lines, read for at most $2 seconds (default 30) – `timeout` is needed because the
# simulator writes all the time, so `--timeout-ms` (idle timeout) would never fire on shop.public.orders.
AVRO() { docker compose exec -T schema-registry timeout "${2:-30}" kafka-avro-console-consumer \
  --bootstrap-server kafka:29092 --property schema.registry.url=http://localhost:8081 \
  --topic "$1" --from-beginning 2>/dev/null; }

# Summary of a stream of events: count per op, u/d events without a before image, d events whose before.status is not
# CANCELLED, p95 capture latency (ts_ms - source.ts_ms) of streamed (non-snapshot) events.
CDCSTAT() { python3 -c '
import sys, json, collections
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
ev = [json.loads(l) for l in sys.stdin if l.startswith("{")]
ops = collections.Counter(e["op"] for e in ev)
nb = sum(1 for e in ev if e["op"] in ("u", "d") and un(e["before"]) is None)
bad = sum(1 for e in ev if e["op"] == "d" and "status" in (un(e["before"]) or {}) and un(e["before"])["status"] != "CANCELLED")
lat = sorted(un(e["ts_ms"]) - un(e["source"]["ts_ms"]) for e in ev if e["op"] != "r")
p95 = lat[int(0.95 * (len(lat) - 1))] if lat else None
print(dict(sorted(ops.items())), "before_null_on_u_d=%d" % nb, "d_not_cancelled=%d" % bad, "latency_p95_ms=%s" % p95)'; }

# Replays a topic into current state per key: prints the row count and the status distribution (orders only).
REPLAY() { python3 -c '
import sys, json, collections
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
state = {}
for l in sys.stdin:
    if not l.startswith("{"): continue
    e = json.loads(l); a, b = un(e["after"]), un(e["before"]); row = a or b
    k = next(iter(row.values()))          # first field = primary key (column order of the table)
    if e["op"] == "d": state.pop(k, None)
    else: state[k] = a
st = collections.Counter(r["status"] for r in state.values() if "status" in r)
print(len(state), "|".join("%s=%d" % kv for kv in sorted(st.items())))'; }
```

### Acceptance criteria

| # | Criterion | Command | Expected output |
|---|---|---|---|
| AC1 | All services are up and healthy; every image is pinned (no `:latest`, no bitnami) | `docker compose ps`; `docker compose config --images` | `postgres`, `simulator`, `kafka`, `schema-registry`, `connect` show `(healthy)`; `connect-init` has `Exited (0)`; every image has an explicit version tag, none `latest`, none `bitnami/*`; `connect` is the locally built custom image |
| AC2 | Postgres is ready for logical replication (unchanged from Task 1) | `echo "SELECT name, setting FROM pg_settings WHERE name IN ('wal_level','max_replication_slots','max_wal_senders') ORDER BY 1" \| PSQL` | `max_replication_slots\|10`, `max_wal_senders\|10`, `wal_level\|logical` |
| AC3 | The connector is registered automatically and runs with the AVRO converter | `curl -s 'localhost:8083/connectors?expand=status' \| grep -o '"state":"[A-Z]*"'`; `curl -s localhost:8083/connectors/shop-postgres-cdc/config \| grep -o '"[a-z.]*converter":"[^"]*"'` (or the worker config if the converter is set there: `docker compose exec connect env \| grep -i CONVERTER`); `echo "SELECT slot_name, plugin, active FROM pg_replication_slots" \| PSQL` | two lines `"state":"RUNNING"` (connector + task 0), exactly one connector; key and value converter `io.confluent.connect.avro.AvroConverter`; one slot, plugin `pgoutput`, active `t` |
| AC4 | One CDC topic per table plus the internal topics | `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list` | contains `shop.public.customers`, `shop.public.orders`, `shop.public.products`, `_schemas`, the 3 Connect internal topics (names per ADR); no other `shop.*` topic |
| AC5 | Key and value schemas are registered in Schema Registry | `curl -s localhost:8081/subjects`; `curl -s localhost:8081/config` | contains the 6 subjects `shop.public.{customers,products,orders}-{key,value}` (a heartbeat subject may also be present); compatibility `BACKWARD` |
| AC6 | Decimals are exact strings, not bytes; types follow the PG model | `for t in customers products orders; do echo "$t: $(curl -s localhost:8081/subjects/shop.public.$t-value/versions/latest/schema \| grep -o '"bytes"' \| wc -l)"; done`; `curl -s localhost:8081/subjects/shop.public.products-value/versions/latest/schema \| grep -oE '"name":"(unit_price\|weight_kg\|stock_qty\|is_available\|created_ts)","type":[^,}]*'` | `customers: 0`, `products: 0`, `orders: 0`; `unit_price` and `weight_kg` → `"string"`, `stock_qty` → `"int"`, `is_available` → `"boolean"`, `created_ts` → `{"type":"string"…` (ZonedTimestamp) |
| AC7 | Snapshot plus streaming for `orders`: `r`, `c`, `u`, `d` all observed (DELETE from the purge of the 8 old seed cancellations) | after at least 5 min of normal-mode simulation: `AVRO shop.public.orders 30 \| CDCSTAT` | counts for `c`, `d`, `r`, `u` all > 0 (`r` = rows of `orders` at snapshot time, about 120); `before_null_on_u_d=0`; `d_not_cancelled=0` |
| AC8 | Streaming UPDATEs for master data | `AVRO shop.public.customers 20 \| CDCSTAT`; `AVRO shop.public.products 20 \| CDCSTAT` | customers: `r` = 60, `u` > 0; products: `r` = 40, `u` > 0; `before_null_on_u_d=0` for both |
| AC9 | INSERT / UPDATE / DELETE of master data are captured (manual test; `is_active=false` / `is_available=false` so the simulator does not place an order on the test rows in between) | `PSQL <<'SQL'` with 6 statements (each autocommits): `INSERT INTO customers (first_name,last_name,email,city,country,is_active,signup_ts) VALUES ('Cdc','Test','cdc-test@example.com','Testville','PL',false,now());` `UPDATE customers SET city='Testville-2' WHERE email='cdc-test@example.com';` `DELETE FROM customers WHERE email='cdc-test@example.com';` `INSERT INTO products (sku,product_name,category,unit_price,weight_kg,stock_qty,is_available,created_ts) VALUES ('SKU-9999','CDC test','Toys',1.23,0.100,0,false,now());` `UPDATE products SET unit_price=2.34 WHERE sku='SKU-9999';` `DELETE FROM products WHERE sku='SKU-9999';` `SQL`, wait 10 s, then `AVRO shop.public.customers 20 \| grep cdc-test@example.com \| grep -o '"op":"[a-z]"'` and `AVRO shop.public.products 20 \| grep SKU-9999 \| grep -o '"op":"[a-z]"'` | customers: `"op":"c"`, `"op":"u"`, `"op":"d"` in this order; products: the same; the products `u` event shows `"unit_price":"1.23"` in `before` and `"2.34"` in `after`; afterwards `SELECT (SELECT count(*) FROM customers),(SELECT count(*) FROM products)` → `60\|40` (Task 1 AC7 still holds) |
| AC10 | `REPLICA IDENTITY FULL` gives full before images on status changes | `AVRO shop.public.orders 30 \| grep '"op":"u"' \| head -1` | `before` holds all 11 order columns; `before.status` ≠ `after.status`; only `status` and `updated_ts` differ between `before` and `after` |
| AC11 | Capture latency | after ≥ 2 min of normal-mode streaming: `AVRO shop.public.orders 30 \| CDCSTAT` | `latency_p95_ms` ≤ 5000 |
| AC12 | Completeness: replaying Kafka gives the PG state (reconciliation) | `docker compose stop simulator`; wait 15 s; for each table `AVRO shop.public.<t> 20 \| REPLAY` and compare with `echo "SELECT count(*) FROM <t>" \| PSQL`; for orders also `echo "SELECT string_agg(status \|\| '=' \|\| n, '\|' ORDER BY status) FROM (SELECT status, count(*) n FROM orders GROUP BY 1) s" \| PSQL`; then `docker compose start simulator` | per table the REPLAY count equals the PG count (customers 60, products 40, orders = PG count); the orders status string is identical on both sides |
| AC13 | Offsets survive a Connect restart: no loss, no re-snapshot | `R0=$(AVRO shop.public.orders 30 \| grep -c '"op":"r"')`; `A=$(echo "SELECT max(order_id) FROM orders" \| PSQL)`; `docker compose stop connect`; `sleep 60`; `B=$(echo "SELECT max(order_id) FROM orders" \| PSQL)`; `docker compose start connect`; wait for AC3 `RUNNING` + 30 s; `AVRO shop.public.orders 40 > /tmp/o.json`; `grep -c '"op":"r"' /tmp/o.json`; `for id in $(seq $((A+1)) $B); do grep '"op":"c"' /tmp/o.json \| grep -c "\"order_id\":$id,"; done \| sort \| uniq -c` | `B > A` (orders were inserted while Connect was down); `r` count equals `R0`; every id in `(A, B]` has exactly one `c` event (output: one line `<B-A> 1`), so none was lost or duplicated (ids purged in the meantime still have their `c`); same slot name in `pg_replication_slots` |
| AC14 | Broker and Schema Registry restart: capture continues | `docker compose restart kafka schema-registry`; wait until healthy + 60 s; AC3; `M=$(echo "SELECT max(order_id) FROM orders" \| PSQL)`; `sleep 15`; `AVRO shop.public.orders 30 \| grep '"op":"c"' \| grep -c "\"order_id\":$M,"` | connector and task `RUNNING` within 2 min, through the restart strategy of F14 (automatic, or the one documented command – no hand-typed REST call); count `1`; topics and subjects unchanged (AC4, AC5) |
| AC15 | Postgres restart: the connector recovers | `docker compose restart postgres`; wait 120 s; if the F14 strategy is a command, run it once; AC3; then the `M` check from AC14 | connector and task `RUNNING` with no hand-typed REST call; the newest order after the restart has its `c` event; `pg_replication_slots` still has exactly one slot; no new `r` events (no re-snapshot) |
| AC16 | **Capture continues after a simulator `RESET_DATA`, for all 3 tables, with no manual step (D5)** | `T=$(date -u +%s)000`; `RESET_DATA=true docker compose up -d --force-recreate simulator`; wait for `RESET_DATA=true: dropped 3 tables` and 3× `loaded`; `docker compose up -d --force-recreate simulator` (Task 1 runbook – the only commands allowed; **no** Connect / Postgres / REST command); wait 120 s; run the 6 AC9 statements again (they are the only source of `c`/`d` for master data); wait 10 s; for each table `AVRO shop.public.<t> 40 \| python3 -c 'import sys,json; [print(e["op"]) for e in map(json.loads, filter(lambda l: l.startswith("{"), sys.stdin)) if e["source"]["ts_ms"] > '"$T"']' \| sort \| uniq -c`; AC3 | for **each** of `customers`, `products`, `orders`: `c` > 0 (the seed reload is streamed as inserts + AC9 / new orders), `u` > 0 (simulation), `d` > 0 (AC9 test rows for customers/products; purge of the 8 reloaded seed cancellations for orders); connector and task `RUNNING`; `echo "SELECT count(*) FROM pg_publication_tables WHERE tablename IN ('customers','products','orders')" \| PSQL` → `3` (or `puballtables = t`). Old events stay in the topics; downstream reset rules from Task 1 block 3 apply |
| AC17 | Clean start without manual steps | `docker compose down -v && docker compose up -d --build`; wait ≤ 3 min; AC1, AC3, AC4, AC5; then after 5 min AC7 | all pass; no `curl` or other command was run by hand; `docker compose logs connect-init` shows a successful registration (HTTP 200/201) |
| AC18 | Registration is idempotent | `docker compose up -d --force-recreate connect-init` (or `docker compose run --rm connect-init`) twice; AC3; `AVRO shop.public.customers 20 \| grep -c '"op":"r"'` | exit code 0 both times; still exactly one connector, `RUNNING`; `r` count for customers still 60 (no new snapshot) |
| AC19 | Host access through the EXTERNAL listener (dual listeners, CLAUDE.md pitfall) | `docker run --rm --network host $(docker compose config --images \| grep apache/kafka) /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` | the same topic list as AC4 (proves `localhost:9092` works from the host while containers use `kafka:29092`) |
| AC20 | Host ports bound to loopback only; no secrets in the repo | `docker compose ps --format '{{.Name}} {{.Ports}}'`; `git grep -nE 'password"? *[:=] *"?[A-Za-z0-9]' -- connect infra docker-compose.yml` | every published port starts with `127.0.0.1:`; no plaintext password in committed files (only `${…}` references / config-provider placeholders) |
| AC21 | Scripted smoke test (Task 1 release nit 7) | `make test` (or `infra/smoke_test.sh`) | runs AC2–AC8, AC10–AC11 and AC22 non-interactively, prints `PASS`/`FAIL` per check, exit code 0 only when all pass |
| AC22 | **AVRO verification (Task 2 DoD, D1): `kafka-avro-console-consumer`, run from the Schema Registry container, shows decoded `c`, `u` and `d` events for all 3 tables** | after AC9 (manual master-data test) and ≥ 5 min of simulation, for each table, written out without helpers: `docker compose exec -T schema-registry timeout 40 kafka-avro-console-consumer --bootstrap-server kafka:29092 --property schema.registry.url=http://localhost:8081 --property print.key=true --topic shop.public.<t> --from-beginning 2>/dev/null \| grep -oE '"op":"[cud]"' \| sort \| uniq -c` (t = `customers`, `products`, `orders`); plus one sample line each: `… \| grep '"op":"u"' \| head -1` | for **each** table the three lines `"op":"c"`, `"op":"d"`, `"op":"u"` with counts > 0; the sample lines are readable JSON (decoded AVRO, not binary): key `{"order_id":…}` / `{"customer_id":…}` / `{"product_id":…}`, `before`/`after` with column names and values, decimals as strings like `"19.90"`. A decode failure (`Unknown magic byte`, schema id not found) fails the AC |
| AC23 | **Connector-restart strategy (D10, F14): a FAILED task is brought back** | force a failure: `docker compose stop postgres`; wait 90 s; `curl -s 'localhost:8083/connectors?expand=status' \| grep -o '"state":"[A-Z]*"'` (record the state); `docker compose start postgres`; wait for healthy; apply the F14 strategy (wait ≤ 2 min if automatic, or run the one documented command, e.g. `make cdc-restart`); AC3; the `M` check from AC14 | the recorded state is `RUNNING`, `UNASSIGNED` or `FAILED` (documented in the release handover); afterwards connector + task `RUNNING`; the newest order has its `c` event; no new `r` events; the strategy and its command are in the README runbook |

### Non-functional requirements

| # | Requirement |
|---|---|
| N1 | **Pinned versions everywhere.** Every image tag and every downloaded jar (Confluent AVRO converter and its dependencies) has an exact version, recorded with its source in ADR 0002. Kafka, Connect (Debezium 2.7 is built on a specific Kafka version), Schema Registry and the converter must be checked against each other in the official docs. No `:latest`, no bitnami. |
| N2 | **Compose conventions** (CLAUDE.md, ADR 0001): every new service has a healthcheck, `restart: unless-stopped` (the one-shot `connect-init` uses `restart: on-failure` or none, since it must exit 0), joins the single `platform` network, uses the `x-service-defaults` anchor, no `container_name`, no `version:` key; named volume for Kafka data; host ports only on `127.0.0.1`, configurable through `.env`. |
| N3 | **Start-up ordering:** `connect` waits for healthy `kafka` and `schema-registry`; `connect-init` waits for healthy `connect` **and** healthy `simulator` (tables exist, R4), and retries the REST call with backoff (Connect is often "healthy" before it accepts connector configs). |
| N4 | **Resources:** the new services together use ≤ 2.5 GB RAM with explicit heap settings (e.g. Kafka ~1 GB, Connect ~1 GB, Schema Registry ~512 MB). The whole stack must stay within the 6–8 GB laptop budget once Spark is added. |
| N5 | **Latency:** p95 ≤ 5 s from PG commit to Kafka (AC11). **Freshness on start:** connector `RUNNING` ≤ 3 min after `docker compose up -d` on a clean machine (AC17). |
| N6 | **Delivery:** at-least-once, no loss on graceful restart of `connect`, `kafka`, `schema-registry`, `postgres` (AC13–AC15). Order per key guaranteed (key = PK). |
| N7 | **Disk:** WAL held by the slot capped by `max_slot_wal_keep_size=1024MB` (already set); CDC topic retention 7 days (Q8); heartbeats enabled (`heartbeat.interval.ms`, e.g. 10 s) so the slot's confirmed LSN keeps moving. |
| N8 | **Observability:** connector state through `GET /connectors?expand=status`; Connect, Kafka and Schema Registry logs at INFO in `docker compose logs`; no `ERROR` lines in `docker compose logs connect` during a normal 10-minute run (warnings documented if unavoidable). No alerting stack (out of scope). |
| N9 | **Simulator untouched.** Task 2 does not change `simulator/` code or behaviour. If a change seems needed (e.g. for Q5), it goes back to the analyst as an issue first. |

### Operations / refresh
- **Refresh:** continuous streaming. Each committed PG transaction appears in Kafka within seconds (N5). There is no
  batch schedule.
- **Availability:** `restart: unless-stopped` on all long-running services. Connector offsets, configs and status
  are stored in Kafka topics on the Kafka volume. Schemas are stored in `_schemas`.
- **Runbook items** (devops-engineer writes them into `docs/handovers/task-2-release.md` and the README):
  connector status, the F14 restart strategy for a FAILED connector/task (and its one command, if it is not
  automatic), list topics and subjects, read
  a topic with `kafka-avro-console-consumer`, re-register the connector, **full CDC reset** (`docker compose down -v`,
  or: delete the connector, drop the slot, delete the CDC topics + subjects + Connect offsets, re-register), recovery
  after slot invalidation (`max_slot_wal_keep_size` exceeded), effect of `RESET_DATA` on Kafka (old events stay in the
  topics).
- **Alerts:** none (no monitoring stack). The human checks `docker compose ps`, the status endpoint and `make test`.

### Out of scope (Task 2)
- The Python AVRO consumer (Task 3). Task 2 verifies with `kafka-avro-console-consumer` from the Schema Registry image.
- Kafka/Schema Registry hardening beyond the minimum in F11/F12 (per-topic configs, compatibility policy per subject,
  Kafka UI, multi-broker, TLS/SASL/ACLs) – Task 3 / Task 6, or never.
- Spark, MinIO, Delta (Tasks 4–5); unwrapping of the envelope (Task 4).
- Changes to the simulator, the source schema or the seed CSVs.
- Masking of personal data in Kafka (block 3, Q7).
- Monitoring and alerting (Prometheus / Grafana / JMX exporters).

### Risks

| # | Risk | Impact | Mitigation / owner |
|---|---|---|---|
| R1 | `quay.io/debezium/connect` does not ship the Confluent AVRO converter. A custom image with the wrong jar set (converter + `kafka-schema-registry-client`, `kafka-avro-serializer`, `avro`, `common-config`, `common-utils`, Guava, …) fails at runtime with `ClassNotFoundException` | connector does not start | ADR 0002 pins the jar list and versions; the build checks that the class loads (devops); AC3 |
| R2 | Kafka listener misconfiguration (the lecturer's single `localhost:9092` listener breaks Connect inside Docker) | Connect cannot reach the broker, or host tools cannot | dual listeners F11; AC3 + AC19 |
| R3 | Replication factor 3 defaults for Connect internal topics or `_schemas` on a single broker | Connect / Schema Registry fail on first start | set RF 1 explicitly (F11); AC17 clean start |
| R4 | The connector is registered before the simulator has created the tables (filtered publication with no tables, or a snapshot of empty tables) | missing tables in the publication, no events | `connect-init` depends on healthy `simulator` (N3); ADR chooses the publication mode; AC17 |
| R5 | `RESET_DATA` drops tables, which removes them from a filtered publication | capture silently stops for the 3 tables | Q5 / F13 / AC16; ADR chooses `all_tables` or re-registration |
| R6 | After a broker or Postgres restart the Debezium task goes to `FAILED` and Kafka Connect does not restart failed tasks by itself | capture stops until someone intervenes | **Decided (D10):** a simple restart strategy is designed in Task 2 (F14: Debezium retry settings and/or a scripted restart of FAILED instances); full resilience (watchdog, alerts) is Task 6; AC14, AC15, AC23 |
| R7 | Port 8081 (Schema Registry) collides with the Spark master UI mapping in `reference/kafka-spark-tutorial.md` | Task 4 compose conflict | **Decided (D9):** Schema Registry stays on `127.0.0.1:8081`; Task 4 maps the Spark UI to another host port. Note in ADR 0002 and in the Task 4 spec |
| R8 | Slot invalidated after a long Connect outage (> 1 GB WAL) | connector FAILED, re-snapshot needed | runbook item; heartbeats (N7) |
| R9 | A non-BACKWARD schema change (Task 1 M9, NOT NULL column) | subject registration fails, connector stops | downstream-reset rule (block 3); documented in the runbook |
| R10 | AVRO JSON rendering of unions (`{"string": …}`, `{"long": …}`) surprises the Task 3/4 consumers | wrong parsing | documented in block 2/3; the data-modeler's contract lists every union field |
| R11 | Debezium 2.7 + PostgreSQL 16.16 + `pgoutput` compatibility, or a Kafka client mismatch between Connect and the broker | start-up errors | ADR verifies the support matrix in the official Debezium docs |
| R12 | RAM: three JVMs added | laptop swaps, later Spark OOM | explicit heaps (N4) |

---

## Definition of ready (checklist)

- [x] Block 1 Business goal and KPIs – filled, measurable targets
- [x] Block 2 Data needed and availability – sources, have / to build / missing, functional requirements F1–F13
- [x] Block 3 Quality and sensitivity – known issues, PII + masking option, retention, access
- [x] Block 4 Model suggestion – entity, keys, grain, history, naming
- [x] Block 5 Acceptance and operations – 23 testable criteria with commands, NFRs, runbook items, out of scope, risks
- [x] Source system exists and is CDC-ready (Task 1 release PASS: `wal_level=logical`, REPLICA IDENTITY FULL ×3)
- [x] Nothing contradicts `docs/TASKS.md` or `CLAUDE.md` (AVRO + Schema Registry default, Debezium 2.7, dual listeners, pinned tags)
- [x] Open questions answered by Head of Data (see "Decisions (Head of Data, 2026-11-25)")
- [ ] `## Data model` section filled by data-modeler
- [ ] ADR 0002 for Task 2 decisions by data-architect

---

## Decisions (Head of Data, 2026-11-25)

| # | Question | Decision | Where applied |
|---|---|---|---|
| D1 | Q1 Scope split with Task 3 | **Approved as recommended (a)**: Task 2 adds a minimal, production-shaped single-node KRaft Kafka (dual listeners, RF 1, volume, healthcheck) + Schema Registry; Task 3 adds the Python consumer and owns the Kafka/SR hardening and acceptance. **Addition:** AVRO verification stays in Task 2 (it is in the task's own DoD): `kafka-avro-console-consumer`, run from the Schema Registry container, must show decoded `c`/`u`/`d` events for all 3 tables | F11, F12; **AC22** (new), AC21 |
| D2 | Q2 Serialization | **Approved:** AVRO + Confluent Schema Registry, custom Connect image with the pinned Confluent AVRO converter jars | F5, R1, N1 |
| D3 | Q3 `decimal.handling.mode` | **Approved:** `string`; `double` forbidden | F6, AC6 |
| D4 | Q4 DB user for Debezium | **Approved:** reuse `POSTGRES_USER` in Task 2, recorded as accepted risk in ADR 0002; dedicated replication role → Task 6 hardening | Block 3 "Access" |
| D5 | Q5 Capture across `RESET_DATA` | **Approved (a), required. Addition:** the architect must solve that `RESET_DATA` drops and re-creates the tables; the `pgoutput` publication must not silently lose the re-created tables. After `RESET_DATA=true`, new `c`/`u`/`d` events keep reaching Kafka for all 3 tables with no manual step. The fallback "(b) document a full reset" is **not** allowed | F13, **AC16** (rewritten), R5 |
| D6 | Q6 History starts at the snapshot | **Approved:** accepted; simulator unchanged | F3, block 3 |
| D7 | Q7 Personal data in Kafka | **Approved:** raw in Kafka, masking in silver/gold (Task 4/5 ADR) | Block 3 |
| D8 | Q8 CDC topic retention | **Approved:** 7 days, delete policy | Block 3, N7 |
| D9 | Risk R7 port 8081 | Schema Registry stays on `127.0.0.1:8081`; the Spark UI moves to another host port in Task 4 | R7 |
| D10 | Risk R6 failed task after a restart | A **simple connector-restart strategy is designed now in Task 2** (Debezium retry settings and/or a scripted restart of FAILED connector/tasks); full resilience goes to Task 6 | **F14** (new), AC14, AC15 (adjusted), **AC23** (new), R6, runbook |

## Open questions (answered 2026-11-25 – see the Decisions table; kept for traceability)

| # | Question | Options | Analyst recommendation |
|---|---|---|---|
| Q1 | **Scope split with Task 3.** Task 2 cannot be verified without a broker and Schema Registry, but the course guide lists "Running Kafka cluster" and "Schema Registry set up" under Task 3. | (a) Task 2 adds a **minimal, production-shaped** Kafka (single-node KRaft, dual listeners, RF 1, volume, healthcheck) + Schema Registry; Task 3 adds the Python consumer and owns the Kafka/SR acceptance (host access, compatibility policy, topic settings, documentation). (b) Task 2 uses JSON without Schema Registry, and AVRO arrives in Task 3. (c) Merge Tasks 2 and 3. | **(a).** It is the only way to verify "events reach Kafka in AVRO" in Task 2 without rework, and Task 3 still has its own clear deliverable (consumer + Kafka/SR proof). The README checklist marks Kafka/SR as "introduced in Task 2, completed in Task 3". |
| Q2 | **Serialization.** | (a) AVRO + Confluent Schema Registry, with a custom Connect image that adds the Confluent converter jars. (b) AVRO with Apicurio converters (bundled in the Debezium image, `ENABLE_APICURIO_CONVERTERS`), with Confluent SR in compatibility mode. (c) JSON with schemas (fallback). | **(a)**, as CLAUDE.md defaults. It matches the course diagram (Schema Registry) and the Spark/consumer tooling (Confluent wire format). The cost is one small Dockerfile, and R1 is controlled by pinning. |
| Q3 | **`decimal.handling.mode`** (required: decimals must not be bytes). | `string` / `precise` (bytes with a decimal logical type) / `double` | **`string`**: exact, readable in the console and the consumer, same as the lecturer's lab, and preferred in ADR 0001 A6. `double` is rejected (money). |
| Q4 | **DB user for Debezium.** | (a) Reuse the existing `POSTGRES_USER` (superuser; it can create the publication and slot). (b) Dedicated role with `REPLICATION` + `SELECT` (+ publication ownership), created by an init step, with its own password in `.env`. | **(a) for Task 2**, with the trade-off (least privilege not met) written in ADR 0002 as accepted risk. (b) becomes a Task 6 hardening item: in this setup the tables are created by the simulator, so a dedicated role needs extra grants and publication handling, which adds moving parts without changing the graded result. |
| Q5 | **Must capture survive the simulator's `RESET_DATA=true` without manual steps?** | (a) Yes, required (AC16): the ADR picks `publication.autocreate.mode=all_tables` or filtered + automatic re-registration. (b) No: document that a source reset means a full reset (`docker compose down -v`). | **(a)**, because `RESET_DATA` is an official simulator feature and a silent capture stop is the worst failure mode for CDC. If the architect finds that (a) is disproportionately complex, fall back to (b) with an explicit runbook warning. |
| Q6 | **History starts at the snapshot.** Changes made before the connector's first snapshot (seed load, the first purges) appear only as their resulting state (`op=r`); their `c`/`u`/`d` events are not in Kafka. | (a) Accept. (b) Make the simulator wait until the connector is RUNNING (changes Task 1 code and couples the services). | **(a) Accept.** The snapshot is the standard Debezium start, gold already treats seed rows as existing state, and (b) would reopen Task 1. |
| Q7 | **Personal data in Kafka.** | (a) Raw (no masking) in Kafka; masking in silver/gold. (b) Hash `email` and the names in Connect (Debezium column masking). | **(a).** The topics are the raw, bronze-equivalent layer, all data is synthetic, the ports are loopback-only, and masking at capture would make bronze unfaithful. |
| Q8 | **Retention of CDC topics.** | (a) 7 days (Kafka default), delete policy. (b) Unlimited (`retention.ms=-1`), so bronze can always be rebuilt from Kafka. (c) Compacted. | **(a) 7 days.** Bronze (Task 5) is the long-term history. About 120 MB per day stays small. Compaction would remove intermediate states that bronze needs. |

Technical points left to design (not questions for the Head of Data): tombstones on delete (yes/no), heartbeat
interval and topic, snapshot mode (`initial` expected), exact names (connector, slot, publication, internal topics),
partition count, the config provider for the password, the custom image build recipe and jar versions, and the
registration mechanism (one-shot container vs. a Connect entrypoint hook) → `data-modeler` / `data-architect`.
