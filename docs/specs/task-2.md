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
| F14 | **Connector-restart strategy (D10).** A simple, designed strategy brings a `FAILED` connector or task back to `RUNNING` after a Postgres / Kafka / Schema Registry restart: (1) **Debezium connector settings** for retriable errors of the source connection (`errors.max.retries`, `retriable.restart.connector.wait.ms`); (2) **Kafka Connect framework settings** for the converter/SMT stage (`errors.retry.timeout`, `errors.retry.delay.max.ms`); and (3) a scripted restart of FAILED instances (`POST /connectors/<name>/restart?includeTasks=true&onlyFailed=true`) as one documented command, **`make cdc-restart`** (ADR 0002 §5, §7). No ad-hoc REST calls typed by hand. Full resilience (watchdog, alerting) is Task 6. Verified by AC14, AC15, AC23. |

### Expected event shape (illustration; the binding mapping comes from the data-modeler)

Rendered as JSON by `kafka-avro-console-consumer` (AVRO unions are shown as `{"<type>": value}`). **The example is
abbreviated** (`"...": "..."` marks omitted fields, values are illustrative); the complete field list per table and
for the envelope/`source` block is in the `## Data model` section, which is binding.

```json
{"before": {"shop.public.orders.Value": {"order_id": 1238, "customer_id": 12, "product_id": 7, "quantity": 2,
            "unit_price": "19.90", "total_amount": "39.80", "status": "PAID", "payment_method": "card",
            "is_gift": false, "order_ts": "2026-11-25T10:01:02.123456Z", "updated_ts": "2026-11-25T10:01:40.5Z"}},
 "after":  {"shop.public.orders.Value": {"order_id": 1238, "...": "...", "status": "CANCELLED",
            "updated_ts": "2026-11-25T10:02:10.7Z"}},
 "source": {"version": "2.7.x.Final", "connector": "postgresql", "name": "shop", "ts_ms": 1795600930700,
            "ts_us": {"long": 1795600930700123}, "ts_ns": {"long": 1795600930700123000},
            "snapshot": {"string": "false"}, "db": "shop", "sequence": {"string": "[\"26843400\",\"26843512\"]"},
            "schema": "public", "table": "orders", "txId": {"long": 1234}, "lsn": {"long": 26843512}, "...": "..."},
 "op": "u", "ts_ms": {"long": 1795600931020}, "ts_us": {"long": 1795600931020456},
 "ts_ns": {"long": 1795600931020456000}, "transaction": null}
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

| | |
|---|---|
| Author | `data-modeler` (stage 3 Design – model), 2026-11-25 |
| Inputs | Blocks 1–5 and D1–D10 above; Task 1 `## Data model` (M2 physical model, M5.3 row-change table, M6 naming, M7 mapping, M9 evolution); ADR 0001 (§2 Postgres settings, §3.4 `RESET_DATA`, A2, A4, A6) |
| Scope | **Binding** for Task 2: the Kafka event contract (names, key, value, types, op semantics, evolution). Bronze/silver are a **direction** only, refined by the Task 4/5 spec and ADR |
| Marker | **→ ADR** = needs the data-architect's decision in ADR 0002 before build. Debezium/AVRO facts marked *(verify)* must be checked against the first registered schema during build (AC5/AC6) and corrected here if they differ |

### E1. Logical model of the event stream

The business entities stay `customer`, `product`, `order` (Task 1 M1). Task 2 adds one technical entity per source
table: the **change event**.

```
 PG table public.<table> ──(pgoutput, slot)──► Debezium ──► topic shop.public.<table>
   1 row change (committed)                                 1 message: key = PK, value = Envelope{before, after, source, op, ts_*}
```

| Item | Rule |
|---|---|
| Entity | `change_event` of `<table>` (one Kafka message) |
| Grain | one message per committed row change (`c`/`u`/`d`), one per existing row in the initial snapshot (`r`). No tombstones (E6, recommendation B1) |
| Identity of an event | logical: (`<table>`, key, `source.lsn`); physical: (topic, partition, offset). See E7 |
| History rule | **append-only event log** in Kafka, delete policy, 7-day retention (D8). Kafka is the transport buffer; the permanent history is bronze (Task 5) |
| Relationship | `orders` events reference `customers` / `products` by `customer_id` / `product_id` inside `after`/`before`. FKs are **not** enforced across topics (no cross-topic order, E7) |

### E2. Object names (binding unless the ADR overrides with a reason)

| Object | Name | Rule / why |
|---|---|---|
| Connector | `shop-postgres-cdc` | `<db>-<source system>-cdc`; Kafka-side names use `-` (Kafka convention) |
| `topic.prefix` (= Debezium logical server name = `source.name`) | `shop` | = `POSTGRES_DB` default. **Fixed literal, not `${POSTGRES_DB}`**: changing the prefix renames every topic, subject and AVRO namespace (breaking for all consumers) |
| CDC topics | `shop.public.customers`, `shop.public.products`, `shop.public.orders` | Debezium default `<prefix>.<schema>.<table>`. **No topic-routing SMT**, so the last segment is always the PG table name and maps 1:1 to `bronze/<table>` |
| Schema Registry subjects | `shop.public.<table>-key`, `shop.public.<table>-value` | `TopicNameStrategy` (F5) |
| AVRO record full names | key `shop.public.<table>.Key`; envelope `shop.public.<table>.Envelope`; row `shop.public.<table>.Value`; source `io.debezium.connector.postgresql.Source`; transaction block `event.block` *(verify)* | Debezium schema names = `<topic>.Key/Envelope/Value`; the AVRO converter splits them into namespace + name. The console renders a non-null `before`/`after` as `{"shop.public.<table>.Value": {…}}` |
| Replication slot | `shop_cdc_slot` | PG object → `snake_case`, `<prefix>_cdc_<object>` (slot names allow only `[a-z0-9_]`) |
| Publication | `shop_cdc_publication` | same pattern; not the Debezium default `dbz_publication`, so `pg_publication` shows whose it is |
| Connect group / internal topics | group `shop-connect`; `_connect-configs`, `_connect-offsets`, `_connect-status` | leading `_` marks infrastructure topics, like `_schemas` |
| Heartbeat topic (if enabled, N7) | `__debezium-heartbeat.shop` (+ subjects `__debezium-heartbeat.shop-key/-value`) | Debezium default `topic.heartbeat.prefix`; allowed by AC5 |
| Columns / fields | exactly the PG column names (Task 1 M6, `snake_case`, `_id`, `_ts`, `is_`) | no renaming in Connect; `_at` is not used |
| Technical CDC columns downstream | prefix `cdc_` (envelope / source), `kafka_` (Kafka coordinates), `ingest_` (Spark) | Task 1 M6, made concrete in E9 |

### E3. Topic contract per table

| Table | Topic | Key fields (AVRO `Key`) | Value row record (AVRO `Value`) fields, in PG ordinal order | Partitions | Retention / cleanup | Ops from the simulator | Ops from tests |
|---|---|---|---|---|---|---|---|
| `customers` | `shop.public.customers` | `customer_id: int` | 8 (E5.2) | 1 | 7 d / `delete` | `r`, `u` | `c`, `u`, `d` (AC9) |
| `products` | `shop.public.products` | `product_id: int` | 9 (E5.3) | 1 | 7 d / `delete` | `r`, `u` | `c`, `u`, `d` (AC9) |
| `orders` | `shop.public.orders` | `order_id: int` | 11 (E5.4) | 1 | 7 d / `delete` | `r`, `c`, `u`, `d` | – |

Topic settings are part of the contract (not broker defaults), so they must be set explicitly: replication factor 1,
partitions 1, `cleanup.policy=delete`, `retention.ms=604800000` (**→ ADR B9**: Connect `topic.creation.default.*` vs.
broker auto-create).

**Key schema** (example `orders`; the other two are identical in shape). The key is the PG **primary key**, not the
replica identity: `REPLICA IDENTITY FULL` changes only `before`, never the key.

```json
{"type": "record", "name": "Key", "namespace": "shop.public.orders",
 "fields": [{"name": "order_id", "type": "int"}],
 "connect.name": "shop.public.orders.Key"}
```

### E4. Value schema (Debezium envelope, PostgreSQL connector 2.7)

Envelope `shop.public.<table>.Envelope`. *(verify the exact field list against the registered schema; Debezium 2.6+
added the `ts_us`/`ts_ns` fields)*

| Field | AVRO type | Null | Meaning | Console rendering |
|---|---|---|---|---|
| `before` | `["null", Value]`, default `null` | yes | full old row (u, d); `null` for r, c | `null` or `{"shop.public.<t>.Value": {…}}` |
| `after` | `["null", Value]`, default `null` | yes | full new row (r, c, u); `null` for d | same |
| `source` | `io.debezium.connector.postgresql.Source` | **no** | provenance, see below | plain object |
| `op` | `string` | **no** | `r` / `c` / `u` / `d` (E6) | `"u"` |
| `ts_ms` | `["null","long"]` | yes | time Debezium processed the event (epoch ms) | `{"long": …}` |
| `ts_us`, `ts_ns` | `["null","long"]` | yes | same in µs / ns | `{"long": …}` |
| `transaction` | `["null", event.block]` | yes | `null` while `provide.transaction.metadata=false` (B6) | `null` |

`source` record (only the fields the model relies on are binding; others are informative):

| Field | AVRO type | Binding? | Meaning |
|---|---|---|---|
| `version`, `connector`, `name`, `db`, `schema`, `table` | `string` | `name`, `schema`, `table`: yes | `name` = `shop`; `schema` = `public`; `table` = PG table name (lineage check in bronze) |
| `ts_ms` (`ts_us`, `ts_ns` optional) | `long` | **yes** | **commit time in PG** for streamed events; read time for snapshot `r` |
| `snapshot` | `["null","string"]` (`io.debezium.data.Enum`: `true`, `first`, `first_in_data_collection`, `last_in_data_collection`, `last`, `false`, `incremental`), default `"false"` | **yes** | anything other than `false` ⇒ snapshot event |
| `lsn` | `["null","long"]` | **yes** | WAL position of the change; for `r`: the snapshot's LSN (same for all `r` of one snapshot) *(verify)* |
| `txId` | `["null","long"]` | **yes** | PG transaction id (32-bit xid widened to long; wraps around, so never unique on its own) |
| `sequence` | `["null","string"]` | informative | JSON array `["<last commit lsn>","<lsn>"]` as strings; tie-breaker if ever needed |
| `xmin` | `["null","long"]` | no | null (`xmin.fetch.interval.ms=0`) |

### E5. Source-to-target mapping (PG column → AVRO in Kafka → Spark)

#### E5.1 General type rules (connector settings assumed: `decimal.handling.mode=string` (D3), `time.precision.mode=adaptive` (B2), `binary.handling.mode=bytes`, default `schema.name.adjustment.mode`)

| PG type | AVRO type in `Value` (Debezium semantic type) | Example (console) | Spark after `from_avro` (bronze) | Used here? |
|---|---|---|---|---|
| `INTEGER` (incl. identity `BY DEFAULT`) | `int` (no default: identity is not a column DEFAULT) | `1238` | `IntegerType` | all `*_id`, `quantity`, `stock_qty` |
| `BIGINT` | `long` | `1238` | `LongType` | no (A4 range fallback only); `int → long` is a safe promotion (E8) |
| `NUMERIC(p,s)` | `string` (plain decimal text, scale kept: `"19.90"`, never `"19.9"`, never exponent) *(verify scale padding on a `.x0` value)* | `"19.90"` | `StringType` → silver `cast(DecimalType(p,s))` | `unit_price`, `total_amount`, `weight_kg` |
| `NUMERIC` without (p,s) | `string` in string mode (would be a `VariableScaleDecimal` struct in `precise`) | – | – | no (M3 always infers `(p,s)`) |
| `BOOLEAN` | `boolean` | `false` | `BooleanType` | `is_*` |
| `TEXT` | `string` | `"PAID"` | `StringType` | names, codes, status |
| `TIMESTAMPTZ` | `string`, `io.debezium.time.ZonedTimestamp`, ISO-8601 in **UTC with `Z`**, **variable fraction length** (trailing zeros dropped: `…:40Z`, `…:40.5Z`, `…:40.123456Z`). **Not affected by `time.precision.mode`** | `"2026-11-25T10:01:40.5Z"` | `StringType` → silver `to_timestamp(col)` / `cast(… as timestamp)` **without a fixed pattern** (a pattern like `.SSSSSS` would fail on the shorter forms); session TZ UTC | all `*_ts` |
| `TIMESTAMP` (without tz) | `adaptive`: `long`, `io.debezium.time.MicroTimestamp` (µs since epoch, wall clock taken as UTC); `connect` mode would give `long` + `timestamp-millis` and lose µs | – | `LongType` → `timestamp_micros(col)` | **no**; listed because the type rule must be known before a future CSV adds one |
| `DATE` | `int`, `io.debezium.time.Date` (days since epoch) | – | `IntegerType` → `date_add('1970-01-01', col)` | no |
| nullable column `T` | `["null", T]`, default `null` | `{"string":"Kraków"}` / `null` | nullable `T` | `customers.city` only |
| NOT NULL column `T` | `T` (no union) | – | `T`, nullable=false inside the struct | all others |

#### E5.2 `customers` → `shop.public.customers`

| # | PG column | PG type | Null | Key | AVRO (in `Value`) | Bronze Spark (in `before`/`after` struct) | Silver Spark (Task 1 M2) | Transformation to silver |
|---|---|---|---|---|---|---|---|---|
| 1 | `customer_id` | `INTEGER` identity | NOT NULL | PK (+ `Key`) | `int` | `IntegerType` | `IntegerType` | none |
| 2 | `first_name` | `TEXT` | NOT NULL | | `string` | `StringType` | `StringType` | PII (masking in silver/gold, D7) |
| 3 | `last_name` | `TEXT` | NOT NULL | | `string` | `StringType` | `StringType` | PII |
| 4 | `email` | `TEXT` | NOT NULL | natural key (not enforced) | `string` | `StringType` | `StringType` | PII; optional `sha2(lower(email),256)` |
| 5 | `city` | `TEXT` | **NULL** | | `["null","string"]` default `null` | `StringType` nullable | `StringType` nullable | none |
| 6 | `country` | `TEXT` | NOT NULL | | `string` | `StringType` | `StringType` | `upper()` |
| 7 | `is_active` | `BOOLEAN` | NOT NULL | | `boolean` | `BooleanType` | `BooleanType` | none |
| 8 | `signup_ts` | `TIMESTAMPTZ` | NOT NULL | | `string` (ZonedTimestamp) | `StringType` | `TimestampType` | `to_timestamp` (UTC) |

#### E5.3 `products` → `shop.public.products`

| # | PG column | PG type | Null | Key | AVRO | Bronze Spark | Silver Spark | Transformation |
|---|---|---|---|---|---|---|---|---|
| 1 | `product_id` | `INTEGER` identity | NOT NULL | PK (+ `Key`) | `int` | `IntegerType` | `IntegerType` | none |
| 2 | `sku` | `TEXT` | NOT NULL | natural key | `string` | `StringType` | `StringType` | none |
| 3 | `product_name` | `TEXT` | NOT NULL | | `string` | `StringType` | `StringType` | none |
| 4 | `category` | `TEXT` | NOT NULL | | `string` | `StringType` | `StringType` | none |
| 5 | `unit_price` | `NUMERIC(10,2)` | NOT NULL | | `string` | `StringType` | `DecimalType(10,2)` | `cast`; a value that does not cast = DQ failure, never silently null |
| 6 | `weight_kg` | `NUMERIC(10,3)` | NOT NULL | | `string` | `StringType` | `DecimalType(10,3)` | `cast` |
| 7 | `stock_qty` | `INTEGER` | NOT NULL | | `int` | `IntegerType` | `IntegerType` | none |
| 8 | `is_available` | `BOOLEAN` | NOT NULL | | `boolean` | `BooleanType` | `BooleanType` | none |
| 9 | `created_ts` | `TIMESTAMPTZ` | NOT NULL | | `string` (ZonedTimestamp) | `StringType` | `TimestampType` | `to_timestamp` |

#### E5.4 `orders` → `shop.public.orders`

| # | PG column | PG type | Null | Key | AVRO | Bronze Spark | Silver Spark | Transformation |
|---|---|---|---|---|---|---|---|---|
| 1 | `order_id` | `INTEGER` identity | NOT NULL | PK (+ `Key`) | `int` | `IntegerType` | `IntegerType` | none |
| 2 | `customer_id` | `INTEGER` | NOT NULL | FK → customers | `int` | `IntegerType` | `IntegerType` | none (no FK check at ingest, E7) |
| 3 | `product_id` | `INTEGER` | NOT NULL | FK → products | `int` | `IntegerType` | `IntegerType` | none |
| 4 | `quantity` | `INTEGER` | NOT NULL | | `int` | `IntegerType` | `IntegerType` | none |
| 5 | `unit_price` | `NUMERIC(10,2)` | NOT NULL | | `string` | `StringType` | `DecimalType(10,2)` | `cast` |
| 6 | `total_amount` | `NUMERIC(10,2)` | NOT NULL | | `string` | `StringType` | `DecimalType(10,2)` | `cast` |
| 7 | `status` | `TEXT` | NOT NULL | | `string` | `StringType` | `StringType` | none |
| 8 | `payment_method` | `TEXT` | NOT NULL | | `string` | `StringType` | `StringType` | none |
| 9 | `is_gift` | `BOOLEAN` | NOT NULL | | `boolean` | `BooleanType` | `BooleanType` | none |
| 10 | `order_ts` | `TIMESTAMPTZ` | NOT NULL | | `string` (ZonedTimestamp) | `StringType` | `TimestampType` | `to_timestamp` |
| 11 | `updated_ts` | `TIMESTAMPTZ` | NOT NULL | | `string` (ZonedTimestamp) | `StringType` | `TimestampType` | `to_timestamp` |

**Correction of Task 1 M7:** M7 left the decimal AVRO type open (`precise` → `bytes`+`decimal(10,2)` or `string`). With
D3 it is now `string` for all three NUMERIC columns. All other M7 rows are confirmed.

**Union fields a consumer must unwrap** (R10, complete list): `before`, `after`, `ts_ms`, `ts_us`, `ts_ns`,
`transaction`, `source.snapshot`, `source.lsn`, `source.txId`, `source.sequence`, `source.ts_us`, `source.ts_ns`,
`source.xmin`, and in the row record only `city` (`customers`). Every other row field is a plain value.

### E6. Operation semantics

`before`/`after` as delivered with `REPLICA IDENTITY FULL` (set on every simulator start, ADR 0001 §3.3, verified by AC10).

| `op` | Trigger | `before` | `after` | `source.snapshot` | `source.ts_ms` | Changed columns (Task 1 M5.3) |
|---|---|---|---|---|---|---|
| `r` | initial snapshot (`snapshot.mode=initial`), once per row, first registration only | `null` | full row | `first` / `true` / `last` (≠ `false`) | snapshot read time, **not** the row's creation time | – |
| `c` | INSERT (new order; seed reload after `RESET_DATA`; AC9 test rows) | `null` | full row | `false` | commit time | – |
| `u` | UPDATE | **full old row** | full new row | `false` | commit time | orders: `status`, `updated_ts` only; customers: `city` **or** `is_active`; products: `unit_price` **or** (`stock_qty` + `is_available`) |
| `d` | DELETE (orders purge; AC9 test rows) | **full old row** (orders: `status = CANCELLED`) | `null` | `false` | commit time | – |
| tombstone | after each `d` only if `tombstones.on.delete=true` | – (value is `null`, no envelope) | – | – | – | **recommended off (B1)** |
| `t` | TRUNCATE | – | – | – | – | not produced: simulator never truncates; keep Debezium default `skipped.operations=t` (B7) |
| `m` | `pg_logical_emit_message` | – | – | – | – | not used |

Rules derived from the table (consumers may rely on them; AC7/AC10 check them):
- `op ∈ {r, c}` ⇒ `before` is null and `after` is not. `op = u` ⇒ both non-null. `op = d` ⇒ `after` is null and
  `before` is not. Any other combination is a contract violation (DQ check in bronze → quarantine, not drop).
- An UPDATE that changes the PK would arrive as `d` (old key) + `c` (new key); the simulator never changes a PK
  (Task 1 M5.3), so this does not occur.
- Large values: rows are < 200 bytes, so TOAST never applies and the placeholder `__debezium_unavailable_value` cannot
  appear. Rule kept for the record: if it ever appears, the column must not overwrite silver.
- `r` vs `c`: history before the first snapshot is only visible as state (`r`, D6). Downstream treats `r` like `c`
  (upsert) and marks it with `cdc_is_snapshot = true` (E9).

**Tombstones – recommendation `tombstones.on.delete=false` (→ ADR B1).** A tombstone only matters for log compaction,
and the CDC topics use `delete` cleanup (D8), so it carries no information that the `d` event (with the full `before`)
does not already have. Enabling it would add `null` values that every consumer (Task 3 Python consumer, Spark
`from_avro`, the `CDCSTAT`/`REPLAY` helpers) must filter, and would land empty rows in bronze if forgotten. Same choice
as the lecturer's lab. If the architect enables them, bronze must drop messages with a `null` value before decoding.

### E7. Ordering, delivery and event identity

| Topic | Rule |
|---|---|
| Order per key | Guaranteed: Debezium emits in WAL commit order, the key (PK) decides the partition, and Connect's source producer defaults (`acks=all`, ordering-safe retries) are **not** overridden (→ ADR B5). With 1 partition the whole table is totally ordered |
| Partitioning caveat | The default partitioner hashes the **serialized** key, i.e. the Confluent wire bytes including the 4-byte schema id. A new key-schema version (e.g. PK `int → long`) would move the same PK to another partition. Harmless with 1 partition; a reason to keep 1 partition, and to repartition only together with a full downstream reset |
| Order across tables | **Not guaranteed** (separate topics). An `orders` `c` may be consumed before the `customers` event it references. Silver must not reject or wait on FKs at ingest; joins happen in gold |
| Transactions | Several messages can share `source.txId`. The simulator writes one row per transaction, except the seed (re)load: one transaction per table (60/40/120 `c` events with one `txId` each after a `RESET_DATA`). No consumer needs transaction boundaries (B6) |
| Delivery | at-least-once (block 3). After a crash, events since the last committed Connect offset are re-sent with **identical** `source.lsn`/`txId`/content but **new** Kafka offsets |
| Logical event id (dedup) | (`source.table`, key, `source.lsn`). Unique for streamed events (each row change has its own LSN) and for snapshot `r` events (one per key per snapshot). Not `txId` alone (shared, wraps around) and not the Kafka offset (differs for duplicates) |
| "Latest per key" rule (direction for silver) | within one partition the Kafka **offset** is the authoritative order; `source.lsn` is the replay guard (ignore an event whose `lsn` ≤ the stored `cdc_lsn` for that key). With the simulator's single writer and one row per transaction, LSN order = commit order. *Caveat for Task 4:* `r` events carry the snapshot LSN; a streamed change of the same key committed right after the snapshot has a higher LSN, so the guard holds, but this must be tested there, not assumed |
| After a `RESET_DATA` | WAL LSNs keep growing (same cluster), so the guard still works. **But** `DROP TABLE` emits **no** `d` events, and the identity sequences restart at the seed max, so keys 1121+ are re-issued for different business orders (Task 1 M4.3). Replaying the full topic therefore mixes two "generations" of keys and keeps stale keys (E8, issue I1) |
| After `docker compose down -v` | WAL LSNs restart from a low value and topics are empty again: everything downstream (bronze/silver/gold + checkpoints) must be reset too (Task 1 block 3 rule) |

### E8. Schema evolution (Schema Registry, compatibility `BACKWARD`, F12)

Subjects are registered by the converter (`auto.register.schemas=true`, default). Registering a schema identical to an
existing version returns the existing id and creates **no** new version.

| Change | Effect on subjects | BACKWARD-safe? | Required action |
|---|---|---|---|
| `RESET_DATA` with **unchanged** CSVs | same schemas → same ids, no new versions | yes | none for Kafka; downstream reset rule (I1) |
| `RESET_DATA` with a new **nullable** column (CSV column with an empty value) | `-value` v2 with `["null",T]` default `null` | yes | consumers ignore the new field until updated |
| new **NOT NULL** column (fully populated CSV column, M3) or nullable → NOT NULL | required field without default | **no** – the converter's registration is rejected, the task goes `FAILED` | full CDC + downstream reset (delete subjects, topics, offsets; lake paths + checkpoints) |
| drop a column | field removed | yes (formally) | downstream code that selects it breaks → treat as breaking |
| reorder columns (CSV header order) | field order changes | yes (AVRO resolves by name) | note: the `REPLAY` helper assumes "first field = PK" |
| `INTEGER → BIGINT` in a row or key | `int → long` | yes | key change moves partitions if > 1 (E7) |
| `NUMERIC(10,2) → (12,2)` or scale change | invisible in AVRO (`string`) | AVRO yes, data **no** | downstream cast targets must change → treat as breaking |
| change `decimal.handling.mode` (string ↔ precise) or `time.precision.mode` (affects TIMESTAMP/DATE only) | field type changes (`string` ↔ `bytes`) | **no** | forbidden without a full reset; both settings are part of this contract |
| Debezium minor upgrade adds optional `source`/envelope fields | new optional fields | yes | none; pin the Debezium version anyway (N1) |
| change `topic.prefix` / rename a table | new topics, new subjects, new namespaces | n/a (new contract) | full reset |

Rule (unchanged from Task 1 M9): the only in-place evolution is "add a nullable column". Everything else goes together
with a full downstream reset. Key subjects use the same `BACKWARD` level (global default, no per-subject override in
Task 2).

### E9. Forward-looking placement in the lake (direction for Task 4/5, not a design)

| Layer | What it holds from this contract | Why |
|---|---|---|
| Kafka `shop.public.<table>` | the full envelope, 7 days | transport buffer, replay window for a lost bronze checkpoint |
| `bronze/<table>` | one row per Kafka message (non-null value), **all** envelope information below, append-only | auditable raw copy: keeps `op`, `before` (status history, purged orders, Task 1 M8) |
| `silver/<table>` | current row per PK, Task 1 M2 types (decimal/timestamp casts from E5), `d` applied | mirror of PG |
| `gold/…` | unchanged from Task 1 M8 (star schema; `fact_orders` ignores `d`) | – |

Bronze column mapping (names follow Task 1 M6; types are what `from_avro` yields):

| Source (Kafka message) | Bronze column | Spark type | Kept in silver? |
|---|---|---|---|
| `op` | `cdc_op` | `StringType` not null | yes |
| `before` | `before` (struct of the row, E5) | `StructType` nullable | no |
| `after` | `after` (struct) | `StructType` nullable | flattened into the row columns |
| `ts_ms` | `cdc_ts` (Debezium processing time) | `TimestampType` (from epoch ms) | no |
| `source.ts_ms` | `cdc_source_ts` (commit time) | `TimestampType` | yes |
| `source.lsn` | `cdc_lsn` | `LongType` | yes (replay guard) |
| `source.txId` | `cdc_tx_id` | `LongType` | no |
| `source.snapshot` | `cdc_is_snapshot` = `snapshot ≠ 'false'` (raw value may be kept as `cdc_snapshot`) | `BooleanType` | no |
| `source.table` | `cdc_table` (lineage check: must equal the bronze path) | `StringType` | no |
| key (decoded) | not stored separately (the PK is inside `before`/`after`) | – | – |
| Kafka `topic`, `partition`, `offset`, `timestamp` | `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_ts` | `StringType`, `IntegerType`, `LongType`, `TimestampType` | no |
| value schema id (bytes 1–4 of the value) | `kafka_value_schema_id` | `IntegerType` | no – lets bronze tell schema generations apart (E8) |
| Spark | `ingest_ts`, `ingest_date` (partition column) | `TimestampType`, `DateType` | no |

### E10. Risks at model level

| # | Risk | Mitigation |
|---|---|---|
| MR1 | `RESET_DATA` drops tables without `d` events and re-issues keys → a full-topic replay (AC12, bronze → silver) keeps stale keys and merges two business orders under one key | downstream reset rule (Task 1 block 3); for checks, replay only from the reset point (I1); bronze keeps `kafka_value_schema_id` + `cdc_source_ts` so a "generation" can be identified later |
| MR2 | Silent type drift if `decimal.handling.mode` / `time.precision.mode` are left to defaults and a default changes in a Debezium upgrade | set both explicitly in the connector JSON (B2, D3) |
| MR3 | ZonedTimestamp strings with variable fraction length parsed with a fixed pattern in Task 3/4 → nulls | rule in E5.1; Task 4 test with `…:40Z`, `…:40.5Z`, `…:40.123456Z` |
| MR4 | More partitions later + key-schema change → per-key order broken | 1 partition; repartition only with full reset (E7) |
| MR5 | PII (`first_name`, `last_name`, `email`, `city`) in both `before` and `after` of every `customers` event, kept 7 days | accepted (D7); loopback-only ports; masking in silver/gold |

### Issues for the analyst (approved blocks not changed)

| # | Severity | Where | Issue | Proposal |
|---|---|---|---|---|
| I1 | medium | AC12 vs AC16 (and the runbook) | After AC16 (`RESET_DATA`), `REPLAY` over the whole topic counts stale orders (ids issued before the reset that no longer exist, since `DROP TABLE` emits no `d`) and mixes re-issued keys, so AC12 fails if it runs after AC16 | State the order (AC12 before AC16), or make AC12 replay only events with `source.ts_ms` ≥ the reset timestamp (the seed reload arrives as `c` after that point, so the replay is complete). Add to the runbook: "after `RESET_DATA` the topics contain two key generations" |
| I2 | low | F4, block 2 example, `CDCSTAT` | Debezium 2.7 also emits `ts_us`/`ts_ns` (envelope and `source`) and `source.snapshot`/`sequence`. Nothing breaks, but the example looks complete when it is not | Add "…" or a pointer to E4; no AC change |
| I3 | info | AC6 | Expected rendering confirmed: `unit_price`/`weight_kg` → `"string"`, `stock_qty` → `"int"`, `is_available` → `"boolean"`, `created_ts` → `{"type":"string",…"io.debezium.time.ZonedTimestamp"…}` | none |
| I4 | info | Block 4 naming suggestions | Slot/publication names fixed in E2 as `shop_cdc_slot` / `shop_cdc_publication` (instead of `debezium_shop` / `dbz_publication`) | none, unless the ADR overrides |

### Decisions for the data-architect (→ ADR 0002)

| # | Topic | Modeler recommendation |
|---|---|---|
| B1 | Tombstones | `tombstones.on.delete=false` (E6) |
| B2 | `time.precision.mode` | `adaptive` (the default), set **explicitly**. It does not affect `TIMESTAMPTZ` (always ZonedTimestamp); it fixes the rule for any future `TIMESTAMP`/`DATE` column (µs kept). `connect` is rejected (loses µs) |
| B3 | Names | as in E2 (connector, prefix, slot, publication, group, internal topics, heartbeat topic) |
| B4 | Publication mode for `RESET_DATA` (F13) | model-neutral: whichever mode, `table.include.list=public.customers,public.products,public.orders` stays the filter for what reaches Kafka (F2); `all_tables` (`FOR ALL TABLES`) needs a superuser, which D4 provides |
| B5 | Producer ordering | do not override Connect's source-producer ordering defaults; 1 partition per CDC topic (E7) |
| B6 | Transaction metadata | `provide.transaction.metadata=false` (`transaction` stays `null`; no `shop.transaction` topic) |
| B7 | Skipped operations | keep the default `skipped.operations=t` (no TRUNCATE events) |
| B8 | Key/value converter | `io.confluent.connect.avro.AvroConverter` for **both** key and value, `TopicNameStrategy`, `auto.register.schemas=true`; global compatibility `BACKWARD` |
| B9 | Topic settings | create the CDC topics with explicit RF 1, 1 partition, `cleanup.policy=delete`, `retention.ms=604800000` (e.g. Connect `topic.creation.default.*`), not relying on broker auto-create defaults |
| B10 | Snapshot | `snapshot.mode=initial` (F3); a re-snapshot (slot loss, runbook) produces a new set of `r` events, and downstream treats them as upserts |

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
# CANCELLED, p95 capture latency (ts_ms - source.ts_ms) of streamed (non-snapshot) events. Op counts cover the whole
# topic; the latency window covers only events committed at or after $1 (epoch ms, default 0 = whole topic), so events
# delayed by earlier outage tests (AC13-AC15, AC23; kept 7 days) do not distort AC11. latency_n = events in the window.
# Clock assumption: $1 comes from the host clock (`date`), source.ts_ms is the Postgres commit time; on this single
# host both containers and the host share one kernel clock, so the comparison is valid (no NTP skew between machines).
CDCSTAT() { python3 -c '
import sys, json, collections
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
since = int(sys.argv[1])
ev = [json.loads(l) for l in sys.stdin if l.startswith("{")]
ops = collections.Counter(e["op"] for e in ev)
nb = sum(1 for e in ev if e["op"] in ("u", "d") and un(e["before"]) is None)
bad = sum(1 for e in ev if e["op"] == "d" and "status" in (un(e["before"]) or {}) and un(e["before"])["status"] != "CANCELLED")
lat = sorted(un(e["ts_ms"]) - un(e["source"]["ts_ms"]) for e in ev if e["op"] != "r" and un(e["source"]["ts_ms"]) >= since)
p95 = lat[int(0.95 * (len(lat) - 1))] if lat else None
print(dict(sorted(ops.items())), "before_null_on_u_d=%d" % nb, "d_not_cancelled=%d" % bad, "latency_p95_ms=%s" % p95, "latency_n=%d" % len(lat))' "${1:-0}"; }

# Start of the current key generation in ms (I1): RESET_DATA drops the tables WITHOUT d events and re-issues the
# same keys (order ids restart after 1120), so a full-topic replay would mix two generations. The seed reload
# inserts customers first, so the latest r/c event of customer_id 1 marks the start of the current generation:
# op=r (clean start, snapshot, one generation only) -> 0; op=c (reload after a RESET_DATA) -> its source.ts_ms.
GEN_START() { AVRO shop.public.customers 20 | python3 -c '
import sys, json
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
last = None
for l in sys.stdin:
    if not l.startswith("{"): continue
    e = json.loads(l); a = un(e["after"])
    if e["op"] in ("r", "c") and a and a["customer_id"] == 1: last = e
print(0 if last is None or last["op"] == "r" else un(last["source"]["ts_ms"]))'; }

# Replays a topic into current state per key, using only events with source.ts_ms >= $1 (default 0 = all):
# prints the row count and the status distribution (orders only).
REPLAY() { python3 -c '
import sys, json, collections
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
since = int(sys.argv[1]); state = {}
for l in sys.stdin:
    if not l.startswith("{"): continue
    e = json.loads(l)
    if un(e["source"]["ts_ms"]) < since: continue
    a, b = un(e["after"]), un(e["before"]); row = a or b
    k = next(iter(row.values()))          # first field = primary key (column order of the table)
    if e["op"] == "d": state.pop(k, None)
    else: state[k] = a
st = collections.Counter(r["status"] for r in state.values() if "status" in r)
print(len(state), "|".join("%s=%d" % kv for kv in sorted(st.items())))' "${1:-0}"; }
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
| AC7 | Snapshot plus streaming for `orders`: `r`, `c`, `u`, `d` all observed (DELETE from the purge of the 8 old seed cancellations) | after at least 5 min of normal-mode simulation: `AVRO shop.public.orders 30 \| CDCSTAT` | counts for `c`, `d`, `r`, `u` all > 0. `r` = rows of `orders` at snapshot time: on a clean start `r` ≥ the number of seed rows still present (e.g. 121 observed = 120 seed + 1 order inserted before the snapshot; seed purges in the first minutes can lower it slightly), and `r` is larger when the connector is registered later on a stack that has been running; `before_null_on_u_d=0`; `d_not_cancelled=0` |
| AC8 | Streaming UPDATEs for master data | `AVRO shop.public.customers 20 \| CDCSTAT`; `AVRO shop.public.products 20 \| CDCSTAT` | customers: `r` = 60, `u` > 0; products: `r` = 40, `u` > 0; `before_null_on_u_d=0` for both |
| AC9 | INSERT / UPDATE / DELETE of master data are captured (manual test; `is_active=false` / `is_available=false` so the simulator does not place an order on the test rows in between) | `PSQL <<'SQL'` with 6 statements (each autocommits): `INSERT INTO customers (first_name,last_name,email,city,country,is_active,signup_ts) VALUES ('Cdc','Test','cdc-test@example.com','Testville','PL',false,now());` `UPDATE customers SET city='Testville-2' WHERE email='cdc-test@example.com';` `DELETE FROM customers WHERE email='cdc-test@example.com';` `INSERT INTO products (sku,product_name,category,unit_price,weight_kg,stock_qty,is_available,created_ts) VALUES ('SKU-9999','CDC test','Toys',1.23,0.100,0,false,now());` `UPDATE products SET unit_price=2.34 WHERE sku='SKU-9999';` `DELETE FROM products WHERE sku='SKU-9999';` `SQL`, wait 10 s, then `AVRO shop.public.customers 20 \| grep cdc-test@example.com \| grep -o '"op":"[a-z]"'` and `AVRO shop.public.products 20 \| grep SKU-9999 \| grep -o '"op":"[a-z]"'` | customers: `"op":"c"`, `"op":"u"`, `"op":"d"` in this order; products: the same; the products `u` event shows `"unit_price":"1.23"` in `before` and `"2.34"` in `after`; afterwards `SELECT (SELECT count(*) FROM customers),(SELECT count(*) FROM products)` → `60\|40` (Task 1 AC7 still holds) |
| AC10 | `REPLICA IDENTITY FULL` gives full before images on status changes | `AVRO shop.public.orders 30 \| grep '"op":"u"' \| head -1` | `before` holds all 11 order columns; `before.status` ≠ `after.status`; only `status` and `updated_ts` differ between `before` and `after` |
| AC11 | Capture latency, measured only over events committed since the test started (not the whole topic) | `T0=$(date -u +%s%3N)`; let the simulator run ≥ 2 min in normal mode (connector `RUNNING`, no outage in the window); `AVRO shop.public.orders 30 \| CDCSTAT "$T0"` | `latency_n` ≥ 20 (otherwise the window is too short – repeat); `latency_p95_ms` ≤ 5000. Events delayed by earlier outage tests stay in the topic for 7 days but fall outside the `T0` window. Clock: `T0` is host time, `source.ts_ms` is the Postgres commit time – the same kernel clock on a single host (see the CDCSTAT comment) |
| AC12 | Completeness: replaying Kafka (current key generation only) gives the PG state (reconciliation). Valid in any order relative to AC16, including after a `RESET_DATA` (I1) | `docker compose stop simulator`; wait 15 s; `S=$(GEN_START)`; for each table `AVRO shop.public.<t> 20 \| REPLAY "$S"` and compare with `echo "SELECT count(*) FROM <t>" \| PSQL`; for orders also `echo "SELECT string_agg(status \|\| '=' \|\| n, '\|' ORDER BY status) FROM (SELECT status, count(*) n FROM orders GROUP BY 1) s" \| PSQL`; then `docker compose start simulator` | `S` = `0` after a clean start, or the epoch-ms of the seed reload after a `RESET_DATA`; per table the REPLAY count equals the PG count (customers 60, products 40, orders = PG count); the orders status string is identical on both sides |
| AC13 | Offsets survive a Connect restart: no loss, no re-snapshot | `R0=$(AVRO shop.public.orders 30 \| grep -c '"op":"r"')`; `A=$(echo "SELECT max(order_id) FROM orders" \| PSQL)`; `docker compose stop connect`; `sleep 60`; `B=$(echo "SELECT max(order_id) FROM orders" \| PSQL)`; `docker compose start connect`; wait for AC3 `RUNNING` + 30 s; `AVRO shop.public.orders 40 > /tmp/o.json`; `grep -c '"op":"r"' /tmp/o.json`; `for id in $(seq $((A+1)) $B); do grep '"op":"c"' /tmp/o.json \| grep -c "\"order_id\":$id,"; done \| sort \| uniq -c` | `B > A` (orders were inserted while Connect was down); `r` count equals `R0`; every id in `(A, B]` has exactly one `c` event (output: one line `<B-A> 1`), so none was lost or duplicated (ids purged in the meantime still have their `c`); same slot name in `pg_replication_slots` |
| AC14 | Broker and Schema Registry restart: capture continues | `docker compose restart kafka schema-registry`; wait until healthy + 60 s; AC3; `M=$(echo "SELECT max(order_id) FROM orders" \| PSQL)`; `sleep 15`; `AVRO shop.public.orders 30 \| grep '"op":"c"' \| grep -c "\"order_id\":$M,"` | connector and task `RUNNING` within 2 min, through the restart strategy of F14 (automatic retries, or `make cdc-restart` if the task stays `FAILED`, e.g. after a non-retriable converter error during the Schema Registry restart – no hand-typed REST call); count `1`; topics and subjects unchanged (AC4, AC5) |
| AC15 | Postgres restart: the connector recovers | `docker compose restart postgres`; wait 120 s; if the connector or task is not `RUNNING`, run `make cdc-restart` once; AC3; then the `M` check from AC14 | connector and task `RUNNING` with no hand-typed REST call; the newest order after the restart has its `c` event; `pg_replication_slots` still has exactly one slot; no new `r` events (no re-snapshot) |
| AC16 | **Capture continues after a simulator `RESET_DATA`, for all 3 tables, with no manual step (D5)** | `T=$(date -u +%s)000`; `RESET_DATA=true docker compose up -d --force-recreate simulator`; wait for `RESET_DATA=true: dropped 3 tables` and 3× `loaded`; `docker compose up -d --force-recreate simulator` (Task 1 runbook – the only commands allowed; **no** Connect / Postgres / REST command); wait 120 s; run the 6 AC9 statements again (they are the only source of `c`/`d` for master data); wait 10 s; for each table `AVRO shop.public.<t> 40 \| python3 -c 'import sys,json; [print(e["op"]) for e in map(json.loads, filter(lambda l: l.startswith("{"), sys.stdin)) if e["source"]["ts_ms"] > '"$T"']' \| sort \| uniq -c`; AC3 | for **each** of `customers`, `products`, `orders`: `c` > 0 (the seed reload is streamed as inserts + AC9 / new orders), `u` > 0 (simulation), `d` > 0 (AC9 test rows for customers/products; purge of the 8 reloaded seed cancellations for orders); connector and task `RUNNING`; `echo "SELECT puballtables FROM pg_publication WHERE pubname='shop_cdc_publication'" \| PSQL` → `t` and `echo "SELECT count(*) FROM pg_publication_tables WHERE pubname='shop_cdc_publication' AND tablename IN ('customers','products','orders')" \| PSQL` → `3` (ADR 0002: `all_tables` publication). Old events stay in the topics; downstream reset rules from Task 1 block 3 apply |
| AC17 | Clean start without manual steps | `docker compose down -v && docker compose up -d --build`; wait ≤ 3 min; AC1, AC3, AC4, AC5; then after 5 min AC7 | all pass; no `curl` or other command was run by hand; `docker compose logs connect-init` shows a successful registration (HTTP 200/201) |
| AC18 | Registration is idempotent | `docker compose up -d --force-recreate connect-init` (or `docker compose run --rm connect-init`) twice; AC3; `AVRO shop.public.customers 20 \| grep -c '"op":"r"'` | exit code 0 both times; still exactly one connector, `RUNNING`; `r` count for customers still 60 (no new snapshot) |
| AC19 | Host access through the EXTERNAL listener (dual listeners, CLAUDE.md pitfall) | `docker run --rm --network host $(docker compose config --images \| grep apache/kafka) /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` | the same topic list as AC4 (proves `localhost:9092` works from the host while containers use `kafka:29092`) |
| AC20 | Host ports bound to loopback only; no secrets in the repo | `docker compose ps --format '{{.Name}} {{.Ports}}'`; `git grep -nE 'password"? *[:=] *"?[A-Za-z0-9]' -- connect infra docker-compose.yml` | every published port starts with `127.0.0.1:`; no plaintext password in committed files (only `${…}` references / config-provider placeholders) |
| AC21 | Scripted smoke test (Task 1 release nit 7) | `make test` (or `infra/smoke_test.sh`) | first runs the AC9 statements as a self-cleaning fixture (insert, update, delete one test customer and one test product, so that `customers`/`products` have `c`/`d` events on a fresh stack and the row counts stay `60\|40`), then AC2–AC8, AC10–AC11 and AC22, non-interactively; prints `PASS`/`FAIL` per check, exit code 0 only when all pass |
| AC22 | **AVRO verification (Task 2 DoD, D1): `kafka-avro-console-consumer`, run from the Schema Registry container, shows decoded `c`, `u` and `d` events for all 3 tables** | after AC9 (manual master-data test) and ≥ 5 min of simulation, for each table, written out without helpers: `docker compose exec -T schema-registry timeout 40 kafka-avro-console-consumer --bootstrap-server kafka:29092 --property schema.registry.url=http://localhost:8081 --property print.key=true --topic shop.public.<t> --from-beginning 2>/dev/null \| grep -oE '"op":"[cud]"' \| sort \| uniq -c` (t = `customers`, `products`, `orders`); plus one sample line each: `… \| grep '"op":"u"' \| head -1` | for **each** table the three lines `"op":"c"`, `"op":"d"`, `"op":"u"` with counts > 0; the sample lines are readable JSON (decoded AVRO, not binary): key `{"order_id":…}` / `{"customer_id":…}` / `{"product_id":…}`, `before`/`after` with column names and values, decimals as strings like `"19.90"`. A decode failure (`Unknown magic byte`, schema id not found) fails the AC |
| AC23 | **Connector-restart strategy (D10, F14): a FAILED task is brought back** | force a failure: `docker compose stop postgres`; wait 90 s; `curl -s 'localhost:8083/connectors?expand=status' \| grep -o '"state":"[A-Z]*"'` (record the state); `docker compose start postgres`; wait for healthy; apply the F14 strategy (wait ≤ 2 min for the automatic retries; if the connector or task is still not `RUNNING`, run `make cdc-restart` once); AC3; the `M` check from AC14 | the recorded state is `RUNNING`, `UNASSIGNED` or `FAILED` (documented in the release handover); afterwards connector + task `RUNNING`; the newest order has its `c` event; no new `r` events; the strategy and its command are in the README runbook |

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
  connector status, the F14 restart strategy for a FAILED connector/task (`make cdc-restart`), list topics and subjects, read
  a topic with `kafka-avro-console-consumer`, re-register the connector, **full CDC reset** (`docker compose down -v`,
  or: delete the connector, drop the slot, delete the CDC topics + subjects + Connect offsets, re-register), recovery
  after slot invalidation (`max_slot_wal_keep_size` exceeded), effect of `RESET_DATA` on Kafka: old events stay in the
  topics, the drop emits **no** `d` events, and the reload re-issues the same keys (customers 1–60, products 1–40,
  orders 1001–1120 and again 1121+), so the topics then hold **two generations of keys** (R13). Any replay or
  reconciliation must start at the current generation (`GEN_START`, AC12) or follow a full reset (`down -v`).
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
| R13 | **Two generations of keys after `RESET_DATA`** (data-modeler I1): `DROP TABLE` emits no `d` events and the identity restarts at 1120, so the same keys (e.g. `order_id` 1121) mean different business rows before and after the reset | a full-topic replay mixes generations: wrong row counts (AC12 fails), and later silver/gold would resurrect or overwrite rows | AC12 replays from `GEN_START`; runbook item; the downstream reset rule of Task 1 block 3 stays mandatory for the lake (Tasks 4/5 must treat a reset as a new generation, see the Data model section) |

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
- [x] `## Data model` section filled by data-modeler (2026-11-25; E1–E10, 4 issues for the analyst, 10 decisions B1–B10 for the architect)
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
