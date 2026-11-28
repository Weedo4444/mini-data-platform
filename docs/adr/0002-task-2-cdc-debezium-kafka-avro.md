# ADR 0002: Task 2 – CDC with Debezium 2.7 → Kafka (KRaft) in AVRO with Confluent Schema Registry

- Status: accepted (pending Head of Data approval after Design)
- Date: 2026-11-25
- Task: 2
- Author: data-architect (agent), approved by: <human>

## Verdict

**APPROVED.** The spec (`docs/specs/task-2.md`, blocks 1–5, D1–D10, F1–F14, AC1–AC23) and the data model (E1–E10,
B1–B10) fit the platform. Build may start. The modeler's B1–B10 are all accepted (section 9). Section 11 has four
non-blocking remarks for the `analyst`. They do not stop the build: R1 and R2 only clarify how the builders implement
AC21/AC16, and R3/R4 are wording. The `data-modeler` does not need to change anything. The *(verify)* items in E4/E5
are still checked during build (AC5/AC6), as the modeler planned.

Decisions in this ADR:

| # | Topic | Section |
|---|---|---|
| 1 | Images, pinned tags, one Kafka version line (3.7) across the stack | 1 |
| 2 | Custom Connect image: Confluent AVRO converter 7.7.13 + 31 pinned jars, checksums, class check | 2 |
| 3 | Kafka: KRaft single node, listeners, RF 1, topic creation (B9) | 3 |
| 4 | Schema Registry | 4 |
| 5 | Kafka Connect worker + connector config (every property), secrets via `EnvVarConfigProvider` | 5 |
| 6 | F13 `RESET_DATA`: `publication.autocreate.mode=all_tables` (`FOR ALL TABLES`) | 6 |
| 7 | F14 restart strategy: Debezium + Connect retries (automatic), `make cdc-restart` (one command) | 7 |
| 8 | Registration (`connect-init`), ports, healthchecks, volumes, RAM, file layout, `make test` | 8 |
| 9 | Rulings on B1–B10, D4 accepted risk | 9, 10 |

## Context

Task 2 (`docs/TASKS.md`): Debezium service in compose, Postgres with logical replication, AVRO or JSON messages,
changes captured end to end. D1 puts a minimal single-node KRaft broker and Schema Registry into Task 2 (Task 3
hardens them). D2 fixes AVRO + Confluent SR. D5 requires that capture survives the simulator's `RESET_DATA` with no
manual step. D10 asks for a simple restart strategy for failed tasks.

Constraints:
- `CLAUDE.md` baseline: `apache/kafka` (KRaft), `confluentinc/cp-schema-registry`, `quay.io/debezium/connect:2.7`,
  pinned tags, never `:latest`, never bitnami. Dual listeners (`INTERNAL://kafka:29092`, `EXTERNAL://localhost:9092`).
  The Debezium image has no Confluent converter. Every service gets a healthcheck, `restart: unless-stopped`, a named
  volume for state, one network, and `:z`/`:Z` on bind mounts.
- Existing stack (ADR 0001): `postgres:16.16-trixie` with `wal_level=logical`, 10 slots/senders,
  `max_slot_wal_keep_size=1024MB`. The simulator creates the 3 tables, sets `REPLICA IDENTITY FULL` and seeds them.
  For each table, CREATE + INSERT + `ALTER … REPLICA IDENTITY FULL` run in **one** transaction (`simulator/db.py`
  `ensure_table`). `RESET_DATA=true` drops the 3 tables in one transaction first.
- Lecturer's lab (`reference/debezium-tutorial.md`): `quay.io/debezium/connect:2.7`, REST registration,
  `decimal.handling.mode=string`, `tombstones.on.delete=false`, heartbeat, `publication.autocreate.mode=filtered`
  (the lab's setting only; our connector uses `all_tables` instead, see section 6 and `connect/shop-postgres-cdc.json`),
  schemaless JSON, one `localhost` listener. We keep its shape and fix the known problems (listeners, AVRO, pinning,
  automatic registration). We also **deviate on the publication mode** (section 6).
- Laptop: the 3 new JVMs must stay at about 2.5 GB (N4). Spark comes later.

## Options

### O1. Kafka version line across broker / Connect / Schema Registry / converter
1. **One line, Apache Kafka 3.7:** broker `apache/kafka:3.7.2`, Connect = Debezium 2.7.4.Final (ships Kafka 3.7.0),
   Confluent Platform 7.7.13 (SR server + converter jars; CP 7.7.x = AK 3.7.x). Pros: the converter is compiled
   against the same `connect-api`/`kafka-clients` (scope `provided`) that Connect loads, so there is no
   `NoSuchMethodError` risk (spec R11). The broker CLI tools match the Connect worker's. It is the line Debezium 2.7
   is tested with. Cons: Apache 3.7 gets no more community patches, and CP 7.7 Standard support ended 2026-07-26
   (Platinum to 2027-07-26; 7.7.13 was still published 2026-11-19).
2. Newer broker `apache/kafka:3.9.2` with the same Connect/CP 7.7. Pros: one more year of broker fixes, and the wire
   protocol stays compatible. Cons: two Kafka versions in the stack for no functional gain in a single-host lab.
   **This is the first upgrade step if a broker CVE matters.**
3. Converter CP 7.9.x / 8.x inside Debezium 2.7. Rejected: compiled against Kafka 3.9 / 4.x APIs, which do not match
   Connect's 3.7 runtime. 8.x needs Kafka 4 / Java 17 clients.

### O2. How the converter jars get into the image
1. **Per-jar download from the Maven repositories with a pinned SHA-256 lock file.** Confluent artefacts come from
   `packages.confluent.io/maven` (they are **not** on Maven Central; checked: 404). Third-party jars come from Maven
   Central. Pros: every jar has an independently published `.sha1` that we checked, and the build checks SHA-256.
   This is the route the Debezium 2.7 docs describe. Cons: 31 lines to maintain.
2. Confluent Hub zip (`confluentinc-kafka-connect-avro-converter-7.7.13.zip`, one file). Pros: one download.
   Cons: Confluent publishes **no** checksum for it. Its Confluent jars are a **different build** from the
   Maven-published ones (same entries, different class CRCs; checked), so their integrity cannot be checked against
   a second source. **Used only as the authoritative list of the runtime closure:** its `lib/` = exactly the 31 jars
   of option 1 (checked with `diff`).
3. Maven `dependency:copy-dependencies` in a builder stage. Cons: a Maven image, network access to two repos at
   build time, and transitive resolution that we do not control. Rejected.
4. Apicurio converters bundled in the Debezium image (`ENABLE_APICURIO_CONVERTERS`). Rejected by D2: their wire
   format/ids differ from the Confluent format that Spark (CLAUDE.md pitfall) and the Task 3 consumer expect.

### O3. Publication mode for `RESET_DATA` (F13, B4)
1. **`all_tables`** → `CREATE PUBLICATION shop_cdc_publication FOR ALL TABLES` (Debezium default). Pros: a table that
   is dropped and re-created is in the publication automatically, so nothing is lost while the connector runs.
   Cons: needs a superuser (D4 provides one). Every table in database `shop` is decoded by the walsender and then
   filtered by `table.include.list` (only the 3 tables exist).
2. `filtered` (lecturer) + automatic re-registration/restart after a reset. Rejected; analysis in section 6. It
   loses the events committed between the reset and the restart, and that is exactly the seed reload.
3. `disabled` + an init SQL step that creates the publication. Pros: works for a future non-superuser role. Cons:
   `FOR TABLE` has the same drop problem, and `FOR ALL TABLES` still needs a superuser to create it. This is the
   Task 6 path (section 10).

### O4. Password to the connector (F10)
1. **Kafka Connect `EnvVarConfigProvider`** (KIP-887, in Kafka ≥ 3.5, so in Connect 3.7.0; checked in the 3.7.0
   source): connector JSON has `${env:POSTGRES_PASSWORD}`, and the worker resolves it from its own environment
   (`.env` → compose). Pros: no secret in git, in the REST config (GET shows the placeholder) or in the config topic.
   No extra file. Cons: any connector on the worker can read the worker's env. We limit that with
   `allowlist.pattern`.
2. `FileConfigProvider` with a properties file. Cons: an extra secrets file to generate and mount. No benefit here.
3. Template the password in at registration time (`envsubst`). Rejected: the plaintext password then sits in the
   `_connect-configs` topic and is returned by `GET /connectors/<n>/config`.

### O5. Restart strategy (F14)
1. **Retries inside Debezium + Connect framework (automatic), plus one documented command `make cdc-restart` that
   calls `POST /connectors/<n>/restart?includeTasks=true&onlyFailed=true` from the init image.** Simple and
   deterministic. A watchdog is left to Task 6.
2. A long-running watchdog container that polls the status and restarts FAILED tasks. Pros: fully automatic. Cons: a
   new service and a new failure mode (restart loops on a non-retriable error hide the root cause). D10 says the full
   watchdog belongs to Task 6.

### O6. Registration image
1. **`curlimages/curl:8.23.0`** (official curl project image, Alpine/busybox: `sh`, `sha256sum`, `unzip`; checked in
   the layers). Small. The same image is also the fetch stage of the Connect build (section 2).
2. Reuse the custom Connect image (has bash + curl). Cons: about 700 MB to start a 5-second script, and it mixes
   roles.

## Decision

### 1. Images and pinned tags

| Service | Image (pinned) | Why |
|---|---|---|
| `kafka` | `apache/kafka:3.7.2` | official image, KRaft, same AK line as Connect (O1) |
| `schema-registry` | `confluentinc/cp-schema-registry:7.7.13` | CP 7.7 = AK 3.7. Also ships `kafka-avro-console-consumer` for AC22 |
| `connect` | built from `connect/Dockerfile`: `FROM quay.io/debezium/connect:2.7.4.Final` | latest 2.7 (2024-12-11). Image env `KAFKA_VERSION=3.7.0`, `DEBEZIUM_VERSION=2.7.4.Final` (checked). The floating `:2.7` tag is **not** used |
| `connect` build stage `fetch` | `curlimages/curl:8.23.0` | download + checksum + class check (section 2) |
| `connect-init` | `curlimages/curl:8.23.0` | registration / restart script (section 8) |

Builders must not use `:2.7`, `:latest`, or `-ubi8`/`-rc` variants. For a byte-exact rebuild, devops may add
`@sha256:` digests (listed under Verified versions). They are optional, because tags of these official images do not
move for patch releases.

### 2. Custom Connect image (`connect/Dockerfile`)

Two stages:

1. `FROM curlimages/curl:8.23.0 AS fetch`. It reads `connect/jars.lock` (format: `<sha256>  <url>`, one line per jar,
   the 31 lines in the "Verified versions" table). For each line: `curl -fsSL --retry 3 -o <basename> <url>`, then
   `sha256sum -c` over the whole lock (the build fails on any mismatch). Then it checks the jar count:
   `[ "$(ls *.jar | wc -l)" -eq 31 ]`. **Class check:**
   `unzip -l kafka-connect-avro-converter-7.7.13.jar | grep -q 'io/confluent/connect/avro/AvroConverter.class'`.
   If the class is missing, the build fails.
2. `FROM quay.io/debezium/connect:2.7.4.Final` and
   `COPY --from=fetch /home/curl_user/jars/ /kafka/connect/confluent-avro-converter/`.
   This is its **own plugin directory** under `plugin.path` (`/kafka/connect`). Do **not** put it in `/kafka/libs` and
   do **not** put it in `debezium-connector-postgres/`. Why: the converter needs Jackson 2.18 / Guava 32 / Avro 1.11.5.
   Connect's plugin class-loader isolation keeps them away from Kafka 3.7's own Jackson in `/kafka/libs` and from
   Debezium's jars.
3. **Runtime check** (proves that Connect really loaded the class, not only that the jar exists): the `connect`
   healthcheck is
   `curl -fsS 'http://localhost:8083/connector-plugins?connectorsOnly=false' | grep -q io.confluent.connect.avro.AvroConverter`
   (KIP-769, Kafka ≥ 3.2). If the converter is not loadable, `connect` is never healthy, so `connect-init` never runs
   and AC1 fails loudly.

The runtime closure is exactly the 31 jars that Confluent itself ships in the Hub package for 7.7.13. The Debezium
2.7 Avro page lists the same family but is out of date: **`common-config` does not exist in the 7.7 closure**. Do not
add it.

### 3. Kafka (KRaft, single node)

Environment (`apache/kafka:3.7.2`; once any `KAFKA_*` variable is set the image's default `server.properties` is not
used, so the list must be complete):

| Variable | Value | Why |
|---|---|---|
| `KAFKA_NODE_ID` | `1` | |
| `KAFKA_PROCESS_ROLES` | `broker,controller` | combined mode, single node (course diagram) |
| `CLUSTER_ID` | `0K-Vf01zRya1xRcyDCK4cA` (fixed literal in compose, not a secret) | the image formats storage on first start. A fixed id makes restarts on the existing volume deterministic |
| `KAFKA_LISTENERS` | `INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093` | |
| `KAFKA_ADVERTISED_LISTENERS` | `INTERNAL://kafka:29092,EXTERNAL://localhost:${KAFKA_HOST_PORT:-9092}` | containers use `kafka:29092`, the host uses `localhost:<host port>`. The advertised EXTERNAL port **must equal the published host port**, so both come from the same variable |
| `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` | `INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT` | no TLS/SASL (accepted risk, section 10) |
| `KAFKA_INTER_BROKER_LISTENER_NAME` | `INTERNAL` | |
| `KAFKA_CONTROLLER_LISTENER_NAMES` | `CONTROLLER` | |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `1@kafka:9093` | |
| `KAFKA_LOG_DIRS` | `/var/lib/kafka/data` | the image pre-creates it owned by `appuser`, so the named volume `kafka_data` inherits correct ownership |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR`, `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR`, `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR`, `KAFKA_DEFAULT_REPLICATION_FACTOR`, `KAFKA_MIN_INSYNC_REPLICAS` | `1` | R3: no RF-3 default on one broker |
| `KAFKA_NUM_PARTITIONS` | `1` | |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `0` | faster consumer start in tests |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | B9: topics get their settings from whoever creates them on purpose (Connect, SR), never from a typo or a consumer |
| `KAFKA_HEAP_OPTS` | `-Xms512m -Xmx512m` | RAM budget |

- Port `127.0.0.1:${KAFKA_HOST_PORT:-9092}:9092`. 29092 and 9093 are not published.
- Volume `kafka_data:/var/lib/kafka/data`. `stop_grace_period: 30s` (controlled shutdown).
- Healthcheck:
  `KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:29092 >/dev/null`
  (`CMD-SHELL`). The heap override stops the probe JVM from taking the broker's 512 MB setting.
  interval 10s, timeout 10s, retries 12, start_period 30s.

**Topic creation (B9) – who and when:**

| Topic | Created by | When | Settings |
|---|---|---|---|
| `shop.public.{customers,products,orders}` | Kafka Connect topic creation (KIP-158, `topic.creation.enable=true` is the worker default) driven by the connector's `topic.creation.default.*` | when the connector produces the first record to the topic, i.e. during the initial snapshot (all 3 tables are non-empty, since `connect-init` waits for a healthy simulator) | RF 1, 1 partition, `cleanup.policy=delete`, `retention.ms=604800000` |
| `__debezium-heartbeat.shop` | same mechanism | first heartbeat (≤ 10 s after streaming starts) | same `default` group (tiny, 7 d) |
| `_connect-configs`, `_connect-offsets`, `_connect-status` | Connect worker at start | before the REST API comes up | compacted (by Connect), RF 1 (`CONNECT_*_STORAGE_REPLICATION_FACTOR=1`) |
| `_schemas` | Schema Registry at start | before SR is healthy | compacted, RF 1 |
| `__consumer_offsets` | broker | first consumer group | RF 1 |

There is no init container for topics. A separate creator would have to know the topic names before Debezium does and
would duplicate the contract. Connect topic creation applies the contract settings exactly once, at the right moment.

### 4. Schema Registry

`confluentinc/cp-schema-registry:7.7.13`, env: `SCHEMA_REGISTRY_HOST_NAME=schema-registry`,
`SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081`,
`SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=PLAINTEXT://kafka:29092`, `SCHEMA_REGISTRY_KAFKASTORE_TOPIC=_schemas`,
`SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR=1`, `SCHEMA_REGISTRY_SCHEMA_COMPATIBILITY_LEVEL=backward` (F12,
B8; explicit although it is the default), `SCHEMA_REGISTRY_HEAP_OPTS=-Xms256m -Xmx256m`. This also applies to the
`kafka-avro-console-consumer` JVMs started with `exec` in this container (AC22), so the RAM limit below covers SR plus
one console consumer. Port `127.0.0.1:${SCHEMA_REGISTRY_HOST_PORT:-8081}:8081` (D9; Task 4 moves the Spark UI). No
volume (state lives in `_schemas`). `depends_on: kafka: service_healthy`. Healthcheck
`curl -fsS http://localhost:8081/subjects` (curl is in the image), interval 10s, retries 12, start_period 30s.

### 5. Kafka Connect worker and connector

**Worker (`connect` service env; the Debezium entrypoint maps `CONNECT_A_B=v` → `a.b=v`):**

| Variable | Value |
|---|---|
| `BOOTSTRAP_SERVERS` | `kafka:29092` |
| `GROUP_ID` | `shop-connect` |
| `CONFIG_STORAGE_TOPIC` / `OFFSET_STORAGE_TOPIC` / `STATUS_STORAGE_TOPIC` | `_connect-configs` / `_connect-offsets` / `_connect-status` |
| `CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR`, `CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR`, `CONNECT_STATUS_STORAGE_REPLICATION_FACTOR` | `1` |
| `OFFSET_FLUSH_INTERVAL_MS` | `10000` (image default 60000). Shrinks the re-send window after a crash (at-least-once) |
| `ADVERTISED_HOST_NAME` | `connect` |
| `CONNECT_CONFIG_PROVIDERS` | `env` |
| `CONNECT_CONFIG_PROVIDERS_ENV_CLASS` | `org.apache.kafka.common.config.provider.EnvVarConfigProvider` |
| `CONNECT_CONFIG_PROVIDERS_ENV_PARAM_ALLOWLIST_PATTERN` | `POSTGRES_USER|POSTGRES_PASSWORD|POSTGRES_DB` (whole-name match, `Matcher.matches()`) |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | from `.env` with `:?` like the existing services |
| `HEAP_OPTS` | `-Xms256m -Xmx640m` |

The worker's default `KEY_CONVERTER`/`VALUE_CONVERTER` are not changed. The AVRO converters are set **in the
connector config** (below), so the contract is visible through REST (AC3, first command) and lives in one file. Port
`127.0.0.1:${CONNECT_HOST_PORT:-8083}:8083`. No volume (state lives in the 3 internal topics). `depends_on`: kafka and
schema-registry `service_healthy`. Healthcheck = the AvroConverter plugin check (section 2), interval 15s, timeout 10s,
retries 10, start_period 60s. `stop_grace_period: 30s`.

**Connector `connect/shop-postgres-cdc.json`.** This is a **flat config map** (the body of
`PUT /connectors/shop-postgres-cdc/config`, without the `{"name","config"}` wrapper). All values are JSON strings:

| Property | Value | Reason |
|---|---|---|
| `connector.class` | `io.debezium.connector.postgresql.PostgresConnector` | |
| `tasks.max` | `1` | Postgres connector is single-task. Ordering (B5) |
| `database.hostname` / `database.port` | `postgres` / `5432` | in-network |
| `database.user` | `${env:POSTGRES_USER}` | D4 (superuser reuse) |
| `database.password` | `${env:POSTGRES_PASSWORD}` | F10, O4. The placeholder is all that git, REST and the config topic ever see |
| `database.dbname` | `${env:POSTGRES_DB}` | same source as the postgres service |
| `topic.prefix` | `shop` | **literal** (E2): changing it renames every topic/subject/namespace |
| `plugin.name` | `pgoutput` | built in, F1 |
| `slot.name` | `shop_cdc_slot` | E2 |
| `slot.drop.on.stop` | `false` | keep the slot (and so the offsets) across restarts (AC13) |
| `publication.name` | `shop_cdc_publication` | E2 |
| `publication.autocreate.mode` | `all_tables` | F13, section 6 |
| `table.include.list` | `public.customers,public.products,public.orders` | F2. This is the filter for what reaches Kafka (B4) |
| `snapshot.mode` | `initial` | F3, B10 |
| `decimal.handling.mode` | `string` | D3/F6. Part of the contract (E8: changing it needs a full reset) |
| `time.precision.mode` | `adaptive` | B2, explicit (MR2) |
| `binary.handling.mode` | `bytes` | E5.1 assumption, explicit |
| `tombstones.on.delete` | `false` | B1 |
| `provide.transaction.metadata` | `false` | B6 |
| `skipped.operations` | `t` | B7, explicit |
| `heartbeat.interval.ms` | `10000` | N7: moves the slot's confirmed LSN when no captured table changes. Topic `__debezium-heartbeat.shop` (default `topic.heartbeat.prefix`) |
| `key.converter` / `value.converter` | `io.confluent.connect.avro.AvroConverter` | B8, AC3 |
| `key.converter.schema.registry.url` / `value.converter.schema.registry.url` | `http://schema-registry:8081` | in-network. `auto.register.schemas` stays at its default `true`, `TopicNameStrategy` at its default |
| `topic.creation.default.replication.factor` | `1` | B9 |
| `topic.creation.default.partitions` | `1` | B5/E7 |
| `topic.creation.default.cleanup.policy` | `delete` | D8 |
| `topic.creation.default.retention.ms` | `604800000` | D8 |
| `errors.max.retries` | `-1` | Debezium: retriable errors (connection lost to Postgres) restart the Debezium coordinator inside the task without limit. Explicit, although it is the 2.7 default |
| `retriable.restart.connector.wait.ms` | `10000` | Debezium: wait between those restarts |
| `errors.tolerance` | `none` | Connect framework: never skip a record (no loss, N6) |
| `errors.retry.timeout` | `300000` | Connect framework: retry converter/SMT failures that are retriable (e.g. Schema Registry not reachable while registering a schema) for up to 5 min before failing the task |
| `errors.retry.delay.max.ms` | `30000` | backoff cap for the above |
| `errors.log.enable` / `errors.log.include.messages` | `true` / `false` | log failures, but never the row contents (PII, D7) |

Do not set: any unwrap SMT (F4), topic routing, `schema.name.adjustment.mode` (default is fine: no invalid AVRO
characters in our names), producer overrides (B5: Connect source producers already use `acks=all`, max in-flight 1
and practically unlimited retries/delivery timeout), `column.mask.*` (D7).

Builders: the `${env:…}` placeholders must reach Connect **literally**. The registration script must send the file
as it is (`curl --data-binary @file`), with no `envsubst` or shell expansion of the file. This is why the JSON lives
in a file and not inline in compose (in compose `$` would also need `$$`).

### 6. F13 – capture across `RESET_DATA` (decision: `publication.autocreate.mode=all_tables`)

**What Postgres 16 does.** `pg_publication_rel` (the member list of a `FOR TABLE` publication) depends on the table.
`DROP TABLE` deletes the membership row together with the table. A re-created table with the same name is a new
relation (new OID) and is **not** a member. `pgoutput` decodes each WAL record with the catalog as it was at that LSN
(historic snapshot). So DML on the new table is filtered out for good, and the WAL position is still confirmed by
later heartbeats/changes. A `FOR ALL TABLES` publication (`pg_publication.puballtables = t`) has no member list. Every
ordinary table in the database is published, including tables created later, so the re-created tables are published
from the moment they exist. In both modes `DROP TABLE` itself produces no event (MR1/I1, already in the model).

**What Debezium 2.7 does** (docs, `publication.autocreate.mode`):
- `filtered`: creates `FOR TABLE <include list>`. If the publication exists, it runs `ALTER PUBLICATION … SET TABLE …`
  **only when the connector (task) starts**. With the connector running during a reset: (a) the reset's
  `DROP TABLE` removes the 3 tables from the publication; (b) the seed reload (`CREATE` + 60/40/120 `INSERT`s in
  one transaction per table) and every later change are decoded against a publication without those tables, so they
  are **silently dropped** and the task stays `RUNNING`. A later connector restart re-adds the tables, but decoding
  restarts from the slot's confirmed LSN, which is already past the reload, and those records were filtered under
  the historic catalog. **The reload is lost.** Re-registering would not help either: the same slot/offsets mean no
  re-snapshot. That is a silent data gap, the worst CDC failure mode (D5). Rejected.
- `all_tables`: creates `FOR ALL TABLES` if the publication does not exist, and otherwise uses it unchanged. After
  a reset, `pgoutput` sends a new `RELATION` message for each re-created table before its first change. Debezium
  matches tables by name (`public.<table>`) against `table.include.list`, refreshes its in-memory schema
  (`schema.refresh.mode=columns_diff`, default), and streams the reload as `c` events. The schema is identical, so
  the AVRO schema is identical, so the subject version and schema id stay the same (E8 row 1).

**Why AC16 passes:** the reload arrives as `c` for all 3 tables (the INSERTs run in the same transaction as the
CREATE and are decoded with the new table already published). The simulator then produces `u` (all 3 tables) and the
purge `d` (orders). The re-run AC9 statements give `c`/`u`/`d` for customers/products. The connector never stops
(no error), so it stays `RUNNING`. `pg_publication_tables` expands `FOR ALL TABLES` to every published table, so the
AC16 query returns `3` (and `puballtables = t`). There is no manual step, and `connect-init` is not involved.

**Consequences / rules for builders:**
- On a fresh volume the publication is created by Debezium as `FOR ALL TABLES`. If an older `shop_cdc_publication`
  exists as `FOR TABLE` (e.g. from a manual experiment), `all_tables` **reuses it unchanged**. The runbook's
  "full CDC reset" must include `DROP PUBLICATION IF EXISTS shop_cdc_publication;`.
- Overhead: the walsender decodes every table in `shop`, and Debezium drops what is not in the include list. With
  only the 3 shop tables this costs nothing. If future tasks add tables to `shop` (e.g. a heartbeat table), they are
  decoded and ignored.
- `REPLICA IDENTITY FULL` is set inside the same per-table transaction by the simulator, before any UPDATE can
  happen, so the `before` images (AC10) are full after a reset too.

### 7. F14 – connector restart strategy (simple)

| Failure | What happens automatically | Expected state | Fallback |
|---|---|---|---|
| Kafka broker restart (AC14) | Connect source producer retries without limit (`acks=all`, delivery timeout effectively infinite), and the worker re-joins its group | task stays `RUNNING` | `make cdc-restart` |
| Schema Registry restart (AC14) | schemas already registered are cached in the converter (no SR call). A new schema during the outage → Connect retries up to `errors.retry.timeout`=5 min if the error is classified retriable | `RUNNING`, or `FAILED` if the client error is not retriable | `make cdc-restart` |
| Postgres restart / stop (AC15, AC23) | Debezium classifies lost-connection errors as retriable → coordinator restart every `retriable.restart.connector.wait.ms`=10 s, unlimited (`errors.max.retries=-1`). The slot is persistent, so it resumes from the confirmed LSN (no re-snapshot) | usually `RUNNING`. If the failure happens while the task (re)starts, Connect marks it `FAILED` (Connect does not retry `start()`) | `make cdc-restart` |
| Non-retriable error (bad config, incompatible schema R9, invalidated slot R8) | none, on purpose (a loop would hide the cause) | `FAILED` | fix the cause (runbook), then `make cdc-restart` |

**The one documented command:** `make cdc-restart` =
`$(COMPOSE) run --rm --no-deps connect-init restart`. It runs the same script as registration (section 8) inside the
compose network (`http://connect:8083`). It issues
`POST /connectors/shop-postgres-cdc/restart?includeTasks=true&onlyFailed=true` (KIP-745, Kafka ≥ 3.0; present in
3.7.0), accepts any 2xx, then polls the status for up to 120 s and exits 0 only when connector + task are `RUNNING`.
It runs in-network rather than with curl on the host so that it also works for a second stack (`COMPOSE="… -p test"`)
whose host port differs. The `register` mode also ends with this restart call, so re-running `connect-init` heals a
FAILED task as well. The release handover records the actual state seen in AC23 (`RUNNING`/`UNASSIGNED`/`FAILED`).
Task 6 adds the automatic watchdog and alerting.

### 8. Registration, ports, healthchecks, volumes, RAM, layout, `make test`

**`connect-init`** (one-shot): image `curlimages/curl:8.23.0`. `entrypoint: ["sh", "/connect/cdc-ctl.sh"]`,
`command: ["register"]`. Mount `./connect:/connect:ro,z`. Env `CONNECT_URL=http://connect:8083`,
`CONNECTOR_NAME=shop-postgres-cdc`, `CDC_WAIT_SEC=300`. **No secrets** in its env. `depends_on`: `connect:
service_healthy` **and** `simulator: service_healthy` (R4/N3). `restart: "on-failure:3"` (overrides the anchor's
`unless-stopped`; exit 0 must stay exited for AC1; a transient failure is retried by Docker 3 times on top of the
script's own retry loop). No healthcheck (one-shot), no ports, no volume.

`connect/cdc-ctl.sh` (POSIX `sh`, busybox-compatible, `set -eu`). Modes:
- `register`: retry `curl -fsS -X PUT -H 'Content-Type: application/json' --data-binary @/connect/shop-postgres-cdc.json
  $CONNECT_URL/connectors/$CONNECTOR_NAME/config` with backoff (2, 4, 8 … capped at 15 s) until 2xx or
  `CDC_WAIT_SEC`. Connect can be healthy while the herder is still rebalancing (409/500). Log the HTTP code
  (201 created / 200 updated: AC17). Then run the `restart` steps.
- `restart`: the F14 call, then wait for `RUNNING`.
- `status`: print `GET /connectors/$CONNECTOR_NAME/status`.

Idempotency (F9, AC18): `PUT …/config` creates or replaces, so there is never a second connector. A re-PUT may
restart the tasks, which resume from the stored offsets and slot, so there is no re-snapshot. That is accepted
(at-least-once).

**Ports (all `127.0.0.1`, overridable in `.env`):** Kafka `KAFKA_HOST_PORT=9092`, Schema Registry
`SCHEMA_REGISTRY_HOST_PORT=8081` (D9), Connect `CONNECT_HOST_PORT=8083`, plus Postgres 5432 (existing). Add the three
variables to `.env.example`. There are no new secrets.

**Volumes:** `kafka_data` (new). Connect and SR keep their state in Kafka topics, so `docker compose down` keeps
offsets/schemas and `down -v` wipes everything (consistent with the Task 1 reset rule).

**RAM (N4):**

| Service | Heap | `mem_limit` | Expected RSS |
|---|---|---|---|
| kafka | 512 MB | `1g` | ~700 MB |
| connect | 256–640 MB | `1g` | ~700–850 MB |
| schema-registry | 256 MB (+256 MB per `exec` console consumer) | `768m` | ~350 MB idle |
| connect-init | – | – | exits |

Steady state is about 1.9 GB, and the ceilings add up to 2.75 GB. With Postgres + simulator (< 300 MB, ADR 0001) the
stack stays under 2.5 GB before Spark. devops records `docker stats --no-stream` in the release handover. If an
OOM kill is seen (`docker inspect … .State.OOMKilled`), raise the limit, not the heap.

**Startup order:** postgres → simulator (healthy) ; kafka → schema-registry → connect (healthy = converter loaded) →
connect-init (also waits for the simulator). The connector should be `RUNNING` within about 2 min of `up -d` on a
warm image cache (N5 ≤ 3 min).

**File layout:**

```
connect/
  Dockerfile                 # 2 stages: fetch (curl image: download, sha256, class check) → debezium/connect
  jars.lock                  # 31 lines "<sha256>  <url>" (table below), the single source of the jar pins
  shop-postgres-cdc.json     # flat connector config map, no secrets (${env:...} placeholders)
  cdc-ctl.sh                 # register | restart | status (used by connect-init and the Makefile)
infra/
  smoke_test.sh              # `make test`
```

`CLAUDE.md` also mentions `infra/` for "connector registration". We put everything Connect-specific in `connect/` (one
place for image + config + script), and `infra/` holds cross-service scripts. This is an intentional and consistent
reading of the layout.

**Makefile targets:** `cdc-register` (`$(COMPOSE) run --rm --no-deps connect-init register`), `cdc-restart`,
`cdc-status`, `topics` (kafka-topics `--list` via `exec kafka`), `subjects` (`curl` via `exec schema-registry`), and
`test`.

**`make test`** = `bash infra/smoke_test.sh` on the host. It uses only `docker compose exec`, `curl`, `python3`
(spec assumptions; no `jq`), the spec's `PSQL`/`AVRO`/`CDCSTAT` helpers verbatim, and honours `COMPOSE` like the
Makefile. It runs AC2–AC8, AC10, AC11 and AC22 non-interactively and prints `PASS`/`FAIL <ACn> <detail>` per check.
The exit code is 0 only if all pass. **It executes the six AC9 statements first as a fixture** (they self-clean: insert
→ update → delete). Without them, AC22's `c`/`d` for customers/products cannot pass on a fresh stack (remark R1).
Before checking AC7/AC22 it waits for a minimum streaming time (`SMOKE_MIN_STREAM_SEC`, default 300, demo mode
allowed to shorten it). It must not run AC12–AC18/AC23 (they stop services or reset data).

## 9. Rulings on the modeler's decisions B1–B10

| # | Ruling |
|---|---|
| B1 | **Accepted.** `tombstones.on.delete=false` (CDC topics are `delete`-policy, so tombstones carry no information). Same as the lab |
| B2 | **Accepted.** `time.precision.mode=adaptive`, explicit |
| B3 | **Accepted** as in E2. Connector `shop-postgres-cdc`, prefix `shop`, slot `shop_cdc_slot`, publication `shop_cdc_publication`, group `shop-connect`, `_connect-{configs,offsets,status}`, heartbeat `__debezium-heartbeat.shop` |
| B4 | **Accepted, decided:** `all_tables` (section 6). `table.include.list` stays the Kafka filter |
| B5 | **Accepted.** No producer overrides, `tasks.max=1`, 1 partition |
| B6 | **Accepted.** `provide.transaction.metadata=false` |
| B7 | **Accepted.** `skipped.operations=t`, explicit |
| B8 | **Accepted.** AvroConverter for key and value **in the connector config**, `TopicNameStrategy`, auto-register, global `BACKWARD` |
| B9 | **Accepted, decided:** Connect `topic.creation.default.*` + broker `auto.create.topics.enable=false` (section 3) |
| B10 | **Accepted.** `snapshot.mode=initial` |

## 10. Accepted risks

- **D4 – superuser reuse.** The connector logs in as `POSTGRES_USER`, which is a superuser. Least privilege is not
  met: a leaked Connect config provider or a malicious connector could read or modify any data. Why we accept it:
  single-host lab, loopback-only ports, synthetic data, and `FOR ALL TABLES` needs a superuser anyway. **Task 6:** a
  dedicated role with `LOGIN REPLICATION`, `SELECT` on the 3 tables, a publication created once by the superuser in
  an init SQL step, `publication.autocreate.mode=disabled`, and a separate `DEBEZIUM_DB_PASSWORD` in `.env`.
- **No TLS/SASL/ACLs** on Kafka, Schema Registry and the Connect REST API. Ports are loopback-only, so anything on the
  host can read the topics (PII in `customers`, D7). The Connect REST API is unauthenticated, so anyone on the host
  can change the connector.
- **`EnvVarConfigProvider` scope.** Any connector on this worker can resolve the allow-listed variables. There is
  only one connector, and the allow-list is limited to the 3 PG variables.
- **Version support.** AK 3.7 and CP 7.7 (Standard) are past community/standard support. Accepted, because Debezium
  2.7 is mandated by CLAUDE.md and pins the Kafka line. The broker can move to `apache/kafka:3.9.2` on its own
  (O1.2). Moving to Debezium 3.x / Kafka 4 is a new ADR.
- **At-least-once.** Duplicates after a crash (≤ 10 s offset flush window, plus the in-flight batch), handled
  downstream (E7).

## Verified versions

All checked on 2026-11-25. Image tags: `skopeo inspect` / `skopeo list-tags` against the registry. Jars: downloaded,
SHA-1 compared with the repository's published `.sha1`, then SHA-256 computed (all 31 OK). The set was compared with
the `lib/` of Confluent's Hub package for 7.7.13 (identical).

| Component | Version / tag | Source (link) |
|---|---|---|
| Debezium Connect image | `quay.io/debezium/connect:2.7.4.Final` (amd64 digest `sha256:5a62d0fb204c3ff3ba66f9e402ec8d628e8b05d527b06185764c72e28dfb1d04`). Env: `KAFKA_VERSION=3.7.0`, `SCALA_VERSION=2.13`, `DEBEZIUM_VERSION=2.7.4.Final`, plugin dir `/kafka/connect` | https://quay.io/repository/debezium/connect?tab=tags ; https://debezium.io/releases/2.7/ (2.7.4.Final, 2024-12-11; Java 11+, Kafka Connect 2.x/3.x, PostgreSQL 12–16, pgoutput) |
| Debezium 2.7 PG connector properties | `publication.autocreate.mode` (`all_tables` default; `filtered` = `ALTER PUBLICATION … SET TABLE` on start), `errors.max.retries` (-1), `retriable.restart.connector.wait.ms` (10000), `heartbeat.interval.ms`, `topic.heartbeat.prefix`, `skipped.operations` (t), `schema.refresh.mode` (columns_diff) | https://debezium.io/documentation/reference/2.7/connectors/postgresql.html |
| Debezium + Confluent Avro | Confluent converter not in the images since 2.0; jars go into the plugin dir; converter properties | https://debezium.io/documentation/reference/2.7/configuration/avro.html |
| Debezium image entrypoint | `CONNECT_*` → worker properties; `BOOTSTRAP_SERVERS`, `GROUP_ID`, `*_STORAGE_TOPIC`, `HEAP_OPTS`, `OFFSET_FLUSH_INTERVAL_MS` | https://github.com/debezium/container-images/blob/main/connect-base/2.7/docker-entrypoint.sh |
| Kafka broker image | `apache/kafka:3.7.2` (amd64 digest `sha256:8bd63e1bd445e5e19427a4bdbcc3d23bf6efd774b058a41b36ba87fda7623e34`). `/var/lib/kafka/data` pre-created, owned by `appuser`. `CLUSTER_ID` required with `KAFKA_PROCESS_ROLES` | https://hub.docker.com/r/apache/kafka/tags ; https://github.com/apache/kafka/blob/3.7.2/docker/jvm/Dockerfile ; https://github.com/apache/kafka/blob/3.7.2/docker/resources/common-scripts/configure |
| Alternative broker | `apache/kafka:3.9.2` (latest 3.x; tag exists) | https://hub.docker.com/r/apache/kafka/tags |
| `EnvVarConfigProvider` (+ `allowlist.pattern`, full match) | in Kafka 3.7.0 clients | https://github.com/apache/kafka/blob/3.7.0/clients/src/main/java/org/apache/kafka/common/config/provider/EnvVarConfigProvider.java |
| Connect restart API with `includeTasks`/`onlyFailed` (KIP-745) | in Kafka 3.7.0 | https://github.com/apache/kafka/blob/3.7.0/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/rest/resources/ConnectorsResource.java |
| Schema Registry image | `confluentinc/cp-schema-registry:7.7.13` (amd64 digest `sha256:8742dba8eb4e586856db6f4995c5528e6c799fb18844ea9a63eb684c6c2caee8`, built 2026-11-19) | https://hub.docker.com/r/confluentinc/cp-schema-registry/tags |
| CP ↔ AK mapping, support dates | CP 7.7.x = AK 3.7.x; 7.7 Standard EOS 2026-07-26, Platinum 2027-07-26; Java clients compatible with brokers of supported CP versions | https://docs.confluent.io/platform/current/installation/versions-interoperability.html |
| curl image (fetch stage + connect-init) | `curlimages/curl:8.23.0` (amd64 digest `sha256:3fb7e13e5d179a845c97d78204f3f1064d1907037f26a3ebf91710571151fd93`). Has `/bin/sh` (busybox), `/usr/bin/sha256sum`, `/usr/bin/unzip`. User `curl_user`, workdir `/home/curl_user` | https://hub.docker.com/r/curlimages/curl/tags |
| Converter runtime closure | Confluent Hub `confluentinc-kafka-connect-avro-converter-7.7.13.zip` `lib/` (31 jars, Apache-2.0); used as reference only | https://www.confluent.io/hub/confluentinc/kafka-connect-avro-converter |

**`connect/jars.lock` – the 31 jars (SHA-256, URL):**

```
02bab5795f6b62505cbded787750a24c6a0e5828d5286ff513eabc5a6cadd5f5  https://packages.confluent.io/maven/io/confluent/kafka-connect-avro-converter/7.7.13/kafka-connect-avro-converter-7.7.13.jar
55f57437ea1bb97e9330a7c55e9221588aac094a7e027671f850e6a673b0d107  https://packages.confluent.io/maven/io/confluent/kafka-connect-avro-data/7.7.13/kafka-connect-avro-data-7.7.13.jar
3377bf4e5218144972453151f3878f1b58518ba82c312dfad2cb4bb561fe6fed  https://packages.confluent.io/maven/io/confluent/kafka-avro-serializer/7.7.13/kafka-avro-serializer-7.7.13.jar
71a3ef9572d98fb312735b5b51a4f696abce431c7f36cf84931f5df355498401  https://packages.confluent.io/maven/io/confluent/kafka-schema-serializer/7.7.13/kafka-schema-serializer-7.7.13.jar
0ccceda6409123f20b05604f26562f8bad8ec1fbed4ddf9b2186914a994dcb0c  https://packages.confluent.io/maven/io/confluent/kafka-schema-converter/7.7.13/kafka-schema-converter-7.7.13.jar
ef58ab41bda1a4528810eaf80725c9b3b484f5aedd81a33f07272cbb69bd6f6f  https://packages.confluent.io/maven/io/confluent/kafka-schema-registry-client/7.7.13/kafka-schema-registry-client-7.7.13.jar
e5d8cf1c87dfc466d519508af204a11657128c13f593001e9cfd66e5217a4580  https://packages.confluent.io/maven/io/confluent/common-utils/7.7.13/common-utils-7.7.13.jar
71b710c8e71bc58ebdc6945176434e1f16830ba9f2891adad226796ee595d0bd  https://repo1.maven.org/maven2/io/confluent/logredactor/1.0.18/logredactor-1.0.18.jar
32a3670e4d15a02d2d9cfd251a7947b4a37266ed8d685176a6deb60833781fe7  https://repo1.maven.org/maven2/io/confluent/logredactor-metrics/1.0.18/logredactor-metrics-1.0.18.jar
b3c55da4c58304f823f4a2161a308888b9e7b8bc1c7387a4fa3ca1cd48617f93  https://repo1.maven.org/maven2/org/apache/avro/avro/1.11.5/avro-1.11.5.jar
27bb5d40f37c3bb7205b4a0540247df057715e9f6cbbd97d626ab8b50318bb04  https://repo1.maven.org/maven2/org/apache/commons/commons-compress/1.26.1/commons-compress-1.26.1.jar
4eeeae8d20c078abb64b015ec158add383ac581571cddc45c68f0c9ae0230720  https://repo1.maven.org/maven2/org/apache/commons/commons-lang3/3.18.0/commons-lang3-3.18.0.jar
d1e417901235fae3aa0cb9736baeaf5b74de7349817d1c72390d82e3d83d3a97  https://repo1.maven.org/maven2/commons-io/commons-io/2.16.0/commons-io-2.16.0.jar
ec87bfb55f22cbd1b21e2190eeda28b2b312ed2a431ee49fbdcc01812d04a5e4  https://repo1.maven.org/maven2/commons-codec/commons-codec/1.16.1/commons-codec-1.16.1.jar
825fa72dfb9e2f8a642322f1390dbac22c30d15ebd6dc6b3772158821ee124eb  https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-core/2.18.11/jackson-core-2.18.11.jar
075ad94a76c3edf83e1972dc26f476361eb6b9d0e260d93fc11105509bc79cab  https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-databind/2.18.11/jackson-databind-2.18.11.jar
9eab0d36da981645392427eedcb087e13be542488e37f935723dc0be50d18a53  https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-annotations/2.18.11/jackson-annotations-2.18.11.jar
fc8b46cce9ab081a8c0995c79bd58d8bf190c0897cc1a39b929002bd0d2a9c6a  https://repo1.maven.org/maven2/com/fasterxml/jackson/dataformat/jackson-dataformat-csv/2.18.11/jackson-dataformat-csv-2.18.11.jar
efb0704bc8c9ff1eab7f1f8d0aabe3365d601b875b6dfc2a89ff750f9e0a8d2f  https://repo1.maven.org/maven2/com/fasterxml/jackson/datatype/jackson-datatype-jdk8/2.18.11/jackson-datatype-jdk8-2.18.11.jar
bd7fa227591fb8509677d0d1122cf95158f3b8a9f45653f58281d879f6dc48c5  https://repo1.maven.org/maven2/com/google/guava/guava/32.0.1-jre/guava-32.0.1-jre.jar
a171ee4c734dd2da837e4b16be9df4661afab72a41adaf31eb84dfdaf936ca26  https://repo1.maven.org/maven2/com/google/guava/failureaccess/1.0.1/failureaccess-1.0.1.jar
b372a037d4230aa57fbeffdef30fd6123f9c0c2db85d0aced00c91b974f33f99  https://repo1.maven.org/maven2/com/google/guava/listenablefuture/9999.0-empty-to-avoid-conflict-with-guava/listenablefuture-9999.0-empty-to-avoid-conflict-with-guava.jar
766ad2a0783f2687962c8ad74ceecc38a28b9f72a2d085ee438b7813e928d0c7  https://repo1.maven.org/maven2/com/google/code/findbugs/jsr305/3.0.2/jsr305-3.0.2.jar
e316255bbfcd9fe50d165314b85abb2b33cb2a66a93c491db648e498a82c2de1  https://repo1.maven.org/maven2/org/checkerframework/checker-qual/3.33.0/checker-qual-3.33.0.jar
9e6814cb71816988a4fd1b07a993a8f21bb7058d522c162b1de849e19bea54ae  https://repo1.maven.org/maven2/com/google/errorprone/error_prone_annotations/2.18.0/error_prone_annotations-2.18.0.jar
f02a95fa1a5e95edb3ed859fd0fb7df709d121a35290eff8b74dce2ab7f4d6ed  https://repo1.maven.org/maven2/com/google/j2objc/j2objc-annotations/2.8/j2objc-annotations-2.8.jar
c8b5c3472d4db594a865b2e47f835d07fb8b1415eeba559dccfb0a6945f033cd  https://repo1.maven.org/maven2/com/google/re2j/re2j/1.6/re2j-1.6.jar
69ff84463d1d7cc5cfdb8baf2b6e5f7af153d351bf0dbee3bbc8916247afac74  https://repo1.maven.org/maven2/com/eclipsesource/minimal-json/minimal-json/0.9.5/minimal-json-0.9.5.jar
880c9d896e4b74a06c549c15ca496450165d6909fa15d7e662bee8f6a66d7afa  https://repo1.maven.org/maven2/org/yaml/snakeyaml/2.0/snakeyaml-2.0.jar
59573c4d6357c2121d40069959879cf008783cc8208dc5123f759b0e6a0077ad  https://repo1.maven.org/maven2/io/swagger/core/v3/swagger-annotations/2.1.10/swagger-annotations-2.1.10.jar
d3ef575e3e4979678dc01bf1dcce51021493b4d11fb7f1be8ad982877c16a1c0  https://repo1.maven.org/maven2/org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar
```

## Consequences

**Easier:** one Kafka line (3.7) everywhere, so no client/broker or converter/runtime mismatch. Converter integrity is
provable (two checksum sources) and its presence is checked twice (build: class in jar; runtime: Connect plugin
list → healthcheck). `RESET_DATA` needs no CDC action at all. Secrets never leave `.env`/the worker env. Registration
and the restart fallback share one script and one image. Topic settings come from the contract, not broker defaults.

**Harder / watch out:**
- Upgrading Confluent or Debezium means regenerating `jars.lock` from the matching Hub package `lib/` and the Maven
  `.sha1` files (procedure above), and keeping CP minor = AK minor of the Debezium image.
- `auto.create.topics.enable=false`: any new producer must create its topic explicitly (Task 3 consumer only reads.
  Spark in Task 4 only reads Kafka).
- Task 4 (R7/D9): the Spark UI must not use host port 8081. Spark reads `kafka:29092` in-network and must strip the
  5-byte Confluent header (CLAUDE.md pitfall). The `-key` subjects are AVRO too.
- Changing `decimal.handling.mode`, `time.precision.mode`, `topic.prefix` or the publication mode later is a full CDC
  reset (E8).

**Builders must follow:** sections 1–8 exactly (tags, env, connector properties, file layout). No `common-config` jar.
No unwrap SMT. Converters go in the connector JSON. The JSON is sent byte-for-byte. Every bind mount gets `:z`. The new
services use the `x-service-defaults` anchor (`connect-init` overrides `restart`). There is no `container_name`.

**Rollback:** the Task 2 services are additive. Removing `kafka`, `schema-registry`, `connect`, `connect-init` and the
`kafka_data` volume restores the Task 1 stack. The leftovers in Postgres are slot `shop_cdc_slot` (it holds WAL up to
1 GB, `max_slot_wal_keep_size`) and publication `shop_cdc_publication`. Drop them:
`SELECT pg_drop_replication_slot('shop_cdc_slot'); DROP PUBLICATION IF EXISTS shop_cdc_publication;`.
Fallback for serialization only through a new ADR (JSON).

## 11. Remarks for the spec (owner: `analyst`; non-blocking, the architect does not edit the spec)

| # | Where | Remark |
|---|---|---|
| R1 | AC21 | `make test` runs AC22, but on a fresh stack `customers`/`products` only have `c`/`d` events after the AC9 statements. Add "runs the AC9 statements first as a self-cleaning fixture" to AC21 (this ADR already tells the builders to do so, section 8) |
| R2 | AC16 | With `all_tables`, the `pg_publication_tables` query returns `3` **and** `puballtables = t`. Suggest stating the exact check: `SELECT puballtables FROM pg_publication WHERE pubname='shop_cdc_publication'` → `t` |
| R3 | AC14 / AC15 / AC23 / runbook | The F14 command is `make cdc-restart` (section 7). Schema Registry restart may leave the task `FAILED` if the converter's error is not retriable. That is covered by the same command, and AC14 already allows it |
| R4 | F14 text | `errors.retry.delay.max.ms` / `errors.retry.timeout` are **Connect framework** settings (converter/SMT stage). `errors.max.retries` / `retriable.restart.connector.wait.ms` are **Debezium** settings (source connection). Both are used (section 5). Wording only |

Modeler issue I1 (AC12 vs AC16 order) is still open with the analyst. It does not change this design.
