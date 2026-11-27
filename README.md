# Mini Data Platform

Simulated business process → PostgreSQL → Debezium → Kafka (+ Schema Registry) → Spark Structured Streaming
→ MinIO (Delta Lake), all in Docker. Built by a team of AI agents (Claude Code) following the data-team
roles and handovers from the course – see [docs/team.md](docs/team.md) and [docs/agent-log.md](docs/agent-log.md).

## Status
- [x] Task 1 – Python simulator → PostgreSQL
- [x] Task 2 – Debezium CDC (Kafka + Schema Registry introduced here) –
  [release report](docs/handovers/task-2-release.md)
- [x] Task 3 – Kafka + Schema Registry + consumer – [release report](docs/handovers/task-3-release.md)
- [x] Task 4 – Spark Structured Streaming – [release report](docs/handovers/task-4-release.md)
- [ ] Task 5 – MinIO + Delta Lake
- [ ] Task 6 – Automation & reliability

## Architecture
_To be completed by the agents (diagram + description)._

## Deploy from scratch
_Current scope: Task 1 (`postgres` + `simulator`), Task 2 (`kafka`, `schema-registry`, `connect`, one-shot
`connect-init`), Task 3 (`consumer`) and Task 4 (`spark`). Later tasks extend this section; the full version comes in
Task 6._

**Prerequisites**
- Docker Engine with the Compose v2 plugin (`docker compose version`), `make` (optional), ~5 GB free RAM for
  Tasks 1–4 (memory limits: kafka 1 GB, connect 1 GB, schema-registry 768 MB, consumer 256 MB, **spark 2 GB**,
  typically ≈ 1.2–1.5 GB used; the full stack with MinIO later needs 6–8 GB).
- Internet access on the first build: `connect/Dockerfile` downloads 31 pinned jars (Confluent AVRO converter) from
  `packages.confluent.io` and Maven Central and checks each SHA-256 from `connect/jars.lock`; `consumer/Dockerfile`
  installs two pinned wheels from PyPI (`confluent-kafka`, `fastavro`); `spark/Dockerfile` pulls the official
  `spark:3.5.9-scala2.12-java17-python3-ubuntu` image (~1.9 GB) and downloads 5 pinned jars (~6 MB, Kafka source +
  AVRO) from Maven Central, checking each SHA-256 from `spark/jars.lock`. After the first build, restarts and clean
  starts need no internet.
- Your user can run Docker: on Fedora either add it to the `docker` group
  (`sudo usermod -aG docker $USER`, then log out and in) or prefix the commands with `sudo`.
- Fedora / SELinux: the bind mount `./data` uses the shared label `:z` in `docker-compose.yml` (Docker relabels
  the directory as `container_file_t` without a per-container MCS category, so several containers and parallel
  stacks can read it; the private `:Z` would let only the last container that mounted it read it), so no manual
  `chcon` is needed.
- Free host ports on `127.0.0.1`: `5432` Postgres, `9092` Kafka, `8081` Schema Registry, `8083` Kafka Connect,
  `4040` Spark UI (or set `POSTGRES_HOST_PORT`, `KAFKA_HOST_PORT`, `SCHEMA_REGISTRY_HOST_PORT`, `CONNECT_HOST_PORT`,
  `SPARK_UI_HOST_PORT` in `.env`).

**Steps**
```bash
git clone <repo-url> mini-data-platform && cd mini-data-platform
cp .env.example .env            # then edit .env and set your own POSTGRES_PASSWORD
docker compose up -d --build    # or: make up
docker compose ps               # every service "(healthy)"; connect-init "Exited (0)" once the connector is RUNNING
```
Start order (enforced by healthchecks + `depends_on`): postgres → simulator; kafka → schema-registry → connect
(healthy only after the AVRO converter is loaded) → connect-init (also waits for the simulator) registers the
Debezium connector `shop-postgres-cdc`. The `consumer` starts as soon as kafka + schema-registry are healthy (in
parallel with connect); it does not wait for the topics, its regex subscription picks them up when the connector's
snapshot creates them (within ~15 s). The `spark` job also starts once kafka + schema-registry are healthy; it waits
by itself until the three `shop.public.<table>-value` subjects exist (logging `WARNING waiting for schema registry
subject …` every 30 s and staying healthy meanwhile), then starts its queries from `earliest`. Measured in the release test: connector `RUNNING` ~35 s after
`down -v && up -d --build` on a warm build cache (the first build also downloads the images and 31 jars).
Task 3 release: 6 services healthy, `connect-init` Exited (0) and the connector `RUNNING` 33 s after `down -v`; the consumer printed the
snapshot of all 3 topics 38 s after `down -v`, with no manual step.
Task 4 release: `up` returned after 29 s; all 7 long-running services (incl. `spark`) healthy at +29 s, `connect-init` Exited (0) / connector `RUNNING` at +33 s; Spark waited for the subjects, started its 5 queries and wrote the first change rows 42 s after `down -v` (warm build cache; the first build also pulls the ~1.9 GB Spark image).
Compose refuses to start if `POSTGRES_USER` or `POSTGRES_PASSWORD` is missing (`required variable ... is missing`).

**Check that it works**
```bash
docker compose logs simulator | grep -i loaded     # loaded 60 / 40 / 120 rows into customers / products / orders
make psql                                          # interactive psql inside the container
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SHOW wal_level"'   # logical
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT max(order_id) FROM orders"'  # grows over time
docker compose logs connect-init | tail -3         # "HTTP 201 (created)" (later runs: "PUT skipped") ... "are RUNNING"
make cdc-status                                    # connector + task RUNNING
make topics                                        # shop.public.customers / products / orders, __debezium-heartbeat.shop, _connect-*, _schemas
make subjects                                      # shop.public.<table>-key / -value (+ __debezium-heartbeat.shop-key / -value)
make consumer-logs                                 # decoded CDC events, one line per event (Ctrl-C to leave)
make test                                          # smoke test: PASS/FAIL per check, exit 0 only if all pass (waits SMOKE_MIN_STREAM_SEC, default 300 s)
```
`make test` knobs (env, optional): `SMOKE_MIN_STREAM_SEC` (default 300) – minimum streaming time since the snapshot
before the CDC checks; `SMOKE_T3_LATENCY_SEC` (default 90) – how long the T3-AC11 latency check collects new events
(needs ≥ 20 orders events; raise it in a slow simulator mode), e.g. `SMOKE_T3_LATENCY_SEC=150 make test`.
The Task 2 checks print as `AC2` … `AC11`, `AC22`, `LIVE`; the Task 3 checks are prefixed `T3-` (`T3-AC2` … `T3-AC8`, `T3-AC11`,
`T3-AC20`), because both specs number their criteria from AC1.

**Simulator settings** (in `.env` or per command; see `docs/specs/task-1.md` for all values):
```bash
SIM_MODE=demo docker compose up -d --force-recreate simulator     # faster events for a demo
SIM_MAX_EVENTS=50 docker compose up -d --force-recreate simulator # stop after 50 events, stay idle
RESET_DATA=true docker compose up -d --force-recreate simulator   # reload the seed once ...
docker compose up -d --force-recreate simulator                   # ... then IMMEDIATELY recreate without it
```
> **Warning – `RESET_DATA=true` sticks to the container.** Compose bakes the value into the container when it is
> created. Every automatic restart of that container (`restart: unless-stopped`, e.g. after a Postgres restart makes
> the simulator exit 1, or a host reboot) drops the 3 tables and reloads the seed **again**, until the container is
> recreated without the variable. So: set it for one run only (on the command line, never in `.env`), check the log
> for `RESET_DATA=true: dropped 3 tables`, then run the second command above. Verify with
> `docker compose exec simulator env | grep RESET_DATA` → `RESET_DATA=false`.
> The same applies to any `SIM_*` override set on the command line: it stays until the next recreate.

**Everyday commands**

| What | Command |
|---|---|
| Start / rebuild | `make up` (`docker compose up -d --build`) |
| Stop, keep data | `make down` (`docker compose down`) |
| Stop and delete all data of this project | `make reset` (`docker compose down -v`) |
| Clean-start test | `make clean-start` (`docker compose down -v && docker compose up -d --build`) |
| Logs | `make logs` or `make logs SVC=simulator` |
| Status / health | `make ps` |
| CDC connector status | `make cdc-status` (or from the host: `curl -s 'localhost:8083/connectors?expand=status'`) |
| Restart a FAILED connector / task | `make cdc-restart` |
| (Re-)register the connector | `make cdc-register` (idempotent `PUT /connectors/shop-postgres-cdc/config`) |
| Kafka topics / Schema Registry subjects | `make topics` / `make subjects` |
| Watch decoded CDC events | `make consumer-logs` (`docker compose logs -f consumer`) |
| Read all CDC topics once (pretty / json) | `make consume` / `make consume-json > /tmp/t3.jsonl` |
| Consumer group offsets and lag | `make groups` (or `make groups GROUP=<id>`) |
| Consumer unit tests (offline) | `make consumer-test` |
| Smoke test | `make test` (`infra/smoke_test.sh`) |
| Consumer robustness test (Task 3 AC14, scratch topic) | `make test-ac14` (`infra/t3_ac14.sh`) |
| Watch the Spark job | `make spark-logs` (`docker compose logs -f spark`); Spark UI <http://localhost:4040> |
| Query the Spark output | ``make spark-sql Q='SELECT count(*) FROM parquet.`/data/lake/changes/orders`'`` (no `Q` = interactive shell) |
| Reset the Spark output + checkpoints | `make spark-reset` |
| Spark unit tests (offline) | `make spark-test` |
| Spark robustness test (Task 4 AC13, scratch topic) | `make test-ac13` (`infra/t4_ac13.sh`) |

**Common problems**
- `port is already allocated` → another Postgres uses 5432: set `POSTGRES_HOST_PORT=55432` in `.env`.
- `permission denied while trying to connect to the Docker daemon socket` → see the `docker` group note above.
- `Permission denied` reading `/data/*.csv` on Fedora → the `:z` label is missing from a modified compose file, or
  someone mounted `./data` with the private `:Z` elsewhere (check `ls -Z data/`: expected `...:container_file_t:s0`
  without `:cNNN,cNNN`); fix the mount and recreate the container. Note: Docker CE on Fedora runs **without**
  SELinux support by default (`docker info` lists no `selinux` security option); then the label is not applied,
  `ls -Z data/` keeps `user_home_t` and containers are not confined, so this error cannot occur. The `:z` matters
  for engines with SELinux enabled (Podman, or Docker with `"selinux-enabled": true` in `/etc/docker/daemon.json`).
- Simulator restarting → `docker compose logs simulator`; exit code 2 = invalid config / CSV contract, 1 = DB unreachable.
  Exit 2 is not fixed by restarting: correct `.env` / the CSV, then `docker compose up -d --force-recreate simulator`.
- Seed data reloaded unexpectedly / orders back to 120 → the container was created with `RESET_DATA=true`
  (see the warning above); recreate it without the variable.
- Full runbook and the last clean-start test result: [docs/handovers/task-1-release.md](docs/handovers/task-1-release.md).
- Data volume is `pg_data` (named volume `mini-data-platform_pg_data`); it survives `down` and is removed only by `down -v`.

### CDC runbook (Task 2)
Decisions: [ADR 0002](docs/adr/0002-task-2-cdc-debezium-kafka-avro.md). Full runbook and the clean-start result:
[docs/handovers/task-2-release.md](docs/handovers/task-2-release.md).

**Where things are.** Connector `shop-postgres-cdc` (config `connect/shop-postgres-cdc.json`, script
`connect/cdc-ctl.sh`), slot `shop_cdc_slot`, publication `shop_cdc_publication` (`FOR ALL TABLES`), topics
`shop.public.{customers,products,orders}` (AVRO, 7 days retention), heartbeat topic `__debezium-heartbeat.shop`.
Connect configs/offsets/status are in the topics `_connect-*`, schemas in `_schemas`, all on the named volume
`kafka_data`, so `down` keeps them and `down -v` deletes them. Logs: `docker compose logs -f connect`
(also `kafka`, `schema-registry`, `connect-init`).

**Read a topic.** Normally use the Python consumer (`make consume`, see Task 3 below). The Confluent console
consumer runs as a one-shot container from the Schema Registry image, **not** with `exec` inside the running
registry: a second JVM there shares the registry's 768 MB limit and pushed it to 682 MiB in the Task 2 release
(ADR 0003 section 7). Hence the URL `schema-registry:8081`, not `localhost:8081`:
```bash
docker compose run --rm --no-deps -T --entrypoint timeout schema-registry 60 kafka-avro-console-consumer \
  --bootstrap-server kafka:29092 --topic shop.public.orders --from-beginning --max-messages 5 \
  --property schema.registry.url=http://schema-registry:8081 --property print.key=true
```
From the host, Kafka clients use `localhost:9092` (`KAFKA_HOST_PORT`); containers use `kafka:29092`.
When you `exec` a Kafka CLI tool in the `kafka` container, pass `-e KAFKA_HEAP_OPTS=-Xmx128m` (as `make topics`
does): otherwise the tool inherits the broker's 512 MB heap setting inside the broker's 1 GB memory limit.

**Restart strategy (F14).** Lost connections to Postgres / Kafka are retried automatically (Debezium every 10 s
without limit; Connect retries converter errors for 5 min). If `make cdc-status` still shows `FAILED` after the
cause is fixed (e.g. after `docker compose stop postgres` + `start`), run **`make cdc-restart`**: it restarts only
the failed instances and exits 0 when connector + task are `RUNNING`. A non-retriable error (bad config,
incompatible schema, invalidated slot) stays `FAILED` on purpose: read `docker compose logs connect`, fix, then
`make cdc-restart`.

**Common failures**
- `connect` never becomes healthy → `docker compose logs connect`; the healthcheck requires
  `io.confluent.connect.avro.AvroConverter` in `/connector-plugins`. Rebuild: `docker compose build --no-cache connect`.
- Build fails with `sha256sum: WARNING: ... did NOT match` → a downloaded jar differs from `connect/jars.lock`.
  Do not edit the hash to make it pass; re-check the artefact (ADR 0002 upgrade procedure).
- `connect-init` exited non-zero → `docker compose logs connect-init`, then `make cdc-register`.
- Host client cannot reach Kafka → it must use `localhost:<KAFKA_HOST_PORT>` (the advertised host listener), not
  `kafka:29092`. A producer to a non-existent topic times out: `auto.create.topics.enable=false` on purpose.
- Container `OOMKilled` (`docker inspect -f '{{.State.OOMKilled}}' <container>`) → raise `mem_limit`, not the heap.
- Worker config: `/kafka/config` is a `tmpfs`, so the entrypoint rebuilds `connect-distributed.properties` from the
  `CONNECT_*` variables on every start and a removed variable cannot linger. Changed a variable → just
  `docker compose up -d connect` (no data loss: Connect state is in the `_connect-*` topics).
- Task `FAILED` after Postgres was **stopped** (not restarted) → while the container is gone its DNS name
  `postgres` does not resolve, Debezium's restart fails with `UnknownHostException: postgres` / `Couldn't obtain
  encoding for database shop`, and Connect marks that non-retriable. Start Postgres, then `make cdc-restart`.
- `docker compose stop postgres` takes 30 s and the next start logs `database system was not properly shut down;
  automatic recovery in progress` → Postgres waits for the Debezium walsender at shutdown and is SIGKILLed after
  `stop_grace_period`. Committed data is safe (WAL recovery), but for planned maintenance stop Connect first:
  `docker compose stop connect && docker compose stop postgres` (clean stop in ~1 s), then start both.

**`RESET_DATA` and Kafka.** Capture continues by itself after a simulator reset (publication `FOR ALL TABLES`).
Old events stay in the topics, the `DROP` emits **no** `d` events, and the reload re-issues the same keys
(customers 1–60, products 1–40, orders 1001–1120 and again 1121+): the topics then hold **two generations of
keys**. Any replay must start at the current generation or follow a full reset (release test: after a reset a
full-topic replay of orders gave 444 rows, the replay from the generation start gave 162 = Postgres). Procedure: the
two simulator commands under "Simulator settings" above, nothing else (no Connect / Postgres / REST command).

**Full CDC reset.** Simplest: `make reset && make up` (`down -v`: all data, topics, schemas, offsets). Without
touching Postgres data: delete the connector (`docker compose exec connect curl -X DELETE
localhost:8083/connectors/shop-postgres-cdc`), then in `make psql`:
`SELECT pg_drop_replication_slot('shop_cdc_slot'); DROP PUBLICATION IF EXISTS shop_cdc_publication;`, delete the
CDC topics and subjects and the connector's offsets, then `make cdc-register` (new snapshot). The same steps
recover from an **invalidated slot** (Connect down long enough for the slot to exceed
`max_slot_wal_keep_size=1024MB`; the task fails with a slot error).

### Read the CDC events (Task 3)
Decisions: [ADR 0003](docs/adr/0003-task-3-kafka-schema-registry-consumer.md); output contract: `## Data model` in
[docs/specs/task-3.md](docs/specs/task-3.md); code, env table and tests: [consumer/README.md](consumer/README.md).
The consumer (`confluent-kafka` + `fastavro`, Python 3.11) strips the 5-byte Confluent header, fetches the writer
schema by id from Schema Registry (cached), decodes key and value and prints one record per Kafka message.

**Three ways to run it** (same image, `mini-data-platform-consumer`):

| Mode | Command | Kafka / SR address | Offsets |
|---|---|---|---|
| (a) service, always on | `docker compose up -d` (part of the stack); watch with `make consumer-logs` | `kafka:29092`, `http://schema-registry:8081` | group `shop-cdc-printer`, committed after printing (at-least-once), resumes after a restart |
| (b) on-demand, in the compose network | `make consume` / `make consume-json`, or `docker compose run --rm --no-deps -T -e … consumer` | same as (a) | no committed group (assign from the beginning); never moves the service's position |
| (c) from the host (EXTERNAL listener) | see below | `localhost:9092`, `http://localhost:8081` | as (b) |

```bash
# (b) with your own settings, e.g. only orders, json, stop after 20 records:
docker compose run --rm --no-deps -T -e CONSUMER_OUTPUT=json -e CONSUMER_FROM_BEGINNING=true \
  -e CONSUMER_MAX_MESSAGES=20 -e 'CONSUMER_TOPIC_PATTERN=^shop\.public\.orders$' consumer
# (c) host network: proves the host listener; host ports from .env (defaults 9092 / 8081).
docker run --rm --network host -e KAFKA_BOOTSTRAP_SERVERS=localhost:9092 -e SCHEMA_REGISTRY_URL=http://localhost:8081 \
  -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true mini-data-platform-consumer
```
(c) needs the image built once (`make up` or `docker compose build consumer`); with another project name
(`-p test`) take the image name from `docker compose config --images`. A native run on the host needs Python 3.11
(`consumer/README.md`); the Fedora host Python 3.15 has no wheels for the pinned libraries, so use the image.

**Settings** (env, all optional except the two addresses which compose sets): `CONSUMER_OUTPUT` `pretty`|`json`,
`CONSUMER_FROM_BEGINNING`, `CONSUMER_EXIT_AT_END`, `CONSUMER_MAX_MESSAGES`, `CONSUMER_MAX_SECONDS` (0 = no limit),
`CONSUMER_TOPIC_PATTERN` (regex starting with `^`, default `^shop\.public\..+`), `CONSUMER_GROUP_ID`,
`CONSUMER_AUTO_OFFSET_RESET`, `CONSUMER_ON_ERROR` `skip`|`fail`, `CONSUMER_MASK_PII`, `LOG_LEVEL`. For the service,
the run-mode variables (`FROM_BEGINNING`, `EXIT_AT_END`, `MAX_*`, `ON_ERROR`) are fixed in `docker-compose.yml` on
purpose (a one-shot setting plus `restart: unless-stopped` would re-print everything in a loop); the others can be
set in `.env` (see `.env.example`), then `docker compose up -d consumer`.

**How to read the output.** Records go to **stdout**, logs and the final summary to **stderr**
(`make consume-json > out.jsonl` keeps only records).
- `pretty` (default): one line per event,
  `<topic>[<partition>]@<offset> sid=<value schema id> <LABEL> key={…} commit=<time> | <payload>`. Labels:
  `SNAPSHOT` (initial snapshot), `INSERT`, `UPDATE` (only changed columns as `col: old -> new`), `DELETE` (full
  `before`), `TOMBSTONE` (`(no value)`; the CDC connector sends none, `tombstones.on.delete=false`), `RECORD` (plain AVRO, not a Debezium envelope).
  Decimals and timestamps are printed exactly as Debezium sent them (`"19.90"`, `"2026-11-25T10:01:40.5Z"`).
- `json`: one compact UTF-8 object per line with `topic`, `partition`, `offset`, key, schema ids, `op`, full
  `before`/`after`, `source`, timestamps and `consumed_ts_ms` (field list: spec K3).
- stderr ends with `summary consumed=<n> printed=<n> errors=<n> tombstones=<n> key_warnings=<n> per_topic=…`.

**Consumer runbook**
- Status: `docker compose ps consumer` → `(healthy)`. The healthcheck only checks that the poll loop is alive
  (heartbeat file); a Kafka or Schema Registry outage is a wait with WARNING retry lines, not unhealthy.
- Lag: `make groups` → `LAG` per topic of group `shop-cdc-printer` should be ≤ a few messages.
- **Replay the service from the beginning:**
  ```bash
  docker compose stop consumer
  docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka:29092 --group shop-cdc-printer --reset-offsets --to-earliest --all-topics --execute
  docker compose start consumer
  ```
  (the reset is refused while the service is running: the group must be empty).
- PII: `CONSUMER_MASK_PII=true` in `.env`, then `docker compose up -d consumer` → `first_name`, `last_name`,
  `email` appear as `***<8 hex>`. The service log is rotated (json-file, 10 MB × 3), so at most ~30 MB of it exist.
- Robustness check: `make test-ac14` (`infra/t3_ac14.sh`) produces to the scratch topic `t3test.events` two AVRO
  schema versions, one non-AVRO value and one tombstone, reads them with the consumer and checks the output (schema
  change without restart, one skipped `magic byte 110 != 0` error, tombstone with raw key). It deletes the topic and
  the subject afterwards, also on failure; the shop topics are untouched. Separate from `make test` on purpose.
- Logs: `make consumer-logs`; the container log file is removed with the container (`down`).

**Troubleshooting**
- `ERROR decode error topic=… offset=… part=value reason=magic byte <n> != 0` → a message that is not in the
  Confluent AVRO format (e.g. written by a plain console producer) was skipped; the consumer goes on. `unknown schema
  id <id>` → the schema was deleted from the registry. Neither is fixed by a restart.
- `WARNING schema registry unreachable (…), retry in <s> s` → the registry is down or restarting; the consumer waits
  and continues by itself (`docker compose ps schema-registry`).
- `WARNING kafka client error: … (<n> similar suppressed in the last 60 s)` → the broker is down or restarting.
  librdkafka reconnects by itself; the consumer logs at most one such line per error code per minute, never ERROR,
  and catches up when the broker is back (`docker compose ps kafka`, then `make groups` for the lag).
- Exit code 2 with one line naming a variable → invalid or missing setting (e.g. a pattern without leading `^`);
  fix it and run again. A restart does not help.
- Prints nothing after a clean start → the connector has not created the topics yet (`make cdc-status`,
  `make topics`); the consumer picks them up within ~15 s once they exist, no restart needed.
- Service printed everything again → its group offsets were lost: `down -v`, or the service was stopped longer than
  the broker's 7-day group offset retention. Harmless for a printer.
- After `RESET_DATA=true` the topics hold two generations of the same keys (see "`RESET_DATA` and Kafka"), so a
  from-beginning read shows both.
- Host run (c) fails with `Connection refused` / `Failed to resolve 'kafka:29092'` → use `--network host` and the
  `localhost` addresses with the host ports from `.env`; `kafka:29092` only works inside the compose network.
- Consumer `OOMKilled` (`docker inspect -f '{{.State.OOMKilled}}' $(docker compose ps -q consumer)`) → not expected
  (prefetch is capped at 16 MB, limit 256 MB); report it with `docker stats` output.

### Process the stream with Spark (Task 4)
Decisions: [ADR 0004](docs/adr/0004-task-4-spark-structured-streaming.md); output contracts, columns and log wording:
`## Data model` in [docs/specs/task-4.md](docs/specs/task-4.md); job code, env table and tests:
[spark/README.md](spark/README.md).

**What runs.** One `spark` service: a PySpark 3.5.9 driver in `local[2]` mode (the course diagram's "Spark single
node"), image = official `spark:3.5.9-scala2.12-java17-python3-ubuntu` + 5 checksummed jars (`spark/jars.lock`). It
reads the three CDC topics from `kafka:29092`, strips the 5-byte Confluent header, decodes each message with the writer
schema of its id from Schema Registry, unwraps the Debezium envelope, casts and enriches the rows, and builds a
1-minute order-flow aggregate. Output is Parquet on the named volume `spark_data` (Delta on MinIO follows in Task 5):

| Query (= checkpoint dir) | Reads | Writes (under `/data/lake`) |
|---|---|---|
| `changes_customers` / `changes_products` / `changes_orders` | `shop.public.<table>` | `changes/<table>` (one row per CDC event, partitioned by `ingest_date`), `quarantine/<table>` (only if a message was rejected); `changes_orders` also prints a 5-row orders sample per batch |
| `order_flow_1m` | the files of `changes/orders` | `agg/order_flow_1m` (one row per closed 1-minute window, final ≈ 2.5–3 min after the minute ends) + console |
| `order_flow_1m_console` | same | console only (live, still-open windows); persists nothing |

Checkpoints: `/data/checkpoints/<query>`. Output and checkpoints share the volume, so they survive `docker compose
down` and are removed together by `down -v` or `make spark-reset`. Memory: `mem_limit 2g`, driver heap 768 MB
(`SPARK_DRIVER_MEMORY`), glibc `MALLOC_ARENA_MAX=2` (image), typically 1.2–1.5 GB used. Note: the Spark image's Python is 3.10 (ADR 0004 exception to the
3.11 convention; it applies to `spark/` only).

**Watch it.**
- `docker compose ps spark` → `(healthy)`. The healthcheck (`spark/app/healthcheck.py`) fails only when a query stops
  reporting progress for 60 s (hung driver); waiting for Schema Registry subjects counts as healthy.
- `make spark-logs`: one `start spark=3.5.9 topics=… lake_root=… checkpoint_root=… …` line, then per query and batch
  `progress query=<name> batch=<n> input=<n> written=<n> quarantined=<n> tombstones=<n> duration_ms=<n>`
  (`order_flow_1m`: `… windows=<n> watermark=<UTC> …`), plus the console order flow. Spark's own logging is at WARN
  (`spark/conf/log4j2.properties`); the log is rotated (10 MB × 3).
- Spark UI: <http://localhost:4040> → **Structured Streaming** tab (all queries, input rate, batch durations).

**Read the output.** `make spark-sql` runs Spark SQL in a **throwaway** container of the same image and volume
(`local[1]`, 512 MB, UI off, UTC) – never `exec` into the running job, a second JVM there would share its 2 GB limit.
Put the query in single quotes so the shell leaves the backticks alone:
```bash
make spark-sql Q='SELECT cdc_op, count(*) FROM parquet.`/data/lake/changes/orders` GROUP BY 1 ORDER BY 1'
make spark-sql Q='SELECT order_id, status, prev_status, status_transition, total_amount, cdc_op, cdc_source_ts
                  FROM parquet.`/data/lake/changes/orders` ORDER BY kafka_offset DESC LIMIT 10'
make spark-sql Q='SELECT window_start, new_orders_cnt, new_orders_amount, to_paid_cnt, to_shipped_cnt, purged_cnt, events_cnt
                  FROM parquet.`/data/lake/agg/order_flow_1m` ORDER BY window_start DESC LIMIT 10'
make spark-sql Q='SELECT quarantine_reason_code, count(*) FROM parquet.`/data/lake/quarantine/orders` GROUP BY 1'
make spark-sql                    # interactive spark-sql> shell, same settings
```
A `[PATH_NOT_FOUND]` error for `quarantine/<table>` means nothing was quarantined yet (the path is created by the
first rejected message). The same files can be read by any Parquet reader from a container that mounts `spark_data`.

**Reset (`make spark-reset`).** Stops the job, deletes `/data/lake`, `/data/checkpoints` (and `/data/t4test`) in a
one-shot container, starts the job again; it then rebuilds everything from `earliest` (Kafka keeps 7 days). Outputs
and checkpoints of **all** queries are always reset together: the order-flow queries read the files of
`changes/orders`, so a partial reset would leave them pointing at deleted files. Needed after:
- any change of the output schema or format, of `SPARK_WINDOW`/`SPARK_WATERMARK`, of the shuffle partitions, or of the
  topic of an existing table;
- an upstream column add (Task 2 E8) – old and new Parquet files then differ; alternatively read once with
  `--conf spark.sql.parquet.mergeSchema=true` in the interactive form;
- a breaking upstream change (full CDC reset), or Kafka wiped while the checkpoints were kept: the job stops with a
  `failOnDataLoss` error (offsets in the checkpoint no longer exist) and restart-loops until the reset;
- a Spark outage longer than Kafka's 7-day retention (same error).

**Spark runbook / troubleshooting**
- **Delivery.** A graceful `docker compose stop spark` drains the running batches (up to 60 s) and writes no
  duplicates. After a hard kill (`kill -9`, OOM, power loss) the one batch in flight may be written twice as
  **byte-identical** rows: read with `SELECT DISTINCT` or deduplicate on (`kafka_topic`, `kafka_partition`,
  `kafka_offset`); the aggregate may hold a window twice with identical values (dedupe on `window_start`). Task 5
  (Delta) makes the writes idempotent.
- **`WARNING quarantine query=… count=<n> reasons=<code>=<n>`** → `n` messages could not become change rows (e.g.
  `magic_byte` = not Confluent AVRO, `avro_decode_error`, `cast_failed`, `unknown_schema_id`); the raw bytes and the
  reason are in `quarantine/<table>`, the job goes on. Find the cause with the query above.
- **`ERROR new schema id <id> for <subject>, restarting to rebuild the decoder`** → expected once per schema evolution:
  the job exits 1, Docker restarts it (~40–60 s) and it picks up the new schema. Nothing is skipped.
- **`WARNING schema registry unreachable (…), retry in <s> s`** / **`waiting for schema registry subject …`** → SR is
  down or the connector has not produced yet; the job waits by itself (`docker compose ps schema-registry`,
  `make cdc-status`). A running job does not need SR unless a new schema id arrives.
- **`spark` stays `Exited (137)` after `docker compose kill spark`** → Docker treats a kill as a manual stop and does
  not apply `unless-stopped`: `docker compose start spark`. It resumes from the checkpoints (no data loss; at most the
  in-flight batch is written twice, see "Delivery"). A crash inside the container (JVM OOM, exit 1/2) is restarted
  automatically.
- **Restart loop with exit code 2** and one line naming a variable → invalid setting in `.env` (`SPARK_*`); fix it,
  then `docker compose up -d spark`. Exit code 1 = a query failed (the log names the query and the exception).
- **`OOMKilled`** (`docker inspect -f '{{.State.OOMKilled}}' $(docker compose ps -q spark)`) → not expected (bounded
  heap/metaspace/direct memory and malloc arenas); report it with `docker stats --no-stream` output. A JVM heap OOM
  exits the container on purpose (`-XX:+ExitOnOutOfMemoryError`) and Docker restarts it.
- **After `RESET_DATA=true`** (simulator) the change log holds two key generations, exactly like the Kafka topics (see
  "`RESET_DATA` and Kafka"); compare with Postgres only from the generation start, and expect a burst of ~120
  `new_orders_cnt` in one window.
- **Build fails** with `sha256sum: WARNING: ... did NOT match` → a downloaded jar differs from `spark/jars.lock`; do not
  edit the hash (ADR 0004 upgrade path). The first build needs Docker Hub + Maven Central; later starts do not.
- `spark_data` is the named volume `mini-data-platform_spark_data`; Spark keeps no state in Kafka (no committed group
  offsets) or in Schema Registry.

## Reading data from MinIO
_To be completed in Task 5._

## How this project was built
See [docs/team.md](docs/team.md) (roles, RACI), `docs/specs/` (specifications), `docs/adr/` (decisions),
`docs/handovers/` (reviews and releases), and [docs/agent-log.md](docs/agent-log.md).
