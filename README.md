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
- [x] Task 5 – MinIO + Delta Lake – [release report](docs/handovers/task-5-release.md)
- [ ] Task 6 – Automation & reliability

## Architecture
_To be completed by the agents (diagram + description)._

## Deploy from scratch
_Current scope: Task 1 (`postgres` + `simulator`), Task 2 (`kafka`, `schema-registry`, `connect`, one-shot
`connect-init`), Task 3 (`consumer`), Task 4 (`spark`) and Task 5 (`minio`, one-shot `minio-init`, `gold`). The full
version comes in Task 6._

**Prerequisites**
- Docker Engine with the Compose v2 plugin (`docker compose version`, BuildKit = the default builder), `make`
  (optional), **6–8 GB free RAM** (memory limits: kafka 1 GB, connect 1 GB, schema-registry 768 MB, consumer 256 MB,
  spark 2 GB, gold 1.5 GB, minio 768 MB; the whole stack is designed to stay ≤ 6 GB at its peak, i.e. while a gold run
  is active – ADR 0005 section 7).
- Internet access on the first build: `connect/Dockerfile` downloads 31 pinned jars (Confluent AVRO converter) from
  `packages.confluent.io` and Maven Central and checks each SHA-256 from `connect/jars.lock`; `consumer/Dockerfile`
  installs two pinned wheels from PyPI (`confluent-kafka`, `fastavro`); `spark/Dockerfile` pulls the official
  `spark:3.5.9-scala2.12-java17-python3-ubuntu` image (~1.9 GB) and downloads 9 pinned jars (~300 MB: Kafka source,
  AVRO, Delta Lake 3.2.1, `hadoop-aws` + the AWS SDK bundle) from Maven Central, checking each SHA-256 from
  `spark/jars.lock`; `infra/minio/Dockerfile` **builds MinIO and `mc` from source** (official MinIO images can no longer
  be pulled, ADR 0005): it clones the two pinned release tags from GitHub, asserts their commit ids and downloads the
  Go modules from `proxy.golang.org` (~1–2 min). After the first build, restarts and clean starts need no internet.
- Your user can run Docker: on Fedora either add it to the `docker` group
  (`sudo usermod -aG docker $USER`, then log out and in) or prefix the commands with `sudo`.
- Fedora / SELinux: the bind mount `./data` uses the shared label `:z` in `docker-compose.yml` (Docker relabels
  the directory as `container_file_t` without a per-container MCS category, so several containers and parallel
  stacks can read it; the private `:Z` would let only the last container that mounted it read it), so no manual
  `chcon` is needed.
- Free host ports on `127.0.0.1`: `5432` Postgres, `9092` Kafka, `8081` Schema Registry, `8083` Kafka Connect,
  `4040` Spark UI, `9000` MinIO S3 API, `9001` MinIO console (or set `POSTGRES_HOST_PORT`, `KAFKA_HOST_PORT`,
  `SCHEMA_REGISTRY_HOST_PORT`, `CONNECT_HOST_PORT`, `SPARK_UI_HOST_PORT`, `MINIO_API_HOST_PORT`,
  `MINIO_CONSOLE_HOST_PORT` in `.env`).

**Steps**
```bash
git clone <repo-url> mini-data-platform && cd mini-data-platform
cp .env.example .env            # then edit .env: set your own POSTGRES_PASSWORD, MINIO_ROOT_PASSWORD, SPARK_S3_SECRET_KEY
docker compose up -d --build    # or: make up
docker compose ps -a            # every service "(healthy)"; connect-init and minio-init "Exited (0)"
```
An existing `.env` from Tasks 1–4 must get the Task 5 lines from `.env.example` (`MINIO_ROOT_USER`,
`MINIO_ROOT_PASSWORD`, `SPARK_S3_ACCESS_KEY`, `SPARK_S3_SECRET_KEY`; secrets ≥ 8 characters, the Spark key ≠ the root
user); otherwise compose stops with `required variable SPARK_S3_ACCESS_KEY is missing a value`. Upgrading a Task 4
stack: its Parquet volume is no longer used – `docker volume rm mini-data-platform_spark_data` (or `make reset`).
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
Task 5 adds: minio (healthy after a few seconds) → `minio-init` (creates the bucket `lake`, the policy `lake-rw` and the
Spark user, then exits 0) → `spark` and `gold` (both wait for `minio-init` to complete). The `spark` job creates the
empty bronze/silver Delta tables at start, then streams; the `gold` service runs its first batch right away (logged as
`skipped` while silver does not exist yet), retries after ≤ 60 s and then every 5 min.
Task 5 release (`down -v && up -d --build`, warm build cache, rebuilt spark image): `up` returned after 35 s; `minio-init`
Exited (0) at +18 s, all 9 long-running services healthy at +37 s, `connect-init` Exited (0) / connector `RUNNING` at +36 s;
first bronze + silver rows at +58 s; first gold run `skipped` at +22 s, first `gold run status=ok` with facts
(`fact_orders:130`) at +99 s (times after `down -v` returned) – see the [Task 5 release report](docs/handovers/task-5-release.md).
Compose refuses to start if `POSTGRES_USER`, `POSTGRES_PASSWORD`, `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`,
`SPARK_S3_ACCESS_KEY` or `SPARK_S3_SECRET_KEY` is missing (`required variable ... is missing`).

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
`T3-AC20`), the Task 4 checks `T4-`, the Task 5 checks `T5-`, because every spec numbers its criteria from AC1.
The `T5-` section **stops the simulator for a quiet window** (`SMOKE_QUIET_SEC`, default 60 s; it is always started
again, also on Ctrl-C) so that bronze, silver and gold can be compared with Kafka and Postgres exactly, and runs one gold
batch like `make gold`. For T5-AC21 the memory sampler must cover ≥ 3 gold runs (`SMOKE_GOLD_RUNS`): if fewer were
sampled, the test restarts the idle `gold` service (it runs once at start) until 3 are covered (~30–60 s each). It first
waits for the service's run after the quiet window (`SMOKE_GOLD_WAIT_SEC`, default `GOLD_RUN_TIMEOUT_SEC` + 30 s = 270 s)
and never restarts gold while a run may still be in progress: if that wait times out, T5-AC21 FAILs and says so. The lake
bucket follows `S3_BUCKET` (environment, then `.env`, default `lake`), as in the Makefile targets.
A full `make test` takes ~9–12 min on a stack that has streamed for ≥ 5 min (Task 5 release: 8.9–10.1 min over three runs).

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
| Query the lake (read-only) | ``make spark-sql Q='SELECT count(*) FROM delta.`s3a://lake/silver/orders`'`` (no `Q` = interactive shell) |
| Browse the lake | MinIO console <http://localhost:9001> (root login from `.env`), `make lake-ls`, `make lake-ls P=gold` |
| Watch / force the gold batch job | `make gold-logs`; `make gold` (one run now) |
| Reset the lake tables + checkpoints | `make spark-reset` (stops spark + gold; loses bronze history older than 7 days) |
| Compact / clean up the lake (manual) | `make lake-optimize` (OPTIMIZE bronze + silver, VACUUM all, 7-day retention) |
| Spark unit tests (offline) | `make spark-test` |
| Spark robustness test (Task 4 AC13 / Task 5 AC24, scratch topic + prefix) | `make test-ac13` (`infra/t4_ac13.sh`) |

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
- Data volumes: `pg_data` (Postgres), `kafka_data` (topics, Connect state, schemas), `minio_data` (the whole lake:
  Delta tables + Spark checkpoints), named `mini-data-platform_<name>`; they survive `down` and are removed only by
  `down -v`.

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
node"), image `mini-data-platform-spark:task5` = official `spark:3.5.9-scala2.12-java17-python3-ubuntu` + 9 checksummed
jars (`spark/jars.lock`). It reads the three CDC topics from `kafka:29092`, strips the 5-byte Confluent header, decodes
each message with the writer schema of its id from Schema Registry, unwraps the Debezium envelope, casts and enriches the
rows, and builds a 1-minute order-flow aggregate. Since Task 5 every output is a **Delta table in MinIO** (`s3a://lake`,
see [Reading data from MinIO](#reading-data-from-minio)), written exactly once per micro-batch:

| Query (= checkpoint dir) | Reads | Writes (under `s3a://lake/`) |
|---|---|---|
| `changes_customers` / `changes_products` / `changes_orders` | `shop.public.<table>` | `bronze/<table>` (one row per CDC event, append-only, partitioned by `ingest_date`), `bronze/quarantine/<table>` (only if a message was rejected), then a `MERGE` into `silver/<table>` (current state per key); `changes_orders` also prints a 5-row orders sample per batch |
| `order_flow_1m` | Delta stream of `bronze/orders` | `gold/agg_order_flow_1m` (one row per closed 1-minute window, final ≈ 2.5–3 min after the minute ends) + console |
| `order_flow_1m_console` | same | console only (live, still-open windows); persists nothing |

Checkpoints: `s3a://lake/_checkpoints/<query>` (one per query, in MinIO next to the tables), so they survive
`docker compose down` and are removed together with the tables by `down -v` or `make spark-reset`. The `spark` service
has no volume any more. Memory: `mem_limit 2g`, driver heap 768 MB (`SPARK_DRIVER_MEMORY`), metaspace cap 384 MB,
glibc `MALLOC_ARENA_MAX=2` (image). Note: the Spark image's Python is 3.10 (ADR 0004 exception to the 3.11 convention;
it applies to `spark/` only).

**Watch it.**
- `docker compose ps spark` → `(healthy)`. The healthcheck (`spark/app/healthcheck.py`) fails only when a query stops
  reporting progress for 60 s (hung driver); waiting for Schema Registry subjects counts as healthy.
- `make spark-logs`: one `start spark=3.5.9 topics=… lake_root=… checkpoint_root=… …` line, then per query and batch
  `progress query=<name> batch=<n> input=<n> written=<n> quarantined=<n> tombstones=<n> duration_ms=<n>`
  (`order_flow_1m`: `… windows=<n> watermark=<UTC> …`), plus the console order flow. Spark's own logging is at WARN
  (`spark/conf/log4j2.properties`); the log is rotated (10 MB × 3).
- Spark UI: <http://localhost:4040> → **Structured Streaming** tab (all queries, input rate, batch durations).

**Read the output.** See [Reading data from MinIO](#reading-data-from-minio) (`make spark-sql` on
``delta.`s3a://lake/...` ``, the MinIO console, `mc`, PySpark).

**Reset (`make spark-reset`).** Stops `spark` **and** `gold`, deletes `bronze/`, `silver/`, `gold/` and `_checkpoints/`
in the bucket (one-shot `mc` container; the bucket itself and other prefixes stay), starts both again; the job then
rebuilds bronze and silver from `earliest` and the next gold run rebuilds gold. **Bronze history older than Kafka's
7-day retention is lost.** Tables and checkpoints of **all** queries are always reset together (one unit, spec F9).
Needed after:
- any change of an output contract (columns, partitioning, MERGE rule), of `SPARK_WINDOW`/`SPARK_WATERMARK`, of the
  shuffle partitions, or of the topic of an existing table;
- a breaking upstream change (Task 2 E8: new NOT NULL column, rename, type change; a nullable column add needs nothing –
  Delta adds it via schema evolution), or Kafka wiped while the checkpoints were kept: the job stops with a
  `failOnDataLoss` error (offsets in the checkpoint no longer exist) and restart-loops until the reset;
- a Spark outage longer than Kafka's 7-day retention (same error).

**Spark runbook / troubleshooting**
- **Delivery.** Exactly once into bronze, silver and `gold/agg_order_flow_1m`: every Delta write of a micro-batch carries
  the query id + batch id (`txnAppId`/`txnVersion`), so a batch re-run after a hard kill (`kill -9`, OOM, power loss) is
  skipped by Delta instead of written twice – no `SELECT DISTINCT` needed any more. A graceful `docker compose stop spark`
  drains the running batches (up to 60 s).
- **`WARNING quarantine query=… count=<n> reasons=<code>=<n>`** → `n` messages could not become change rows (e.g.
  `magic_byte` = not Confluent AVRO, `avro_decode_error`, `cast_failed`, `unknown_schema_id`); the raw bytes and the
  reason are in `bronze/quarantine/<table>`, the job goes on. Find the cause with
  ``make spark-sql Q='SELECT quarantine_reason_code, count(*) FROM delta.`s3a://lake/bronze/quarantine/orders` GROUP BY 1'``.
- **`ERROR new schema id <id> for <subject>, restarting to rebuild the decoder`** → expected once per schema evolution:
  the job exits 1, Docker restarts it (~40–60 s) and it picks up the new schema. Nothing is skipped.
- **`WARNING schema registry unreachable (…), retry in <s> s`** / **`waiting for schema registry subject …`** → SR is
  down or the connector has not produced yet; the job waits by itself (`docker compose ps schema-registry`,
  `make cdc-status`). A running job does not need SR unless a new schema id arrives.
- **`spark` stays `Exited (137)` after `docker compose kill spark`** → Docker treats a kill as a manual stop and does
  not apply `unless-stopped`: `docker compose start spark`. It resumes from the checkpoints (no data loss, no
  duplicates, see "Delivery"). A crash inside the container (JVM OOM, exit 1/2) is restarted automatically.
- **Restart loop with exit code 2** and one line naming a variable → invalid setting in `.env` (`SPARK_*`); fix it,
  then `docker compose up -d spark`. Exit code 1 = a query failed (the log names the query and the exception).
- **`OOMKilled`** (`docker inspect -f '{{.State.OOMKilled}}' $(docker compose ps -q spark)`) → not expected (bounded
  heap/metaspace/direct memory and malloc arenas); report it with `docker stats --no-stream` output. A JVM heap OOM
  exits the container on purpose (`-XX:+ExitOnOutOfMemoryError`) and Docker restarts it.
- **After `RESET_DATA=true`** (simulator) bronze holds two key generations, exactly like the Kafka topics, and silver /
  gold keep stale rows – see [Known limitations](#known-limitations).
- **Build fails** with `sha256sum: WARNING: ... did NOT match` → a downloaded jar differs from `spark/jars.lock`; do not
  edit the hash (ADR 0004 upgrade path). The first build needs Docker Hub + Maven Central; later starts do not.
- **`spark` / `gold` do not start, `minio-init` is `Exited (1)` or `(2)`** → see the lake runbook below.
- **`java.nio.file.AccessDeniedException` / `403 Forbidden` from s3a** → the Spark key in `.env` differs from the one
  `minio-init` created, or the init job has not run since `.env` changed: `docker compose up -d minio-init spark gold`.
- Spark keeps no state in Kafka (no committed group offsets) or in Schema Registry; its state (checkpoints) is in MinIO.

### Lake on MinIO and the gold batch job (Task 5)
Decisions: [ADR 0005](docs/adr/0005-task-5-minio-delta-lake.md); table contracts, MERGE rule and log wording:
`## Data model` in [docs/specs/task-5.md](docs/specs/task-5.md).

**What runs.**

| Service | What it does | State |
|---|---|---|
| `minio` | S3 object store, **built from the pinned upstream source** (`infra/minio/Dockerfile`: server `RELEASE.2025-10-15T17-29-55Z`, client `RELEASE.2025-08-13T08-35-41Z`, commit ids asserted; local image `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z`). S3 API `127.0.0.1:9000`, console `127.0.0.1:9001`, non-root, `mem_limit 768m` | named volume `minio_data` |
| `minio-init` | one-shot, same image: bucket `lake`, policy `lake-rw` (read/write/list/delete on `lake` only), Spark user `SPARK_S3_ACCESS_KEY` with that policy; idempotent, exits 0 | – |
| `spark` | streaming job (above): bronze + silver + `gold/agg_order_flow_1m`, checkpoints in `lake/_checkpoints` | in MinIO |
| `gold` | batch job, same image as `spark`: a small Python scheduler (no JVM between runs) starts a fresh Spark run every `GOLD_INTERVAL_SEC` (default 300 s) that reads silver + bronze/orders by pinned version and **overwrites** the five gold star-schema tables; runs never overlap; `mem_limit 1536m` (≈ 1.1 GB during a run, ≈ 30 MB between runs) | in MinIO |

Spark and gold use only the scoped key (`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` in their env, read by s3a's
environment-variable credentials provider); the root login is used only by `minio-init`, the console and `make lake-ls`.
Neither appears in a Spark conf, the Spark UI or a log line.

**Watch it.**
- `docker compose ps -a minio minio-init gold` → `minio (healthy)`, `minio-init Exited (0)`, `gold (healthy)`.
- `make gold-logs` (`docker compose logs -f gold`): one line per run, e.g.
  `gold run status=ok started=2026-11-27T15:10:00Z tables=5 rows=dim_customer:61,dim_product:41,dim_date:1461,fact_orders:412,agg_daily_sales:58 version=… duration_ms=21000`;
  `status=skipped … reason=missing_source` (WARNING) right after a clean start or a reset, before silver exists – normal;
  `status=failed … error=<class>` (ERROR) – the next run retries by itself.
- `make spark-logs`: per batch also `silver query=changes_<t> batch=<n> source_rows=<n> inserted=<n> updated=<n> deleted=<n> …`.
- The `gold` healthcheck turns unhealthy only when no run finished `ok`/`skipped` for 2 intervals + 60 s (≈ 11 min).

**Runbook.**
- **Force a gold run now:** `make gold` – stops the `gold` service, runs one batch as a one-shot container, always
  starts the service again; exit code 0 = ok or skipped (see the WARNING line), 1 = failed. Never run the gold job next
  to the running service (two writers on one Delta table can silently lose a commit, ADR 0005 section 4). If the
  service was in the middle of a run, the stop interrupts it and its log shows `gold run status=failed …`. This is
  harmless, because every table stays at its last committed version (some tables may already be one run newer than
  others) and the one-shot run rewrites all five.
- **Change the gold interval:** `GOLD_INTERVAL_SEC=600` (and optionally `GOLD_RUN_TIMEOUT_SEC` < interval) in `.env`,
  then `docker compose up -d gold`.
- **Restart MinIO:** `docker compose restart minio` – the data stays on `minio_data`; the streaming job retries or
  restarts once and resumes from its checkpoints; a gold run that overlapped the outage logs `status=failed`, the next
  one succeeds.
- **`minio-init` failed** (`docker compose ps -a minio-init` → `Exited (1)`/`(2)`; `spark` and `gold` then do not start):
  `docker compose logs minio-init`. Exit 2 names a variable (missing, secret < 8 characters, Spark key = root user,
  invalid bucket name): fix `.env`, then `docker compose up -d`. Exit 1: MinIO not reachable/ready – check
  `docker compose ps minio`, then `docker compose up -d` (the init job is idempotent; re-running it is always safe).
- **Rotate the Spark key:** change `SPARK_S3_SECRET_KEY` (and/or `SPARK_S3_ACCESS_KEY`) in `.env`, then
  `docker compose up -d minio-init spark gold` (init re-sets the secret; the jobs are recreated with the new env). A new
  access key leaves the old user in MinIO; remove it with `docker compose run --rm --no-deps -T --entrypoint mc-local
  minio-init admin user rm local <old key>`. The root password is set when the volume is first initialised – changing
  `MINIO_ROOT_PASSWORD` later needs MinIO's own procedure (or a clean start).
- **Maintenance (manual, no schedule):** `make lake-optimize` stops `spark` + `gold`, compacts bronze and silver
  (`OPTIMIZE`), removes files older than the default 7-day retention from every table (`VACUUM`), starts both again
  (≈ 1–3 min). Run it after about a week of uptime or when queries / job starts get slow (10-s micro-batches create
  ~8 600 small files per table per day). Afterwards bronze history shows an `OPTIMIZE` commit; time travel to versions
  older than 7 days no longer works.
- **Reset the lake:** `make spark-reset` (see the Spark reset above).
- **Logs:** `docker compose logs minio minio-init gold spark` (json-file, rotated 10 MB × 3 per container).

## Reading data from MinIO
The lake is the bucket **`lake`** in MinIO. Every table is a **Delta Lake** table: a directory of Parquet data files
(`part-*.snappy.parquet`) **plus** a transaction log `_delta_log/` (one JSON commit per write, `000…0.json`,
`000…1.json`, …, a Parquet checkpoint every 10 commits). Only the log says which data files make up the current table
version.

> **Never read the `part-*.parquet` files directly** (pandas, DuckDB `read_parquet`, a downloaded file): a directory
> also holds files that are no longer part of the table (replaced by a silver `MERGE`, a gold overwrite or `OPTIMIZE`,
> kept until `VACUUM` for time travel) and possibly files of a crashed write that was never committed. A plain Parquet
> reader would show deleted, duplicated or old rows. Use a Delta-aware reader: Spark (below) or `deltalake`.

**Table catalogue** (all under `s3a://lake/`; columns and types: `## Data model` in `docs/specs/task-5.md`)

| Table | Layer | Grain (one row per …) | Key | Partitioned by | Written by | Meaning |
|---|---|---|---|---|---|---|
| `bronze/customers`, `bronze/products`, `bronze/orders` | bronze | CDC event (Kafka message) | `kafka_topic`, `kafka_partition`, `kafka_offset` | `ingest_date` | streaming job (`changes_<t>`), append-only | raw change log: typed columns + `cdc_op` (`r`/`c`/`u`/`d`), `before`/`after`, `cdc_source`, Kafka coordinates; `delta.appendOnly=true` |
| `bronze/quarantine/<t>` | bronze | rejected message | `kafka_topic`, `kafka_partition`, `kafka_offset` | `ingest_date` | streaming job, append-only; exists only after the first rejected message | raw bytes + reason code |
| `silver/customers` | silver | current customer in Postgres | `customer_id` | – | streaming job, `MERGE` per batch | current state (SCD1, deletes applied), `country` upper-cased; contains PII (internal) |
| `silver/products` | silver | current product | `product_id` | – | streaming job, `MERGE` | current state |
| `silver/orders` | silver | current order (purged orders removed) | `order_id` | – | streaming job, `MERGE` | current state + `order_date`, `is_final_status` |
| | | | | | | *Known, accepted transient (spec L5):* a Connect re-send that replays `u(L1)` of an order **after** its purge `d(L2)` was applied in an earlier batch re-inserts the order; the re-sent `d(L2)` that always follows deletes it again one micro-batch later (stale for ≤ one trigger) |
| `gold/dim_customer` | gold | customer + 1 unknown member (`-1`) | `customer_key` | – | gold batch job, overwrite per run | masked: `customer_name` = initials (not unique), no email; `city`, `country`, `is_active`, `signup_date` |
| `gold/dim_product` | gold | product + 1 unknown member (`-1`) | `product_key` | – | gold batch job | `sku`, `product_name`, `category`, `list_price`, `weight_kg`, `is_available` |
| `gold/dim_date` | gold | calendar day (UTC), 2024-01-01 … 2027-12-31 | `date_key` (int `yyyyMMdd`) | – | gold batch job | `calendar_date`, year/quarter/month/day, ISO `day_of_week`, `is_weekend` |
| `gold/fact_orders` | gold | order ever created (purged included) | `order_id` | – | gold batch job | accumulating snapshot: FKs `customer_key`, `product_key`, `order_date_key`; `status`, `is_cancelled`, `is_purged`, amounts, `revenue_amount` (0 if cancelled) |
| `gold/agg_daily_sales` | gold | order day with ≥ 1 order | `order_date_key` | – | gold batch job | `orders_cnt`, `cancelled_cnt`, `cancellation_rate` (decimal 5,4), `revenue_amount` |
| `gold/agg_order_flow_1m` | gold | closed 1-minute window | `window_start` | – | **streaming** job (`order_flow_1m`), append | new orders / amount, status transitions, purges, events per minute |

Checkpoints of the streaming queries are in `lake/_checkpoints/<query>/` – not tables, do not touch them.
Gold lags silver by up to one gold interval (~5 min); bronze and silver are ≤ 30 s behind Postgres.

**1. MinIO console** – <http://localhost:9001>, log in with `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env`.
**Object Browser** → `lake` → e.g. `silver/orders/`: `_delta_log/` (the commits; click a `.json` to preview what a
write added/removed) and the `part-….snappy.parquet` data files; `bronze/orders/` has one `ingest_date=YYYY-MM-DD/`
folder per day. Files can be downloaded, but see the warning above. (This MinIO release's console is an object browser
only; users and policies are managed by `minio-init` / `mc admin`.)

**2. `mc` (MinIO client), no install on the host** – runs in a one-shot container of the MinIO image with the root login
from `.env` (`MC` helper; `make lake-ls` wraps it):
```bash
make lake-ls                         # tree of the bucket: layers, tables and one level below them (mc tree --depth 2)
make lake-ls P=silver/orders/_delta_log
MC() { docker compose run --rm --no-deps -T --entrypoint mc-local minio-init "$@"; }   # any mc command:
MC ls local/lake/gold/
MC du --depth 2 local/lake           # size and object count per layer, e.g. "1.2MiB  840 objects  lake/silver"
```
Example output (`make lake-ls`, abridged):
```
local/lake
├─ _checkpoints
│  ├─ changes_customers
│  ├─ …
│  └─ order_flow_1m_console
├─ bronze
│  ├─ customers
│  ├─ orders
│  └─ products
├─ gold
│  ├─ agg_daily_sales
│  ├─ …
│  └─ fact_orders
└─ silver
   ├─ customers
   ├─ orders
   └─ products
```
`MC ls local/lake/gold/` prints one line per table, e.g. `[2026-11-27 15:20:00 UTC]     0B fact_orders/`.

**3. Spark SQL (one-shot, read-only)** – `make spark-sql` starts a throwaway container of the Spark image (`local[1]`,
512 MB, UI off, UTC) with the Delta extensions and the s3a settings already configured – never `exec` into the running
job. Tables are addressed by path, ``delta.`s3a://lake/<layer>/<table>` ``; single quotes keep the backticks away from
the shell. **Read-only by convention**: `SELECT`, `DESCRIBE`, `DESCRIBE HISTORY` and time travel only – an
`INSERT`/`UPDATE`/`DELETE` here while the jobs run would be a second writer and can lose a commit.
```bash
# current state, straight from silver
make spark-sql Q='SELECT status, count(*), sum(total_amount) FROM delta.`s3a://lake/silver/orders` GROUP BY 1 ORDER BY 1'
# KPIs from gold
make spark-sql Q='SELECT order_date_key, orders_cnt, cancelled_cnt, cancellation_rate, revenue_amount
                  FROM delta.`s3a://lake/gold/agg_daily_sales` ORDER BY order_date_key DESC LIMIT 5'
# star-schema join: revenue per country and category
make spark-sql Q='SELECT c.country, p.category, sum(f.revenue_amount) AS revenue
                  FROM delta.`s3a://lake/gold/fact_orders` f
                  JOIN delta.`s3a://lake/gold/dim_customer` c ON f.customer_key = c.customer_key
                  JOIN delta.`s3a://lake/gold/dim_product` p ON f.product_key = p.product_key
                  GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 5'
# the Delta log: one row per commit (version, timestamp, operation, …)
make spark-sql Q='DESCRIBE HISTORY delta.`s3a://lake/silver/orders` LIMIT 5'
# time travel: the table as of an older version (versions: DESCRIBE HISTORY; also TIMESTAMP AS OF "2026-11-27 15:00:00")
make spark-sql Q='SELECT count(*) FROM delta.`s3a://lake/gold/fact_orders` VERSION AS OF 0'
make spark-sql Q='DESCRIBE DETAIL delta.`s3a://lake/bronze/orders`'     # format, location, partitionColumns, numFiles
make spark-sql                       # interactive spark-sql> shell, same settings
```
Example output (tab-separated rows; your numbers differ):
```
$ make spark-sql Q='SELECT order_date_key, orders_cnt, cancelled_cnt, cancellation_rate, revenue_amount FROM delta.`s3a://lake/gold/agg_daily_sales` ORDER BY order_date_key DESC LIMIT 2'
20261127	214	31	0.1449	41237.85
20261126	12	2	0.1667	2310.40
$ make spark-sql Q='DESCRIBE HISTORY delta.`s3a://lake/silver/orders` LIMIT 2'
1532	2026-11-27 15:21:40	NULL	NULL	MERGE	{"predicate":"[…]","matchedPredicates":…}	…
1531	2026-11-27 15:21:30	NULL	NULL	MERGE	…
```
`DESCRIBE HISTORY` cannot be used as a subquery in Spark 3.5 (`SELECT … FROM (DESCRIBE HISTORY …)` is a syntax error);
filter its output in the shell instead, e.g. `… | cut -f1,2,5`. A `[DELTA_MISSING_DELTA_TABLE]` / `[PATH_NOT_FOUND]`
error for `bronze/quarantine/<t>` means nothing was quarantined yet; for `gold/*` right after a clean start it means
the first gold run has not finished yet.

**4. PySpark (one-shot)** – the same image and settings from Python; `from delta.tables import DeltaTable` works (the
Delta Python API ships inside the baked jar). Non-interactive (prints and exits):
```bash
docker compose run --rm --no-deps -T -e SPARK_DRIVER_MEMORY=512m spark python3 - <<'EOF'
from pyspark.sql import SparkSession
from delta.tables import DeltaTable
spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
spark.read.format("delta").load("s3a://lake/gold/agg_daily_sales").orderBy("order_date_key", ascending=False).show(3)
DeltaTable.forPath(spark, "s3a://lake/silver/orders").history(3).select("version", "timestamp", "operation").show(truncate=False)
EOF
```
Interactive shell (needs a terminal, so no `-T`; `spark` is predefined there):
```bash
docker compose run --rm --no-deps -e SPARK_DRIVER_MEMORY=512m spark /opt/spark/bin/pyspark --master 'local[1]' --conf spark.ui.enabled=false
>>> spark.read.format("delta").load("s3a://lake/silver/customers").count()
>>> spark.read.format("delta").option("versionAsOf", 0).load("s3a://lake/gold/fact_orders").count()
```

**5. Optional: Python `deltalake` from the host** (delta-rs, no Spark; tested once per release, not in `make test`).
Needs Python ≥ 3.11 on the host; it connects to `localhost:9000` with the scoped Spark key. Query through
`QueryBuilder` (SQL): in `deltalake` 1.6.x the `to_pyarrow_*` read paths print the right result but then abort when the
interpreter exits (exit 134, ADR 0005 probe D13).
```bash
python3 -m venv .venv-lake && .venv-lake/bin/pip install "deltalake==1.6.6"
export SPARK_S3_ACCESS_KEY="$(sed -n 's/^SPARK_S3_ACCESS_KEY=//p' .env)" SPARK_S3_SECRET_KEY="$(sed -n 's/^SPARK_S3_SECRET_KEY=//p' .env)"
.venv-lake/bin/python3 - <<'EOF'
import os
from deltalake import DeltaTable, QueryBuilder
opts = {"AWS_ENDPOINT_URL": "http://localhost:9000", "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": os.environ["SPARK_S3_ACCESS_KEY"], "AWS_SECRET_ACCESS_KEY": os.environ["SPARK_S3_SECRET_KEY"]}
dt = DeltaTable("s3://lake/gold/agg_daily_sales", storage_options=opts)
print("version", dt.version())
print(QueryBuilder().register("daily", dt).execute(
    "SELECT order_date_key, orders_cnt, revenue_amount FROM daily ORDER BY order_date_key DESC LIMIT 3").read_all())
EOF
```
Example output (abridged; your numbers differ):
```
version 57
arro3.core.Table
+----------------+------------+-------------------+
| order_date_key | orders_cnt | revenue_amount    |
| Int32          | Int64      | Decimal128(20, 2) |
+----------------+------------+-------------------+
| 20261127       | 214        | 41237.85          |
| …              | …          | …                 |
+----------------+------------+-------------------+
```
(`s3://` is delta-rs' scheme for the same bucket; with another `MINIO_API_HOST_PORT` change the endpoint.)

## Known limitations
- **`RESET_DATA=true` breaks the lake's reconciliation with Postgres.** The simulator drops and re-seeds the three
  tables without emitting CDC deletes, and the identity keys restart (customers 1–60, products 1–40, orders from 1001).
  Bronze then holds two key generations, and **silver and gold keep stale rows of the previous generation** (keys that
  are not reused, purged orders of the old generation in `fact_orders`), so they no longer equal Postgres.
  `make spark-reset` does **not** fix this while Kafka (7-day retention) still holds the old generation – the stream
  re-reads it. The supported way back to a consistent lake is the clean-start procedure below.
- **Clean-start procedure** (the only full reset; wipes Postgres, Kafka topics + Connect state + schemas, MinIO with
  every Delta table and every checkpoint – everything is rebuilt from the seed CSVs in `data/`):
  ```bash
  docker compose down -v && docker compose up -d --build     # = make clean-start
  docker compose ps -a                                       # wait until every service is (healthy), *-init Exited (0)
  ```
  Expected (spec N3; measured values in the Task 5 release report): all services healthy ≈ 1 min after `up` on a warm
  build cache (the first build adds the image pulls, the jar downloads and the MinIO source build); first bronze rows
  ≤ 5 min, silver = Postgres ≤ 7 min, first gold run with facts ≤ 12 min. No manual step. Measured at the Task 5
  release: all healthy +37 s, first bronze/silver rows +58 s, first gold `status=ok` with facts +99 s after `down -v`.
- **Gold lags silver** by up to one gold interval (`GOLD_INTERVAL_SEC`, default 5 min, plus the run time ≈ 20–60 s).
  `make gold` refreshes it on demand.
- **`make spark-reset` loses bronze history older than Kafka's retention (7 days):** the stream rebuilds bronze from
  what Kafka still has. Rebuilding silver/gold from bronze without Kafka is not implemented.
- **One writer per Delta table.** Delta 3.2 on S3/MinIO is safe only with a single writer per table at a time; the
  Makefile targets respect it (`make gold`, `make lake-optimize`, `make spark-reset` stop the writers first). Do not
  write to the lake tables from ad-hoc Spark sessions while the jobs run.
- **No automatic table maintenance** (small files, growing `_delta_log`): run `make lake-optimize` by hand.
- **MinIO is archived upstream** (the community edition went source-only in Oct 2025, the repositories are read-only):
  the pinned release gets no further security fixes. Accepted for a single-user demo (loopback-only ports, synthetic
  data, scoped Spark key); the build needs GitHub and `proxy.golang.org`.

## How this project was built
See [docs/team.md](docs/team.md) (roles, RACI), `docs/specs/` (specifications), `docs/adr/` (decisions),
`docs/handovers/` (reviews and releases), and [docs/agent-log.md](docs/agent-log.md).
