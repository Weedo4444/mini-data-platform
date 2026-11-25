# Mini Data Platform

Simulated business process → PostgreSQL → Debezium → Kafka (+ Schema Registry) → Spark Structured Streaming
→ MinIO (Delta Lake), all in Docker. Built by a team of AI agents (Claude Code) following the data-team
roles and handovers from the course – see [docs/team.md](docs/team.md) and [docs/agent-log.md](docs/agent-log.md).

## Status
- [x] Task 1 – Python simulator → PostgreSQL
- [x] Task 2 – Debezium CDC (Kafka + Schema Registry introduced here, completed in Task 3) –
  [release report](docs/handovers/task-2-release.md)
- [ ] Task 3 – Kafka + Schema Registry + consumer
- [ ] Task 4 – Spark Structured Streaming
- [ ] Task 5 – MinIO + Delta Lake
- [ ] Task 6 – Automation & reliability

## Architecture
_To be completed by the agents (diagram + description)._

## Deploy from scratch
_Current scope: Task 1 (`postgres` + `simulator`) and Task 2 (`kafka`, `schema-registry`, `connect`, one-shot
`connect-init`). Later tasks extend this section; the full version comes in Task 6._

**Prerequisites**
- Docker Engine with the Compose v2 plugin (`docker compose version`), `make` (optional), ~3 GB free RAM for
  Tasks 1–2 (memory limits: kafka 1 GB, connect 1 GB, schema-registry 768 MB; the full stack later needs 6–8 GB).
- Internet access on the first build: `connect/Dockerfile` downloads 31 pinned jars (Confluent AVRO converter) from
  `packages.confluent.io` and Maven Central and checks each SHA-256 from `connect/jars.lock`.
- Your user can run Docker: on Fedora either add it to the `docker` group
  (`sudo usermod -aG docker $USER`, then log out and in) or prefix the commands with `sudo`.
- Fedora / SELinux: the bind mount `./data` uses the shared label `:z` in `docker-compose.yml` (Docker relabels
  the directory as `container_file_t` without a per-container MCS category, so several containers and parallel
  stacks can read it; the private `:Z` would let only the last container that mounted it read it), so no manual
  `chcon` is needed.
- Free host ports on `127.0.0.1`: `5432` Postgres, `9092` Kafka, `8081` Schema Registry, `8083` Kafka Connect
  (or set `POSTGRES_HOST_PORT`, `KAFKA_HOST_PORT`, `SCHEMA_REGISTRY_HOST_PORT`, `CONNECT_HOST_PORT` in `.env`).

**Steps**
```bash
git clone <repo-url> mini-data-platform && cd mini-data-platform
cp .env.example .env            # then edit .env and set your own POSTGRES_PASSWORD
docker compose up -d --build    # or: make up
docker compose ps               # every service "(healthy)"; connect-init "Exited (0)" once the connector is RUNNING
```
Start order (enforced by healthchecks + `depends_on`): postgres → simulator; kafka → schema-registry → connect
(healthy only after the AVRO converter is loaded) → connect-init (also waits for the simulator) registers the
Debezium connector `shop-postgres-cdc`. Measured in the release test: connector `RUNNING` ~35 s after
`down -v && up -d --build` on a warm build cache (the first build also downloads the images and 31 jars).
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
make test                                          # smoke test: PASS/FAIL per check, exit 0 only if all pass (waits SMOKE_MIN_STREAM_SEC, default 300 s)
```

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
| Smoke test | `make test` (`infra/smoke_test.sh`) |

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

**Read a topic** (decoded AVRO, from inside the Schema Registry container):
```bash
docker compose exec schema-registry kafka-avro-console-consumer --bootstrap-server kafka:29092 \
  --topic shop.public.orders --from-beginning --max-messages 5 \
  --property schema.registry.url=http://localhost:8081 --property print.key=true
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

## Reading data from MinIO
_To be completed in Task 5._

## How this project was built
See [docs/team.md](docs/team.md) (roles, RACI), `docs/specs/` (specifications), `docs/adr/` (decisions),
`docs/handovers/` (reviews and releases), and [docs/agent-log.md](docs/agent-log.md).
