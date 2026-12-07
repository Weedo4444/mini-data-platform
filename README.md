# Mini Data Platform

Simulated business process → PostgreSQL → Debezium → Kafka (+ Schema Registry) → Spark Structured Streaming
→ MinIO (Delta Lake) → Streamlit dashboard, all in Docker. Built by a team of AI agents (Claude Code) following the data-team
roles and handovers from the course – see [docs/team.md](docs/team.md) and [docs/agent-log.md](docs/agent-log.md).

## Status
- [x] Task 1 – Python simulator → PostgreSQL
- [x] Task 2 – Debezium CDC (Kafka + Schema Registry introduced here) –
  [release report](docs/handovers/task-2-release.md)
- [x] Task 3 – Kafka + Schema Registry + consumer – [release report](docs/handovers/task-3-release.md)
- [x] Task 4 – Spark Structured Streaming – [release report](docs/handovers/task-4-release.md)
- [x] Task 5 – MinIO + Delta Lake – [release report](docs/handovers/task-5-release.md)
- [x] Task 6 – Automation & reliability – [release report](docs/handovers/task-6-release.md)
- [x] Task 7 – Dashboard (Streamlit on gold, read-only key) – see [Dashboard](#dashboard),
  [release report](docs/handovers/task-7-release.md). Pending: Head of Data browser check (T7-AC10), UAT sign-off
  (T7-AC20), the Docker-daemon-restart step of T7-AC17, and CI on the PR

## Architecture

```
                    ┌──────────────┐  INSERT / UPDATE / DELETE   ┌───────────────────────────┐
 data/*.csv ──────▶ │  simulator   │ ──────────────────────────▶ │ postgres (wal_level=      │
 (seed, 3 tables)   └──────────────┘                             │ logical, pg_data)         │
                                                                 └─────────────┬─────────────┘
                                                logical replication (pgoutput) │
                    ┌──────────────┐   PUT config (one-shot)   ┌───────────────▼─────────────┐
                    │ connect-init │ ────────────────────────▶ │ connect = Debezium 2.7 +    │
                    └──────────────┘                           │ Confluent AVRO converter    │
                    ┌──────────────┐   restart FAILED task     │ (Kafka Connect)             │
                    │ cdc-watchdog │ ────────────────────────▶ └───────────────┬─────────────┘
                    └──────────────┘                                           │ AVRO (Confluent wire format)
                                                                               ▼
       ┌─────────────────┐                        ┌──────────────────────────────────┐
       │ schema-registry │ ◀─────────────────────▶│ kafka (KRaft, single node,       │
       │ (_schemas topic)│   schemas / ids        │ volume kafka_data)               │
       └─────────────────┘                        └───┬──────────────────────────────┘
       ┌──────────────┐ decode + print ◀──────────────┤ shop.public.{customers,products,orders}
       │   consumer   │                               │
       └──────────────┘                               ▼
   ┌──────────────┐ bucket, policy,  ┌──────────────────────────────────┐
   │  minio-init  │ Spark user       │ spark (Structured Streaming):    │
   └──────┬───────┘                  │ strip 5-byte header, from_avro,  │
          ▼                          │ unwrap envelope, cast, enrich    │
   ┌──────────────────────────────┐  └────────────────┬─────────────────┘
   │ minio (S3, minio_data)       │ ◀─────────────────┘ Delta: bronze/<t> (append), silver/<t> (MERGE),
   │ bucket lake:                 │                     gold/agg_order_flow_1m, _checkpoints/<query>
   │  bronze/ silver/ gold/       │ ◀─────────────────┐
   │  _checkpoints/               │                   │ every 5 min: silver + bronze/orders →
   └──────────────────────────────┘            ┌──────┴───────┐ gold star schema (dim_customer, dim_product,
                                               │     gold     │ dim_date, fact_orders, agg_daily_sales)
                                               └──────────────┘
   ┌──────────────────────────┐  reads gold/ only (delta-rs, read-only key, policy lake-gold-ro),
   │ dashboard (Streamlit)    │ ◀── minio   every 30 s while a page is open; KPIs, charts, freshness
   │ http://localhost:8501    │
   └──────────────────────────┘
```

All 13 services run in one compose project (`name: mini-data-platform`) on one user-defined network `platform`.
Containers talk to each other by service name (`postgres:5432`, `kafka:29092`, `schema-registry:8081`,
`connect:8083`, `minio:9000`); the host reaches the published ports on `127.0.0.1` only. Decisions per task:
[ADR 0001](docs/adr/0001-task-1-source-db-and-simulator.md) … [ADR 0007](docs/adr/0007-task-7-dashboard.md).

**Service inventory** (derived from `docker compose config`; every service: `json-file` logs `10m × 3`, network
`platform`, no CPU limit; long-running services `restart: unless-stopped` + healthcheck, one-shots `on-failure:3`):

| Service | Image:tag | Purpose | Host port (127.0.0.1) | Storage | `depends_on` | `mem_limit` |
|---|---|---|---|---|---|---|
| `postgres` | `postgres:16.16-trixie` | source database, `wal_level=logical` | 5432 | volume `pg_data` | – | 512m |
| `simulator` | `mini-data-platform-simulator:1.0.0` (built from `simulator/`) | loads the seed CSVs, then simulates orders (INSERT / UPDATE / DELETE) | – | bind `./data:/data:ro,z` | postgres healthy | 128m |
| `kafka` | `apache/kafka:3.7.2` | single-node KRaft broker; listeners `kafka:29092` (containers), `localhost:9092` (host) | 9092 | volume `kafka_data`; tmpfs over the image's 2 other VOLUMEs | – | 1g |
| `schema-registry` | `confluentinc/cp-schema-registry:7.7.13` | AVRO schemas (topic `_schemas`) | 8081 | tmpfs over the image VOLUME | kafka healthy | 768m |
| `connect` | `mini-data-platform-connect:1.0.0` (built from `connect/`) | Kafka Connect + Debezium Postgres connector + Confluent AVRO converter | 8083 | tmpfs `/kafka/{config,data,logs}`; state in `_connect-*` topics | kafka, schema-registry, postgres healthy | 1g |
| `connect-init` | `curlimages/curl:8.23.0` | one-shot: registers `shop-postgres-cdc` (idempotent PUT), exits 0 | – | bind `./connect:/connect:ro,z` | connect, simulator healthy | 64m |
| `cdc-watchdog` | `curlimages/curl:8.23.0` | restarts a FAILED connector/task when Postgres is reachable; gives up loudly after 6 attempts | – | bind `./connect:/connect:ro,z` | connect healthy | 32m |
| `consumer` | `mini-data-platform-consumer:1.0.0` (built from `consumer/`) | prints the decoded CDC events | – | – | kafka, schema-registry healthy | 256m |
| `minio` | `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` (built from pinned source, `infra/minio/`) | S3 object store for the Delta lake | 9000 (S3), 9001 (console) | volume `minio_data` | – | 768m |
| `minio-init` | `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` | one-shot: bucket `lake`, policy `lake-rw` + Spark user, policy `lake-gold-ro` + dashboard user, exits 0 | – | tmpfs `/tmp` | minio healthy | 256m |
| `spark` | `mini-data-platform-spark:1.0.0` (built from `spark/`) | streaming job: bronze, silver, `gold/agg_order_flow_1m` | 4040 (Spark UI) | – (checkpoints in MinIO) | kafka, schema-registry, minio healthy; minio-init completed | 2g |
| `gold` | `mini-data-platform-spark:1.0.0` (same image as `spark`) | periodic batch job: gold star schema | – | – | minio healthy; minio-init completed | 1536m |
| `dashboard` | `mini-data-platform-dashboard:1.1.0` (built from `dashboard/`) | Streamlit page on the gold layer (read-only key) | 8501 | – (stateless; `read_only`, tmpfs `/tmp`) | minio healthy; minio-init completed | 512m |

Named volumes: `pg_data`, `kafka_data`, `minio_data` (Docker names them `mini-data-platform_<name>`). Every other
path an image declares as `VOLUME` is covered by a tmpfs, so `down` + `up` never leaves anonymous volumes behind.
Project images carry the platform release tag (semver: patch = fix without a contract change, minor = new feature,
major = needs `make spark-reset` / `make clean-start`): `1.0.0` for the Task 6 images, `1.1.0` for the dashboard (Task 7,
a new feature); images whose content did not change keep their tag. MinIO keeps its upstream release tag (its image is
rebuilt in Task 7 because `minio-init.sh` changed; the server binary is the same).

## Deploy from scratch

**Prerequisites** (ADR 0006 section 10)

| Item | Requirement |
|---|---|
| OS / CPU | Linux x86_64 (tested on Fedora; other platforms untested) |
| Docker Engine | **≥ 25.0** (`healthcheck.start_interval`); tested with 29.10.1 (full stack) and 28.0.4 (CI) |
| Docker Compose plugin | **≥ v2.24.1** (`docker compose version`); tested with v5.8.0 and 2.38.2 (CI) |
| RAM | 8 GB host minimum (the stack peaks at ≈ 5.5 GiB while a gold run is active) |
| Disk | **≥ 25 GB free** before the first build (images, build cache, volumes) |
| Host tools | `bash`, GNU `make`, `git`, `curl`, `python3` ≥ 3.9 (stdlib only: `make env`, `make check`, `make status`, `make test`), coreutils. **Not** needed on the host: `jq`, `psql`, `mc`, Kafka tools, Python packages |
| Docker service | starts at boot: `sudo systemctl enable --now docker` (after a reboot the stack then comes back by itself) |
| Docker access | your user is in the `docker` group (`sudo usermod -aG docker $USER`, then log out and in) or prefix every command with `sudo` |
| File permissions | clone with the default umask `022`: the containers run as non-root users and must read `data/` and `connect/` (a clone made under `umask 077` fails with `PermissionError`; fix: `chmod -R a+rX data connect`) |
| SELinux (Fedora) | nothing to do: the bind mounts use the shared label `:z` |
| Internet on the first build | Docker Hub, quay.io, Maven Central, packages.confluent.io, PyPI, GitHub, proxy.golang.org (the jars are SHA-256 checked, MinIO and `mc` are built from pinned source). Later starts need no internet |
| Free host ports on `127.0.0.1` | 5432 Postgres, 9092 Kafka, 8081 Schema Registry, 8083 Kafka Connect, 4040 Spark UI, 9000 MinIO S3 API, 9001 MinIO console, 8501 dashboard (or set `POSTGRES_HOST_PORT`, `KAFKA_HOST_PORT`, `SCHEMA_REGISTRY_HOST_PORT`, `CONNECT_HOST_PORT`, `SPARK_UI_HOST_PORT`, `MINIO_API_HOST_PORT`, `MINIO_CONSOLE_HOST_PORT`, `DASHBOARD_HOST_PORT` in `.env`) |

The project name is fixed (`mini-data-platform`): a second clone on the same host uses the **same** containers and
volumes. To test a fresh clone next to an existing stack, stop the old one first (`make down`, or `make reset` to wipe it).

**Steps**
```bash
git clone <repo-url> mini-data-platform && cd mini-data-platform
make env                 # creates .env (mode 600) with 7 random values (passwords, MinIO access keys); prints key names only
docker compose up -d     # builds the 6 project images on first use, then starts everything (or: make up)
docker compose ps -a     # wait: every service "(healthy)", connect-init and minio-init "Exited (0)"
make status              # one-screen overview; exit 0 = all OK (else the last line names what is not OK yet)
make test                # optional, ~10-13 min: end-to-end smoke test, run after >= 5 min of streaming
# then open the dashboard: http://localhost:8501 (numbers appear after the first gold run, ~2 min after the start)
```
`make env` never overwrites an existing `.env` and never changes one of its lines. If all generated keys are present
it prints `make env: .env exists, kept unchanged`; if some are missing (e.g. the dashboard keys after a `git pull`) it
**appends** them with random values and prints `make env: .env exists, appended: <KEY> …` (names only). Plus a WARNING
per key that still has the `.env.example` placeholder. To edit settings by hand instead: `cp .env.example .env` and set
your own values (passwords ≥ 8 characters, `SPARK_S3_ACCESS_KEY`, `DASHBOARD_S3_ACCESS_KEY` and `MINIO_ROOT_USER` all
different, alphanumerics recommended).
Without `.env`, `docker compose up -d` stops before creating anything:
`required variable POSTGRES_USER is missing a value: set POSTGRES_USER in .env - run make env`.

What happens without any further command (start order enforced by healthchecks + `depends_on`): postgres → simulator
(loads the seed: 60 customers, 40 products, 120 orders, then simulates) ; kafka → schema-registry → connect (healthy
only after the AVRO converter is loaded) → connect-init registers the Debezium connector `shop-postgres-cdc` (snapshot,
then streaming) and `cdc-watchdog` starts watching it; minio → minio-init (bucket `lake`, policy, Spark user) →
`spark` (waits for the Schema Registry subjects, creates the bronze/silver Delta tables, streams) and `gold` (first run
`skipped` until silver exists, retries after ≤ 60 s, then every 5 min); `consumer` prints the decoded events;
`dashboard` starts after `minio-init` (its read-only key exists then) and shows "waiting for the first gold run" until
gold is written.

**Expected timings**

Measured in the Task 6 release (`docs/handovers/task-6-release.md`, AC3) on one host (Fedora, 31 GiB RAM, fast
network). Times count from the `up` command.

| Phase | Warm (`make clean-start`, images built) | Fresh clone, no project images (`docker compose up -d`) |
|---|---|---|
| Image build | – | 66 s for all 5 images without any build cache (`docker compose build --no-cache`), ≈ 600 MB downloaded; the pulls of the base images (≈ 10.5 GB on disk: Schema Registry 4.7 GB, Debezium Connect 2.2 GB, Spark 1.9 GB, Postgres, Kafka, Go, Python) come on top on a really new machine |
| `up` → all services healthy, inits `Exited (0)` | +33 s | +35 s (`up` itself returned at +29 s) |
| connector `RUNNING` | ≤ +33 s (`connect-init` exits 0 only after `RUNNING`) | +31 s |
| first bronze + silver rows | +48 s | +51 s |
| first `gold run status=ok` with facts | +94 s | +97 s |

Task 7 release (`make clean-start`, 13 services, `docs/handovers/task-7-release.md`): all healthy, inits `Exited (0)`
at +46 s; `dashboard` healthy 2.6 s after `minio-init` exited; first `gold run status=ok` at +102 s; numbers on an open
dashboard page at +129 s (next 30-s refresh).

Disk after the first build: the 5 project images ≈ 5.3 GB (spark 2.4 GB, connect 2.2 GB; they share base layers with
their base images), build cache several GB (`docker builder prune` frees it), volumes ≈ 60 MB real after 20 min (growth: see [Operations](#operations)).

**Verify**: `make status` (read-only, ≈ 5–30 s; one line per service, connector and lake layer), then `make test`
(smoke test: PASS/FAIL per check, exit 0 only if all pass). Unit tests need no running stack: `make unit-test`.

**Stop / start / reset**

| What | Command | Data |
|---|---|---|
| Stop | `make down` (`docker compose down`) | kept (named volumes) |
| Start again | `docker compose up -d` (or `make up`, which also rebuilds changed images) | kept |
| Wipe everything and start from the seed | `make clean-start` (`docker compose down -v && docker compose up -d --build`) | **all deleted** |
| Wipe only | `make reset` (`docker compose down -v`) | **all deleted** |
| Rebuild only the lake from Kafka | `make spark-reset` | lake tables + checkpoints deleted; bronze older than 7 days lost |

**Check that it works**
```bash
docker compose logs simulator | grep -i loaded     # loaded 60 / 40 / 120 rows into customers / products / orders
make psql                                          # interactive psql inside the container
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SHOW wal_level"'   # logical
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT max(order_id) FROM orders"'  # grows over time
docker compose logs connect-init | tail -4         # "HTTP 201 (created)" (later runs: "PUT skipped") ... "are RUNNING"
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
`T3-AC20`), the Task 4 checks `T4-`, the Task 5 checks `T5-`, the Task 7 checks `T7-`, because every spec numbers its
criteria from AC1. The `T7-` section runs the dashboard probe inside the Task 5 quiet window (no extra stop) and
compares every KPI with Spark SQL on the same gold versions (T7-AC7); it adds about 17–20 s (limit 90 s).
The `T5-` section **stops the simulator for a quiet window** (`SMOKE_QUIET_SEC`, default 60 s; it is always started
again, also on Ctrl-C) so that bronze, silver and gold can be compared with Kafka and Postgres exactly, and runs one gold
batch like `make gold`. For T5-AC21 the memory sampler must cover ≥ 3 gold runs (`SMOKE_GOLD_RUNS`): if fewer were
sampled, the test restarts the idle `gold` service (it runs once at start) until 3 are covered (~30–60 s each). It first
waits for the service's run after the quiet window (`SMOKE_GOLD_WAIT_SEC`, default `GOLD_RUN_TIMEOUT_SEC` + 30 s = 270 s)
and never restarts gold while a run may still be in progress: if that wait times out, T5-AC21 FAILs and says so. The lake
bucket follows `S3_BUCKET` (environment, then `.env`, default `lake`), as in the Makefile targets.
A full `make test` takes ~9–12 min on a stack that has streamed for ≥ 5 min (Task 5 release: 8.9–10.1 min over three runs;
Task 7 release: 8 min 43 s, of which the `T7-` section is ≈ 16–20 s). Started earlier, it first waits until the stream
is 5 min old (Task 7 release, started 2.5 min after a clean start: 11 min 23 s incl. a 126 s wait).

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
| List all make targets | `make` or `make help` |
| Create `.env` with random secrets | `make env` (never overwrites; appends missing generated keys) |
| Health + freshness overview | `make status` (read-only; exit 0 = all OK) |
| Static checks / all unit tests | `make check` / `make unit-test` (simulator incl. DB tests: `make simulator-test`; dashboard: `make dashboard-test`) |
| Start / rebuild | `make up` (`docker compose up -d --build`) |
| Stop, keep data | `make down` (`docker compose down`) |
| Stop and delete all data of this project | `make reset` (`docker compose down -v`) |
| Clean-start test | `make clean-start` (`docker compose down -v && docker compose up -d --build`) |
| Logs | `make logs` or `make logs SVC=simulator` |
| Container state / health | `make ps` |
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
| Dashboard | <http://localhost:8501>; `make dashboard-logs`; `make dashboard-probe` (the page's numbers as JSON) |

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
- Full runbook: [Operations](#operations); release results: `docs/handovers/task-*-release.md`.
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
cause is fixed, run **`make cdc-restart`**: it restarts only the failed instances and exits 0 when connector + task
are `RUNNING`. Since Task 6 the `cdc-watchdog` service does this automatically (every 15 s it checks the status; on
`FAILED` it waits until Postgres accepts TCP, then restarts with backoff 15/30/60/120 s and gives up loudly after 6
failed attempts), so `make cdc-restart` is the manual fallback. A non-retriable error (bad config,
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
  encoding for database shop`, and Connect marks that non-retriable. Start Postgres: `cdc-watchdog` restarts the
  task within ≈ 20 s (`docker compose logs cdc-watchdog`); `make cdc-restart` if the watchdog gave up.
- `docker compose stop postgres` takes 30 s and the next start logs `database system was not properly shut down;
  automatic recovery in progress` → Postgres waits for the Debezium walsender at shutdown and is SIGKILLed after
  `stop_grace_period`. Committed data is safe (WAL recovery), but for planned maintenance stop Connect first:
  `docker compose stop connect && docker compose stop postgres` (clean stop in ~1 s), then start both. `make down` /
  `docker compose down` already stops in that order (since Task 6 `connect` depends on `postgres`).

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
node"), image `mini-data-platform-spark:1.0.0` = official `spark:3.5.9-scala2.12-java17-python3-ubuntu` + 9 checksummed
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
  drains the running batches (drain budget 30 s; Docker SIGKILLs a hung drain at `stop_grace_period: 35s`, which is
  data-safe for the same txn-id reason).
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

## Dashboard

**URL: <http://localhost:8501>** (host port `DASHBOARD_HOST_PORT`, bound to `127.0.0.1` only; no login). The service
`dashboard` (Streamlit, [ADR 0007](docs/adr/0007-task-7-dashboard.md), spec `docs/specs/task-7.md`) starts with
`docker compose up -d` and reads **only the gold layer** of the lake with the `deltalake` library (delta-rs), using its
own **read-only MinIO key** (`DASHBOARD_S3_ACCESS_KEY` / `DASHBOARD_S3_SECRET_KEY`, policy `lake-gold-ro`: list and read
`gold/`, nothing else; it cannot see silver/bronze, which hold PII, and cannot write or delete). The root and Spark keys
are never given to the container. It keeps no state and never writes to the lake.

**What the page shows** (one definition each = spec metrics M1–M11; all times UTC, amounts with 2 decimals and a
thousands separator, no currency symbol). **"All time" means since the last clean start**: the caption above the tiles
says which data that is.

| Panel | Definition (source: `gold/fact_orders` + dims, one snapshot per refresh) |
|---|---|
| Data date range (caption, M11) | "Data from `<first order_ts>` to `<last order_ts>` UTC (since the last clean start)", plus the data time = newest `status_ts`; "no orders yet" while gold is empty |
| Revenue (M1) | sum of `revenue_amount` = `total_amount` of every non-cancelled order, **including unpaid `NEW` orders** (Task 1 definition) |
| Orders (M2) | number of orders ever created, cancelled and purged ones included |
| Avg order value (M3) | Revenue / number of non-cancelled orders, rounded half-up to 2 dp; `–` when there is none |
| Cancellation rate (M4) | cancelled orders / all orders (a 4-dp fraction, shown as % with 2 dp); `–` on no orders. Never the mean of daily rates |
| Revenue over time (M5) | revenue per UTC **order** day (not a payment date, gold has none); days without orders between the first and the last order day are shown as 0; the days add up to M1 |
| Revenue by product category (M6) | revenue per `dim_product.category` (current category), `Unknown` last; adds up to M1 |
| Revenue by customer country (M7) | revenue per `dim_customer.country`, `Unknown` last; adds up to M1 |
| Live order flow per minute (M9) | from `gold/agg_order_flow_1m` (streaming): new orders (and status changes) per closed 1-minute window over the last `DASHBOARD_FLOW_MINUTES` (60); minutes without events = 0. **About 3 minutes behind real time by design** (1-min window + 2-min watermark). The caption names the latest closed minute; when no new orders arrive, the last minute stays open until the next order |
| Status distribution (M10) | current status of every order, 5 bars in lifecycle order `NEW, PAID, SHIPPED, DELIVERED, CANCELLED`, count and share. A distribution of current states, not a funnel of transitions |
| Data freshness (M8) | per gold table: version read, last data write and its age (the gold batch tables count `WRITE` commits, the streaming order-flow table also `STREAMING UPDATE`; maintenance commits such as `VACUUM` never count); `OK` ≤ 2 × `GOLD_INTERVAL_SEC` + 60 s (660 s), else `STALE`; order flow `LIVE` (newest closed minute ≤ 5 min old) or `QUIET` (no new order events, not an error); the newest order change in gold; when the page itself last refreshed |

**Refresh and lag.** The page re-reads gold every `DASHBOARD_REFRESH_SEC` (default 30 s) by itself, keeping the scroll
position; a table is downloaded again only when its Delta version changed, and all open tabs share one read. The timer
runs in the browser, so nothing is read while no page is open. KPIs follow the gold batch job: **up to ~5 min (one gold
interval) plus the run time behind Postgres**; the order-flow chart is ~3 min behind. `make gold` refreshes gold now.

**On an empty lake** (right after a clean start or `make spark-reset`) every gold panel says "Waiting for the first gold
run – gold is rebuilt every ~5 min" and the page stays healthy; the numbers appear by themselves after the next gold run.
If MinIO is down or the key is rejected, one combined error banner ("Lake not reachable / access denied (`<exception
class>`)", class name only) replaces the numbers until the next good refresh.

**Commands**
```bash
docker compose ps dashboard           # running ... (healthy)
curl -s http://127.0.0.1:8501/_stcore/health; echo      # ok
make dashboard-logs                   # "dashboard start ..." and one "dashboard refresh status=ok versions=... duration_ms=..." per refresh while a page is open
make dashboard-probe                  # the page's numbers as one JSON object (same functions, aggregates only), exit 0 ok/waiting, 1 lake error, 2 config error
make dashboard-test                   # unit tests in the dashboard image (offline)
docker compose restart dashboard      # safe at any time: stateless, the page reloads gold on its next refresh
```
`make dashboard-probe` and the tests run in a throwaway container of the dashboard image (own memory limit), never inside
the running server.

**Settings** (`.env`, all optional except the two keys; after a change `docker compose up -d dashboard`):
`DASHBOARD_REFRESH_SEC` (integer ≥ 10, default 30), `DASHBOARD_FLOW_MINUTES` (5…1440, default 60), `DASHBOARD_LOG_LEVEL`
(`INFO`), `DASHBOARD_HOST_PORT` (8501). `GOLD_INTERVAL_SEC` is shared with the gold service, so the freshness threshold
always matches the gold job. An invalid value makes the container exit 2 with `dashboard config error: <VARIABLE> …`.

**Rotate the read-only key.** Change `DASHBOARD_S3_ACCESS_KEY` and/or `DASHBOARD_S3_SECRET_KEY` in `.env`, then
`docker compose up -d minio-init dashboard` (minio-init creates/updates the user, the dashboard is recreated with the
new key). A new access key creates a new user; remove the old one by hand:
`docker compose run --rm --no-deps -T --entrypoint mc-local minio-init admin user rm local <old access key>`.

**Troubleshooting**

| Symptom | Check | Fix |
|---|---|---|
| Page does not load / blank | `docker compose ps dashboard`; `make dashboard-logs` | `(health: starting)`: wait ≤ 30 s. Exited 2: `dashboard config error: <VARIABLE>` → fix `.env`, `docker compose up -d dashboard`. Port taken: set `DASHBOARD_HOST_PORT` |
| Banner "Lake not reachable / access denied (`<class>`)" (one banner for both causes) | `docker compose ps minio`; `docker compose logs minio-init \| tail -1` must end with `dashboard_user=… dashboard_policy=lake-gold-ro` | MinIO restarting / unhealthy: the page recovers on the next refresh by itself. minio-init line missing → the MinIO image is old: `docker compose up -d --build`; keys changed in `.env` → `docker compose up -d minio-init dashboard` |
| "Waiting for the first gold run" for > 10 min | `make gold-logs`; `make status` | gold job problem (see [Operations](#operations)); `make gold` |
| Freshness `STALE` | `make status` | the gold service is not finishing runs: `make gold-logs` |
| Order flow `QUIET` | `docker compose ps simulator` | no new orders (simulator stopped or `SIM_MAX_EVENTS` reached): expected, not a fault |

## Upgrading an existing stack

Not needed for a fresh clone (see [Deploy from scratch](#deploy-from-scratch)).

- **From Task 6 to Task 7 (dashboard, release `1.1.0`)** – in this order, no clean start, no data change:
  ```bash
  git pull
  make env                     # appends DASHBOARD_S3_ACCESS_KEY and DASHBOARD_S3_SECRET_KEY to your .env (random values)
  docker compose up -d --build # rebuilds the MinIO image (minio-init.sh changed) and builds the dashboard
  ```
  `make env` prints `make env: .env exists, appended: DASHBOARD_S3_ACCESS_KEY DASHBOARD_S3_SECRET_KEY`; every existing
  line of `.env` stays byte-identical (the two keys are added at the end, mode stays `600`). **Until `make env` has run,
  every `docker compose` command (also `ps`, `logs`, `down`) stops with** `required variable DASHBOARD_S3_ACCESS_KEY is
  missing a value: set DASHBOARD_S3_ACCESS_KEY in .env - run make env`: the new keys are required like every other
  secret, so a missing key can never start the dashboard half-configured. Manual alternative to `make env`:
  ```bash
  printf 'DASHBOARD_S3_ACCESS_KEY=dash-%s\nDASHBOARD_S3_SECRET_KEY=%s\n' \
    "$(LC_ALL=C tr -dc A-Za-z0-9 </dev/urandom | head -c 14)" "$(LC_ALL=C tr -dc A-Za-z0-9 </dev/urandom | head -c 32)" >> .env
  ```
  `--build` matters: the MinIO image keeps its tag but its init script now also creates the dashboard user; without the
  rebuild the old `minio-init` runs and the page shows the "Lake not reachable / access denied" banner. Check: `docker compose logs minio-init | tail -1`
  ends with `dashboard_user=… dashboard_policy=lake-gold-ro`. Rollback: check out the Task 6 release and
  `docker compose up -d --build --remove-orphans`; the two appended `.env` lines are then ignored, the read-only user
  and policy stay in MinIO (harmless; remove with `… mc-local minio-init admin user rm local <key>` and
  `… admin policy rm local lake-gold-ro`).
- **From Task 5 to Task 6 (release `1.0.0`):** `git pull`, then `docker compose up -d --build` (a rolling update: every
  container is recreated once because the logging and limit settings changed; data stays). New: the `cdc-watchdog`
  service, image tags `:1.0.0`. Compose keeps the anonymous volumes of a recreated container, so after this first
  update run `docker compose up -d -V --no-deps kafka schema-registry connect` once: the old anonymous volumes are
  detached (they become dangling; remove them with `docker volume rm <id>` if you like). A fresh `up` never creates
  them any more. The old local images are no longer referenced and can be removed:
  `docker image rm mini-data-platform-simulator:latest mini-data-platform-connect:latest mini-data-platform-consumer:latest mini-data-platform-spark:latest mini-data-platform-spark:task5`.
  Rollback: check out the previous release and `docker compose up -d --build` (rebuilds the Task 5 images, e.g.
  `mini-data-platform-spark:task5`, if you removed them; no data migration is involved).
- **MinIO access keys still at the public defaults (security, do this once).** `make env` never touches an existing
  `.env`. If yours still has `MINIO_ROOT_USER=admin` or `SPARK_S3_ACCESS_KEY=spark-lake` (from `.env.example`),
  replace both by hand with random values: alphanumerics, ≥ 3 characters, different from each other. The pinned MinIO
  release has CVE-2026-41145 / CVE-2026-40344 (writes with a known access key, no secret needed; see
  [Known limitations](#known-limitations)). Simplest way:
  ```bash
  mv .env .env.old && make env    # new .env with random values; copy your own non-secret settings over from .env.old
  make clean-start                # = docker compose down -v && docker compose up -d --build
  ```
  **The clean start deletes all data** (Postgres, Kafka, the whole lake); everything is rebuilt from the seed. It is
  required: MinIO keeps the old root identity and the old Spark user in `minio_data`, so a plain `up -d` would leave
  the public keys valid. Delete `.env.old` afterwards.
- **From Task 4 to Task 5:** the Task 4 Parquet volume is no longer used (`docker volume rm mini-data-platform_spark_data`),
  and an older `.env` needs the Task 5 keys `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `SPARK_S3_ACCESS_KEY`,
  `SPARK_S3_SECRET_KEY` (otherwise compose stops with `required variable SPARK_S3_ACCESS_KEY is missing a value`).
- **Any change of an output contract** (Delta columns, partitioning, window, watermark): `make spark-reset`. A change
  that needs it bumps the major version of the image tag.

## Operations

**Where state lives.** `pg_data` (Postgres tables, WAL, replication slot `shop_cdc_slot`), `kafka_data` (CDC topics,
`_connect-*` = connector config / source offsets / status, `_schemas`, consumer offsets), `minio_data` (bucket `lake`:
every Delta table and every Spark checkpoint `_checkpoints/<query>`). Everything else is stateless or tmpfs.
**Backup: none.** The volumes are not backed up; the seed CSVs in `data/` and a clean start rebuild everything.
Retention: Kafka 7 days; Delta log 30 days, `VACUUM` 7 days (manual); Postgres WAL held for an inactive slot ≤ 1 GB;
container logs ≤ 30 MB each (`json-file` 10 MB × 3); MinIO grows until maintenance.

**Daily check.** `make status` prints, per service, state / health / restarts / OOM, the exit codes of both one-shots,
connector + task state, the CDC heartbeat and the freshness of every lake layer (`OK flowing`, `OK idle`, `STALE`,
`DOWN`, `UNKNOWN`). The last line is the summary, e.g. `status=DOWN not_ok=consumer`. `make status` exits 0 when all
lines are OK and 2 otherwise (GNU make reports every failure as 2). For the exact code call the script:
`COMPOSE="docker compose" BUCKET=lake python3 infra/status/status.py` → 0 = all OK, 1 = something `DOWN` or `STALE`,
2 = only `UNKNOWN` (still starting). A quiet source (simulator stopped) is `OK idle`, not `STALE`. Logs:
`make logs SVC=<service>`.

**Failure modes** (symptom → check → fix; "auto" = no command needed)

| Symptom | Check | Fix |
|---|---|---|
| Postgres restarted (`docker compose restart postgres`) | `make status` | auto: the simulator exits 1 and is restarted; Debezium reconnects |
| Postgres was **stopped** and started again; connector task `FAILED` | `make cdc-status`; `docker compose logs cdc-watchdog` (`FAILED detected`, `waiting, postgres:5432 not reachable`, `restart attempt 1/6`, `recovered after 1 attempt(s)`) | auto: `cdc-watchdog` restarts the task ≤ 20 s after Postgres is healthy. Manual fallback: `make cdc-restart`. For planned maintenance stop Connect first: `docker compose stop connect && docker compose stop postgres` |
| Watchdog logged `ERROR: watch: giving up after 6 attempts … error=<class>` | `make cdc-status`; `docker compose logs connect` (the real error: bad config, invalidated slot, wrong password) | fix the cause, then `make cdc-restart`; the watchdog re-arms by itself when the state changes |
| Kafka and/or Schema Registry restarted | `make status` | auto: Connect, the consumer and Spark reconnect / restart once |
| Connect restarted | `make cdc-status` | auto: the connector resumes from its stored offsets |
| MinIO restarted | `make status`; `docker compose logs spark gold` | auto: Spark retries or restarts once and resumes from its checkpoints; one gold run may log `status=failed`, the next succeeds |
| Spark killed (`docker compose kill spark`, `Exited (137)`) | `docker compose ps spark` | a kill counts as a manual stop: `docker compose start spark`. It resumes from the checkpoints, no loss, no duplicates (a crash inside the container restarts by itself) |
| Gold run killed / `gold run status=failed` | `make gold-logs` | auto: the next run (≤ 5 min) rewrites all five tables; now: `make gold` |
| `minio-init` `Exited (1)`/`(2)`; `spark` and `gold` do not start | `docker compose logs minio-init` | exit 2 names a variable: fix `.env`, `docker compose up -d`; exit 1 = MinIO not ready: `docker compose up -d` (idempotent) |
| `connect-init` exited non-zero | `docker compose logs connect-init` | `make cdc-register` (idempotent) |
| Dashboard shows "access denied" / "waiting" / `STALE` | `make dashboard-logs`; `docker compose logs minio-init \| tail -1` | see [Dashboard troubleshooting](#dashboard) |
| A service is `(unhealthy)` | `docker compose ps`; `docker compose logs <service>`; table below | Docker does **not** restart unhealthy containers: `docker compose restart <service>` after reading the log |
| A service restarts in a loop | `docker inspect -f '{{.RestartCount}} {{.State.ExitCode}} {{.State.OOMKilled}}' $(docker compose ps -q <service>)` | exit 2 = configuration (`.env`); OOM = report with `docker stats --no-stream`; see the task runbooks below |
| Docker daemon restarted / host rebooted | `make status` after ≈ 5 min | auto (needs `systemctl enable docker`): every `unless-stopped` service comes back; services retry until their dependencies are up; the one-shots do not re-run (their results persist); the watchdog heals the connector task (Task 6 release AC6: healthy ≤ 2.5 min after the restart). If a service is still found `Exited` and `make status` says it is `DOWN` (only possible if dockerd was aborted, see Known limitations): `docker compose up -d` (idempotent, starts only what is stopped; Spark resumes from the checkpoints, no loss) |
| `required variable … is missing a value` | – | no `.env`: `make env` |
| Disk full (`no space left on device`, Postgres/Kafka/MinIO errors) | `df -h /var/lib/docker`; `docker system df`; `docker compose exec -T kafka du -s /var/lib/kafka/data`; `docker compose exec -T postgres du -s /var/lib/postgresql/data`; `make lake-ls` | `make lake-optimize` (VACUUM frees superseded lake files); remove unused images (`docker image prune`); a stopped connector holds ≤ 1 GB of WAL |

**Healthchecks: what they prove** (Docker uses health only to gate `depends_on` at start and to show it; it never
restarts an unhealthy container, ADR 0006 Q4 a)

| Service | Healthy means | Misses | What covers the gap |
|---|---|---|---|
| `postgres` | `pg_isready` over TCP | slow queries, full disk | simulator errors, `make status` |
| `simulator` | heartbeat file touched ≤ 30 s ago by the main loop | wrong data | exit-and-restart on DB loss, `make status` activity |
| `kafka` | broker answers an API-versions request | a full disk, an unwritable partition | client errors, `make status` |
| `schema-registry` | `GET /subjects` answers | – | Spark / consumer wait and retry |
| `connect` | worker REST answers **and** the AVRO converter is loaded | connector / task `FAILED` | `cdc-watchdog` (auto restart), `make status` connector line |
| `cdc-watchdog` | its loop touched `/tmp/cdc-watchdog.alive` ≤ 60 s ago | a give-up (stays healthy on purpose) | its `ERROR` line, `make status` connector `DOWN` |
| `consumer` | poll loop heartbeat ≤ 30 s | – | `make status` |
| `minio` | `/minio/health/live` | a full disk | Spark / gold errors |
| `spark` | every query reported progress ≤ 60 s ago (waiting for SR counts as healthy) | – (a dead query exits the driver → restart) | restart policy, `make status` freshness |
| `gold` | a run finished `ok`/`skipped` within 2 intervals + 60 s | one failed run | next run, `make status` |
| `dashboard` | Streamlit's `/_stcore/health` answers `ok` (the web server is up) | lake reachability, gold freshness | the page's banner and "Data freshness" panel, `make status` (gold line) |
| `connect-init`, `minio-init` | one-shots: exit code 0 | – | `make status` shows their exit codes |

**Maintenance (manual, no schedule, Q8 a).** `make lake-optimize` stops `spark` + `gold`, compacts bronze and silver
(`OPTIMIZE`), runs `VACUUM` (7-day retention) on every table and starts both again (≈ 1–3 min). Recommended cadence:
**once a week** of uptime, or earlier when job starts / queries get slow (10-s micro-batches write ≈ 8 600 small files
per table per day).

**Measured disk growth** (Task 6 release AC11, 1 h, `normal` simulator mode; real usage via `du -s` / `mc du`, not
`docker system df`, which shows Kafka's sparse preallocated index files as 1.8 GB while 3.6 MB are used):

| Volume / item | Growth per hour | Per day | Per week | Bound |
|---|---|---|---|---|
| `minio_data` (lake) | ≈ 34–42 MiB, ≈ 4 000 objects | ≈ 0.8–1.0 GiB, ≈ 95 000 objects | ≈ 6–7 GiB | none until `make lake-optimize`. `VACUUM` deletes superseded files older than 7 days. The rate rises slowly because gold rewrites its tables every 5 min |
| `kafka_data` | ≈ 2 MB | ≈ 50 MB | ≈ 350 MB | 7-day retention: levels off at ≈ 350 MB |
| `pg_data` | ≈ 0.2 MB of table data; the WAL grows in 16 MB segment steps | ≈ 4 MB of data | ≈ 30 MB | WAL recycled at checkpoints; an inactive slot holds ≤ 1 GB |
| container logs | spark ≈ 1 MB, consumer ≈ 0.8 MB, connect ≈ 0.7 MB, others less | – | – | 30 MB per container (reached after ≈ 1–2 days for spark) |

So with the weekly `make lake-optimize` the lake stays at about 1–2 weeks of growth (≈ 7–14 GiB). Without it, plan for
≈ 1 GiB per day of uptime. Check with
`docker compose run --rm --no-deps -T --entrypoint mc-local minio-init du --depth 1 local/lake`.

**Test and check commands.** `make check` (static, offline: compose config, the convention check
`infra/compose_check.py`, shell and Python syntax, `.env` not tracked), `make unit-test` (simulator incl. the
`advance_status` DB tests on a throwaway PostgreSQL, consumer, Spark, dashboard; prints
`unit-test: simulator=<rc> consumer=<rc> spark=<rc> dashboard=<rc>`), `make test` (smoke test of the running stack). CI
(`.github/workflows/ci.yml`) runs `make check` and the unit tests on every pull request to `main`, without secrets.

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
  Expected (spec N3): first bronze rows ≤ 5 min, silver = Postgres ≤ 7 min, first gold run with facts ≤ 12 min, no
  manual step. Measured at the Task 6 release (`make clean-start`): all healthy +33 s, first bronze/silver rows +48 s,
  first gold `status=ok` with facts +94 s (see [Expected timings](#deploy-from-scratch) for the first build).
- **Gold lags silver** by up to one gold interval (`GOLD_INTERVAL_SEC`, default 5 min, plus the run time ≈ 20–60 s).
  `make gold` refreshes it on demand.
- **`make spark-reset` loses bronze history older than Kafka's retention (7 days):** the stream rebuilds bronze from
  what Kafka still has. Rebuilding silver/gold from bronze without Kafka is not implemented.
- **One writer per Delta table.** Delta 3.2 on S3/MinIO is safe only with a single writer per table at a time; the
  Makefile targets respect it (`make gold`, `make lake-optimize`, `make spark-reset` stop the writers first). Do not
  write to the lake tables from ad-hoc Spark sessions while the jobs run.
- **No automatic table maintenance** (small files, growing `_delta_log`): run `make lake-optimize` by hand.
- **MinIO is archived upstream and has known, unpatched CVEs.** The community edition went source-only in Oct 2025
  and its repositories are read-only. **CVE-2026-41145 and CVE-2026-40344** (CVSS 8.8) affect every release from
  `RELEASE.2023-05-18` to before `RELEASE.2026-04-11T03-20-12Z`, including our pinned `RELEASE.2025-10-15T17-29-55Z`.
  Anyone who knows a valid **access key** can write objects into every bucket that key can write to, **without the
  secret**, via the unsigned-trailer streaming `PutObject` / `PutObjectPart` / Snowball path. The fix exists only in
  the commercial MinIO AIStor. Mitigation: random access keys from `make env` (never the `.env.example` defaults; see
  [Upgrading](#upgrading-an-existing-stack)), loopback-only ports, synthetic data. Accepted residual risk (Head of Data,
  Task 6 B1 = a): a local process or container that can read `.env` (mode 600), the container env or the `minio-init` log (it names the Spark access key, not the secret). The build needs
  GitHub and `proxy.golang.org`.
- **Unhealthy containers are not restarted automatically.** Docker only restarts containers that exit. A hung but
  running service shows `(unhealthy)` in `docker compose ps` and in `make status`; restart it by hand (no autoheal
  sidecar, no Docker socket mount – ADR 0006). The one known "hung but healthy" case, a `FAILED` connector task, is
  healed by `cdc-watchdog`.
- **The watchdog gives up** after 6 failed restart attempts while Postgres is reachable (a real, non-retriable error):
  it logs one `ERROR … giving up` line and waits for a human (`make cdc-restart` after the fix). No alerting: nobody is
  notified; check `make status`.
- **Debezium connects as the Postgres superuser** (`FOR ALL TABLES` publication needs it; ADR 0002 D4). Accepted:
  loopback-only, synthetic data.
- **A container stopped by hand stays stopped** after a Docker daemon restart / reboot (`unless-stopped`), and the
  one-shots `connect-init` / `minio-init` are not re-run then (their results persist in the volumes).
- **Every container must stop within systemd's stop timeout for `docker.service`.** The Docker daemon restart was
  tested with `sudo systemctl restart docker` (no real host reboot). In the first Task 6 release run, a restart while
  Spark was still catching up left `spark` stopped. Cause (ADR 0006 release addendum
  R1): on Fedora, systemd allows `docker.service` only 45 s to stop (`DefaultTimeoutStopSec=45s`) and then aborts
  dockerd. Docker stops all containers in parallel, Kafka went away under a running Spark batch, and Spark's drain hung
  past 45 s (its `stop_grace_period` was 60 s then). A container that is still running when dockerd is aborted is
  stopped by the next dockerd as if by `docker stop`, so `unless-stopped` does not restart it. Fix (ADR 0006 R3): every
  service's `stop_grace_period` is now ≤ 35 s (spark 35 s, gold 30 s), enforced by `make check`; a hung Spark drain is
  SIGKILLed at 35 s, which is data-safe (txn ids). With the fix, two daemon restarts (one with a hung Spark drain,
  SIGKILLed at 35 s; one with a graceful drain) stopped in 36 s and 30 s and every service came back by itself, with
  bronze = Kafka and silver = Postgres afterwards (Task 6 release §8a). Recovery if a service is still found stopped
  (e.g. on a host with a shorter stop timeout): `docker compose up -d` (idempotent, starts only what is stopped).
  **Optional hardening, not required** (the repo alone keeps every stop under 45 s): give dockerd more stop time with a
  systemd drop-in. It is a host change outside the repo and slows every host shutdown by up to 120 s:
  ```bash
  sudo mkdir -p /etc/systemd/system/docker.service.d
  printf '[Service]\nTimeoutStopSec=120\n' | sudo tee /etc/systemd/system/docker.service.d/10-stop-timeout.conf
  sudo systemctl daemon-reload
  ```
- **Dashboard (Task 7):** no login (loopback only, same model as the MinIO console); reads gold only, so it cannot show
  anything that is not in gold (no payment dates, no per-order status history); refreshes only while a page is open
  (the timer runs in the browser) and states freshness rather than alerting; KPIs lag Postgres by up to one gold
  interval (~5 min) plus the run time, the order flow by ~3 min; "all time" = since the last clean start. Its MinIO key
  can only read `gold/`, so CVE-2026-41145 / -40344 (writes with a known access key) give it no write path; the key ID
  appears in the `minio-init` log like the Spark key.
- **No backup** of the volumes; tested only on Linux x86_64; the Spark unit tests in CI build a ≈ 2 GB image without
  cache.
- **Empty `console-consumer-*` groups** may appear after `make test`; they hold no offsets and expire by themselves.
- **Task 1 nit, unchanged on purpose:** when `advance_status` loses a race (the row's status changed between the pick and
  the guarded `UPDATE`), `tick()` falls back to a new order instead of logging the event as skipped. The DB test
  `simulator/tests/test_advance_status_db.py` pins this behaviour.

## How this project was built
See [docs/team.md](docs/team.md) (roles, RACI), `docs/specs/` (specifications), `docs/adr/` (decisions),
`docs/handovers/` (reviews and releases), and [docs/agent-log.md](docs/agent-log.md).
