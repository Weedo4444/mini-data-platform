# Task 6 – Automation & reliability: deploy from scratch, survive restarts, operate it

| | |
|---|---|
| Author | `analyst` (stages 1 Discover, 2 Specify), 2026-11-28 |
| Status | **READY** – Head of Data answered Q1–Q10 on 2026-11-28: all as recommended (Q1 a, Q2 b, Q3 a, Q4 a, Q5 a, Q6 a, Q7 a – the Head of Data runs the daemon restart, a real reboot stays optional – Q8 a, Q9 a, Q10 a), plus a new item F14 / AC19 (automated test of the simulator's `advance_status` SQL path, closes Task 1 review nit 7 / R2-3). ADR 0006 blocker **B1 = (a)** decided 2026-11-28 (`make env` also randomises the MinIO access keys; MinIO CVEs accepted as residual risk). **Design APPROVED by the Head of Data** (2026-11-28). See "Head of Data decisions" |
| Branch | `task-6-automation-reliability` (from `main` 9c8b79e, Tasks 1–5 merged) |
| Course guide | `docs/TASKS.md` Task 6: "Fully automated docker-compose.yml with all services", "Updated documentation on how to deploy the project from scratch" |
| CLAUDE.md DoD | "`docker compose up -d` from a clean machine brings up everything, including bucket creation and connector registration; healthchecks, named volumes, one network, checkpoints, restart policies; README 'Deploy from scratch'" + conventions (pinned tags, never bitnami / `:latest`, healthcheck, `restart: unless-stopped`, named volumes, `:z`/`:Z` bind mounts, config only from env, no secrets) |
| Lectures | `reference/lecture-02-*` stage 5 Release ("CI/CD, test and prod environments, approvals"; release package = "reviewed code, tests, configuration, runbook"), stage 6 Operate ("monitor freshness, errors …; fix incidents"), slide 22 ("lint, unit and data tests … automation checks the rules, people check the logic"); `reference/lecture-01-*` DevOps/DataOps role ("automation, monitoring, security"; "metrics, logs, SLAs; data freshness; incident response") |
| Depends on | Tasks 1–5 released PASS (`docs/handovers/task-{1..5}-release.md`); ADR 0001–0005; open items carried forward to "Task 6" in ADR 0002 (§O5 / §7 watchdog, §10 D4 role), ADR 0003 (logging anchor, CPU limits), ADR 0005 (MinIO archived, re-evaluate), Task 2 release L1/L2, Task 5 release (AC15 not re-run), agent log (reboot) |
| Next stage | `## Data model` done (data-modeler); ADR 0006 (`docs/adr/0006-task-6-automation-reliability.md`): B1–B3 applied here; Design approved → **Build (step 0 = B0 capture)** |

## Discovery findings – gap analysis against the DoD and the conventions

Method: `docker-compose.yml` (11 services), `Makefile`, `infra/`, `connect/cdc-ctl.sh`, all Dockerfiles, `.env.example`,
`.gitignore`, README, the five release and review reports, ADR 0001–0005 and the agent log, searched for "carried
forward", "known limitation", "not proven" and "Task 6". `.env` was not read. Nothing was started, stopped or changed.

### A. DoD items

| DoD item | State | Evidence | Gap for Task 6 |
|---|---|---|---|
| All services in one compose file | **Done** | 9 long-running services (`postgres`, `simulator`, `kafka`, `schema-registry`, `connect`, `consumer`, `minio`, `spark`, `gold`) and 2 one-shots (`connect-init`, `minio-init`) | – |
| `up -d` brings up everything with no manual step | **Done on a warm machine** | T5 release §1: `down -v && up -d --build`, all healthy +37 s, connector RUNNING +36 s, first bronze/silver +58 s, first gold facts +99 s | **Never measured cold** (every release says "warm build cache"). Never run from a **fresh `git clone`**. The literal DoD command `docker compose up -d` (without `--build`) on a machine with no project images is not proven (F1, AC3) |
| Bucket creation automatic | **Done** | `minio-init` (idempotent, exit 0 on re-run, T5 §5) | – |
| Connector registration automatic | **Done** | `connect-init` → `cdc-ctl.sh register` (idempotent PUT, skipped when unchanged, T2 AC18, T5 §5) | – |
| Healthchecks | **Done for all 9 long-running services** | compose; one-shots have none (correct) | Coverage gap: **`connect` is healthy while the connector task is `FAILED`** (T2 L2). Docker does **not** restart an *unhealthy* container (healthchecks only gate `depends_on` and show state), so a hung-but-alive service stays hung (F4, F5) |
| Named volumes | **Done** for state | `pg_data`, `kafka_data`, `minio_data`; `connect` `/kafka/config` = tmpfs | **Confirmed (ADR 0006 probe V1):** images declare more `VOLUME`s than compose mounts – connect `/kafka/{config,data,logs}`, kafka `/var/lib/kafka/data`, `/etc/kafka/secrets`, `/mnt/shared/config`, schema-registry `/etc/schema-registry/secrets`, postgres PGDATA; the live stack has 5 anonymous volumes mounted (connect ×2, kafka ×2, SR ×1), left dangling after every `down` + `up` (F2, AC2) |
| One network | **Done** | `platform` via the `x-service-defaults` anchor | – |
| Checkpoints | **Done** | one per query in `s3a://lake/_checkpoints/<query>` (T5) | – |
| Restart policies | **Done** | `unless-stopped` (anchor); one-shots `on-failure:3` | Restart after a **Docker daemon restart / host reboot** is **not proven**. On a daemon restart Docker starts containers **without** compose's `depends_on` order. The Task 4 job crash-looped after a hard reboot (`offsets/359 Incomplete log file`, agent log 2026-11-28); Task 5 removed that failure mode by design, "not tested" (F6, AC6) |
| README "Deploy from scratch" | **Partial** | README says "_Current scope … The full version comes in Task 6._"; per-task timing paragraphs; the Task 4 → 5 `spark_data` upgrade note sits between the fresh-install steps; "Architecture" is still "_To be completed by the agents_" | Rewrite (F11, AC12, AC13) |

### B. Conventions, per service (from `docker-compose.yml`)

| Service | Image pinned | Healthcheck | Restart | `mem_limit` | Log rotation | `depends_on` + condition |
|---|---|---|---|---|---|---|
| postgres | `postgres:16.16-trixie` | yes | anchor | **missing** | **missing** | – |
| simulator | local build, **implicit `:latest`** | yes | anchor | **missing** | **missing** | postgres healthy |
| kafka | `apache/kafka:3.7.2` | yes | anchor | 1g | **missing** | – |
| schema-registry | `confluentinc/cp-schema-registry:7.7.13` | yes | anchor | 768m | **missing** | kafka healthy |
| connect | local build, **implicit `:latest`** (`FROM quay.io/debezium/connect:2.7.4.Final`) | yes (plugin loaded) | anchor | 1g | **missing** | kafka, SR healthy – **not postgres** (T2 L1) |
| connect-init | `curlimages/curl:8.23.0` | n/a | `on-failure:3` | **missing** | **missing** | connect, simulator healthy |
| consumer | local build, **implicit `:latest`** | yes | anchor | 256m | yes | kafka, SR healthy |
| minio / minio-init | local build `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` (pinned source, digests) | yes / n/a | anchor / `on-failure:3` | 768m / 256m | yes | – / minio healthy |
| spark / gold | local build `mini-data-platform-spark:task5` | yes | anchor | 2g / 1536m | yes | kafka, SR, minio healthy, minio-init completed / minio, minio-init |

Also checked and **compliant**: no bitnami, no registry `:latest` (`config --images | grep -ciE ':latest|bitnami'` = 0
in T5), base images of all Dockerfiles pinned (MinIO ones by digest), jars checksummed, all host ports on `127.0.0.1`,
secrets only via `${VAR:?…}` from `.env` (compose fails loudly without them), bind mounts `./data:ro,z` and
`./connect:ro,z` (shared label instead of CLAUDE.md's `:Z` – justified in the ADR 0001 amendment, keep), no
`version:` key, no `container_name`, `stop_grace_period` where it matters, one-shots idempotent. No CPU limits anywhere
(ADR 0003: "Task 6 decides"). Logging is per service, not in the anchor (ADR 0003: "moving `logging` into the anchor is a
Task 6 item").

### C. "From a clean machine"

| Topic | State | Gap |
|---|---|---|
| No `.env` | `docker compose up -d` stops with `required variable POSTGRES_USER is missing a value: set POSTGRES_USER in .env` – fails loudly before creating anything. README step `cp .env.example .env` + "edit" | OK as behaviour; the step is manual (Q2) |
| `.env` = unedited copy of `.env.example` | compose starts fine with the placeholder passwords; `make test` then **FAILs T5-AC22** (`git_files=1`: placeholder secret found in git), which happened in the Task 5 build run | Newcomer trap: either generate secrets or detect placeholders (Q2, F1) |
| Cold images / build cache | ~1.9 GB Spark base image + 9 jars, 31 Connect jars, PyPI wheels, MinIO built from GitHub + `proxy.golang.org`. Time and disk never measured | Measure and document cold build time and disk need (F1, AC3) |
| Fixed project name | `name: mini-data-platform` → a fresh clone in another directory uses the **same** volumes and containers as an existing stack | The clean-machine test must `down -v` the old stack first (or use `-p`); README note (R5) |
| Host state | UID: containers run as 10001 (simulator), 100 (curl), 1000 (minio), 185 (spark); bind mounts are read-only, so only "world-readable" matters. A clone made under `umask 077` gives `0600` CSVs that the simulator cannot read (**confirmed**, ADR 0006 probe U1: `PermissionError`). SELinux handled by `:z`. Ports configurable. Docker group documented | Document umask/permissions; prerequisites lack **minimum Docker Engine / Compose versions** (ADR 0006 §10: Engine **≥ 25.0** for `healthcheck.start_interval`, Compose plugin **≥ v2.24.1**), **disk space** (ADR 0006: **≥ 25 GB free** before the first build), and the **host tools** `make test` needs (`bash`, `python3`) (F11) |
| Upgrade notes | `spark_data` removal note and "existing `.env` from Tasks 1–4 must get the Task 5 lines" are inside the fresh-install steps | Move to an "Upgrading an existing stack" subsection (F11) |
| `data/` seed CSVs | present in the tree (`customers.csv`, `products.csv`, `orders.csv`) and not ignored | AC3 checks `git ls-files data/` = 3 CSVs in the fresh clone |

### D. Reliability

| Failure | Proven? | Where | Gap |
|---|---|---|---|
| `restart postgres` | yes, automatic | T2 AC15 (simulator restarts once) | – |
| `stop postgres` (90 s) + start | yes, **manual** `make cdc-restart` | T2 AC23 / L2: `UnknownHostException: postgres` is non-retriable → task `FAILED` | ADR 0002 §O5/§7: "Task 6 adds the automatic watchdog" (Q3) |
| Postgres shutdown while Debezium attached | known issue | T2 L1: `stop`/`down` waits the full 30 s, SIGKILL, crash recovery on next start | proposed fix in T2 release: `connect` `depends_on: postgres` so `down` stops Connect first (F3) |
| restart kafka + schema-registry | yes, automatic | T2 AC14, T5 AC16c | – |
| restart connect | yes | T2 AC13 | – |
| restart minio | yes, automatic | T5 AC16b | – |
| spark graceful stop / hard kill | graceful yes (T5 AC16a); hard kill only in the T5 **build** run | T5 release "AC15 not re-run" | re-run on the final stack (AC7) |
| gold run killed | yes | T5 AC15b | – |
| whole stack `make down` + `make up` (volumes kept) | **not proven as one AC** *(verify)* | – | AC5 |
| Docker daemon restart / host reboot | **not proven** | agent log (Task 4 checkpoint corruption) | F6, AC6, Q7 |
| Hung service (unhealthy) | detected only | Docker never restarts unhealthy containers | F5, Q4 |

**Disk growth.** Bounded: Kafka topics by time (7 days, `retention.ms` in the connector JSON; `_schemas` and
`_connect-*` compacted), Postgres WAL held by the slot (`max_slot_wal_keep_size=1024MB`), logs of 5 services (30 MB
each). **Unbounded or unmeasured:** container logs of the other 6 services (Docker's default `json-file` has no
rotation unless the daemon is configured), MinIO lake (10-s commits → ~8 600 files/table/day, superseded silver/gold
files kept until `VACUUM`; only manual `make lake-optimize`), anonymous image volumes (confirmed, see A), Postgres `orders`
(delivered orders are kept; small). No measured per-day figure exists (F8, AC11).

### E. Operability

| Item | State | Gap |
|---|---|---|
| One-command entry points | `make up/down/reset/clean-start/ps/logs/test/cdc-*/spark-*/gold/lake-*` | no `make help` (targets have `##` comments but nothing prints them); no single "all unit tests" target; simulator unit tests run only on the host Python (tests are excluded from the image, no make target) (F9) |
| Health overview | `make ps` + `make cdc-status` + `make gold-logs` + Spark UI, separately | no one-command status that also shows connector/task state, init exit codes, restarts/OOM and pipeline freshness (Q5) |
| Runbook | spread over 5 README task sections and 5 release reports | no single Operations section / failure-mode table (F11) |
| Verification by a newcomer | `make test` (~9–12 min, needs ≥ 5 min of streaming, stops the simulator 60 s) | works; document host needs (`bash`, `python3`) and the order "deploy → wait → `make test`" in Deploy from scratch |
| CI | none (no `.github/`) | lecture slide 22 "automation checks the rules" (Q6 = a → F10) |
| Simulator DB code under test | 53 unit tests (count per ADR 0006 probe S1) cover config, inference, CSV planning and rules only; `db.py` / `simulation.py` have no automated test. Task 1 review nit 7 / R2-3: "the SQL path of `advance_status` is still untested by automation" | F14, AC19 (Head of Data addition) |

### F. Open items carried forward (and what this spec does with them)

| Item | Source | Proposal |
|---|---|---|
| Connector watchdog + alerting | ADR 0002 §O5, §7; T2 L2; T3/T4/T5 releases | watchdog: F4 (Q3 = a); alerting: out of scope (Known limitations) |
| Connect stops after Postgres (clean shutdown) | T2 L1 | F3 |
| Dedicated Debezium DB role instead of the superuser (D4) | ADR 0002 §10 | stays an accepted risk, documented (Q9 = a) |
| `advance_status` SQL path untested | Task 1 review nit 7, R2-3 | F14, AC19 |
| Guard miss in `advance_status` falls back to `new_order` instead of "skipped" | Task 1 review round-1 nit 1 (code still returns `False`, `tick()` falls back) | **not fixed** (F13: no simulator behaviour change); F14's test pins the current behaviour; stays a known Task 1 nit |
| `logging` in the anchor; CPU limits decision | ADR 0003 | F2 |
| MinIO archived upstream – re-evaluate | ADR 0005 "Harder" | re-evaluated in ADR 0006 (B1): **CVE-2026-41145 / CVE-2026-40344 affect our pinned release.** Head of Data decision B1 = (a): mitigate with random access keys (`make env`, F1), keep MinIO, accept the residual risk (R16, Known limitations) |
| AC15 (hard kill of the stream) not re-run | T5 release | AC7 |
| Reboot robustness not tested | agent log 2026-11-28 | F6, AC6, Q7 |
| Empty `console-consumer-*` groups | T4/T5 releases | no action: the smoke test already disables auto-commit, the groups hold no offsets and expire; one line in Known limitations |
| Table maintenance schedule (Task 5 Q9 "Task 6 candidate") | spec task-5 | stays manual with measured cadence (Q8 = a, F8) |
| Rebuild silver/gold from bronze without Kafka | T5 R12 | out of scope (stays a Known limitation) |
| Image tag `mini-data-platform-spark:task5` | compose | renamed to `:1.0.0` with F2's platform release tag (ADR 0006 §4) |

---

## 1. Business goal and KPIs

**Problem / goal.** Tasks 1–5 deliver a working pipeline, but its operation still depends on the people who built
it: the deploy steps are spread over five task sections, nobody has deployed it from a fresh clone on a cold machine,
some services have no memory or log limits, one known failure (Postgres stopped → connector task `FAILED`) needs a
manual command, and a Docker restart or host reboot has never been tested. Task 6 turns the platform into a
**release that a newcomer can deploy and operate**: one documented path from `git clone` to a running, verified
stack; every service following the same compose conventions; the stack recovering by itself from the restarts and
outages we know about; and one place (README) that explains how to deploy, check, operate and reset it. It proves the
last line of the course guide: "fully automated docker-compose.yml with all services" and "documentation on how to
deploy the project from scratch". The scope is automation, verification and documentation – not new data features.

**Users.** A newcomer / grader deploying from the README; the Head of Data running the demo; the team operating the
stack (runbook, status, reset); the code-reviewer and CI (automated rule checks).

**Measurable outcome of Task 6:**

| KPI | Target | Checked by |
|---|---|---|
| Fresh clone → running, verified stack | 0 manual steps after the documented `.env` preparation; all 9 services healthy, both inits `Exited (0)`, connector `RUNNING`; `make test` ALL PASS | AC3, AC15 |
| Cold deploy time (fresh clone, no project images, no build cache for them) | measured and documented; after the build: all healthy ≤ 2 min, first bronze/silver ≤ 5 min, first gold facts ≤ 12 min (T5 N3) | AC3 |
| Compose conventions | 12/12 services (11 + `cdc-watchdog`) pass the convention check (restart, healthcheck for long-running, `mem_limit`, json-file rotation, one network, loopback ports, explicit non-`latest` tag, labelled bind mounts); 0 anonymous volumes | AC1, AC2, AC10 |
| Recovery without manual commands | every row of the failure-mode matrix (incl. Postgres *stop*, via the watchdog) returns to healthy + flowing within ≤ 3 min; 0 lost / 0 duplicated events in the lake | AC5, AC7 |
| Docker daemon restart / reboot | stack healthy again ≤ 5 min with no command typed; lake = Kafka / PG exactly afterwards | AC6 |
| Disk | growth per day measured per volume; every container log bounded (≤ 30 MB) | AC10, AC11 |
| Documentation | README "Deploy from scratch", "Architecture", "Operations" and "Known limitations" run verbatim; 0 "to be completed" / "comes in Task 6" placeholders | AC12–AC14 |
| No regression | `make test` ALL PASS; all unit tests pass; Tasks 1–5 data contracts unchanged | AC15 |
| Automated rule checks | CI green on the Task 6 PR (`make check` + unit tests) | AC16 |
| Task 1 test debt closed | the `advance_status` SQL path runs under automation without the full stack, in `make unit-test` and CI | AC19 |

---

## 2. Data needed and availability

Task 6 adds **no new business data**, tables, topics or buckets. Its "data" are the platform artefacts and runtime
signals below.

| Item | Location | Availability |
|---|---|---|
| Compose stack (11 services, 3 named volumes, 1 network) | `docker-compose.yml` | **Have** – to harden (F2, F3) |
| Init jobs (bucket, connector) | `infra/minio/minio-init.sh`, `connect/cdc-ctl.sh` | **Have**, idempotent – reuse (the watchdog should reuse `cdc-ctl.sh`, F4) |
| Makefile entry points | `Makefile` | **Have** – to extend (`help`, `unit-test`, `check`, `status`, `env`) |
| Simulator `advance_status` (SQL: oldest-K candidate SELECT + guarded UPDATE) | `simulator/simulation.py` `Simulator.advance_status` | **Have** – untested by automation; test **to build** (F14) |
| Disposable PostgreSQL for that test | `infra/simtest/` (ADR 0006 §1) | **To build** |
| Smoke test (38 checks, ~9–12 min) | `infra/smoke_test.sh` | **Have** – reuse unchanged; extend only if a new check is needed |
| Unit tests | `simulator/tests` (host only), `consumer/tests` (`make consumer-test`), `spark/tests` (`make spark-test`, 83 tests) | **Have** – to aggregate (F9) |
| Runtime signals for status / freshness | `docker compose ps` health + exit codes, `docker inspect` RestartCount/OOMKilled, connector status (`cdc-ctl.sh status`), spark `progress …` log lines + heartbeat, gold `gold run status=…` lines + heartbeat, Delta history | **Have** as raw signals – the summary `make status` is **to build** (F7) |
| Runbook content | README task sections, `docs/handovers/task-*-release.md` | **Have, scattered** – to consolidate (F11) |
| Measured cold-build time, disk needs, growth per day | – | **Does not exist** – to measure (AC3, AC11) |
| Reboot / daemon-restart evidence | – | **Does not exist** – to produce (AC6) |
| CI pipeline | – | **To build** (F10, Q6 = a) |
| Architecture diagram | README placeholder | **Does not exist** – to write (F11) |

### Functional requirements (gaps only; what already passes is referenced, not re-specified)

| # | Requirement |
|---|---|
| F1 | **Fresh-clone deploy path (Q1 = a, Q2 = b).** From `git clone` the documented steps are: `make env` (`infra/make_env.py`, stdlib Python, ADR 0006 §5), then `docker compose up -d` (the literal DoD command, must also work **without** `--build` on a machine with no project images – compose builds them) or `make up`. Nothing else before the stack is healthy. `make env` creates `.env` from `.env.example` **only if it does not exist** and generates **5 values** (ADR 0006 §5, B1 = a): the secrets `POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, `SPARK_S3_SECRET_KEY` = 32 random characters `[A-Za-z0-9]`, and the MinIO access keys `MINIO_ROOT_USER` = `admin-` + 14 random `[A-Za-z0-9]`, `SPARK_S3_ACCESS_KEY` = `spark-` + 14 random `[A-Za-z0-9]` (20 characters each; the prefixes guarantee they differ – a `minio-init` rule – and both satisfy MinIO's minimum of 3 characters; alphanumerics only, so no quoting issue in compose, JDBC or `mc`; random access keys remove the precondition of the MinIO CVEs, block 3). It replaces only the value after the first `=` of those 5 keys, keeps every other line byte-identical, writes atomically with mode `600` (`O_EXCL`), prints only the file name, mode and the generated **key names** (never a value) and never overwrites an existing `.env` (it prints `make env: .env exists, kept unchanged`, plus a key-name-only WARNING for each of the 5 keys that still holds its `.env.example` placeholder). A missing `.env` still makes plain `docker compose up -d` fail loudly before anything is created (current behaviour, no secret defaults in compose). Cold build time, download volume and disk need are measured once and written into the README. |
| F2 | **Compose conventions complete for every service** (values: ADR 0006 §4, §7). (1) json-file rotation `10m × 3` for **all 12** services (11 + `cdc-watchdog`), via the shared anchor (ADR 0003 item); (2) explicit `mem_limit`: `postgres 512m`, `simulator 128m`, `connect-init 64m`, `cdc-watchdog 32m`, sized from measurements; (3) an explicit, non-`latest` tag for every local build: platform release tag **`:1.0.0`** for `mini-data-platform-{simulator,connect,consumer,spark}` (spark and gold; replaces `:task5`), MinIO keeps `:RELEASE.2025-10-15T17-29-55Z` (today simulator/connect/consumer are implicitly `:latest`, CLAUDE.md "never `:latest`"); (4) every `VOLUME` declared by an image is covered by a named volume or a tmpfs (kafka secrets/config, schema-registry secrets, connect `/kafka/data` + `/kafka/logs`; Connect's file log appender removed), so `down` + `up` never leaves anonymous volumes; (5) CPU limits: none (ADR 0006 O8). Nothing else in the earlier services changes. |
| F3 | **Clean Postgres shutdown (T2 L1).** `docker compose down` / `make down` stops `connect` before `postgres`, so Postgres logs a clean shutdown and does not run crash recovery on the next start (ADR 0006 §6: `connect` `depends_on: postgres: condition: service_healthy`). The runbook keeps the manual order for a single-service `stop postgres`. |
| F4 | **Connector self-healing (T2 L2, Q3 = a).** A FAILED connector or task is restarted automatically (onlyFailed restart, as `make cdc-restart`), with bounded backoff, one log line per action, and a loud stop (ERROR line, no endless loop) when the same failure repeats N times, so a non-retriable error (bad config, invalidated slot) is visible, not hidden. Small footprint (≤ 64 MB; limit 32m), pinned image, healthcheck, conventions of F2. Form (ADR 0006 §2): new long-running service **`cdc-watchdog`** = `curlimages/curl:8.23.0` + `connect/cdc-ctl.sh watch` (new mode), no new image; interval, gate on Postgres reachability, backoff, attempt cap (6) and log lines as in ADR 0006 §2. Never restarts a RUNNING task. |
| F5 | **Unhealthy-state policy (Q4 = a: accept and document, no autoheal sidecar, no Docker socket mount).** README "Operations" contains a healthcheck table: per service what the check proves, which failure it misses, what Docker does when it turns unhealthy (nothing, except gating `depends_on` at start), and what covers the gap (self-exit + restart policy, watchdog, `make status`, human). |
| F6 | **Restart after a Docker daemon restart / host reboot.** With `restart: unless-stopped`, all long-running services come back and the pipeline flows again with no command typed, even though Docker ignores `depends_on` order on a daemon restart (every service must tolerate its dependencies starting later: retry or exit-and-restart, never a permanent failed state). One-shots that already exited 0 must not re-run harmfully (they are idempotent). README states the prerequisite that the Docker service starts at boot (`systemctl enable docker` or equivalent) and that a container stopped by hand (`docker compose stop` / `kill`) stays stopped. Tested by a Docker daemon restart (Q7 = a) that the **Head of Data runs** (`sudo systemctl restart docker`; agents have no sudo) when the orchestrator asks during Release; the agent prepares and records before and after (AC6). A real host reboot is optional, at the Head of Data's discretion, with the same evidence. |
| F7 | **Status overview (Q5 = a).** One read-only command (`make status` → `infra/status/status.py` on the host, stdlib only, with `infra/status/kafka_probe.py` and `infra/status/lake_probe.sh` fed to one-off containers; ADR 0006 §3) that prints, per service, state/health/restart count/OOM, the exit code of both one-shots, connector + task state, the CDC heartbeat, and the pipeline freshness of every lake layer; exits 0 only when all lines are `OK` and names what is not; ≤ 30 s including one re-sample; no JVM start; no secret or row value in the output. **Freshness is defined by `## Data model` D2** (binding): backlog (Kafka high watermark vs. the checkpoint offset; for the order flow, newer bronze data commits) combined with progress age (newest checkpoint batch; gold = newest `WRITE` commit of `gold/agg_daily_sales`, the `gold run status=ok` line is an allowed equivalent), status values `OK flowing` / `OK idle` / `STALE` / `DOWN` / `UNKNOWN`, thresholds, re-sample and exit codes as in D2. A quiet source is `OK idle`, never `STALE`. |
| F8 | **Disk growth measured and bounded.** All container logs bounded by F2 (1); per-volume growth (`pg_data`, `kafka_data`, `minio_data`) measured as **real usage** (`du -s` in the container for Kafka and Postgres, `MC du` for MinIO – not `docker system df`, which reports Kafka's sparse preallocated index files: 1.8 GB apparent vs. 22 MB real, ADR 0006 §11) over ≥ 1 h of normal running and extrapolated per day/week in the runbook together with the maintenance action (`make lake-optimize`, run by hand – Q8 = a – with a recommended cadence derived from the measurement) and the "disk full" symptom → fix row. No scheduled or automatic `OPTIMIZE`/`VACUUM`. |
| F9 | **Make entry points** (ADR 0006 §8). `make help` (lists every target with its `##` text; the default goal, so a bare `make` no longer starts the stack); `make simulator-test` (new: `bash infra/simtest/run.sh`, all simulator tests incl. F14 in containers); `make unit-test` (`simulator-test`, `consumer-test`, `spark-test` sequentially, all three even if one fails, prints `unit-test: simulator=<rc> consumer=<rc> spark=<rc>`, exit 0 only if all are 0; no host Python); `make check` (static, offline, < 1 min: `docker compose --env-file .env.example config -q`, the convention check `infra/compose_check.py` of AC1, `bash -n` / `sh -n` of the scripts, `py_compile` of `infra/*.py` and `infra/status/*.py`, `.env` not tracked); `make env` (F1); `make status` (F7). These are also what CI runs (F10). Existing targets (`spark-test`, `consumer-test`, …) keep their names and behaviour. |
| F10 | **CI (Q6 = a).** `.github/workflows/ci.yml` (ADR 0006 §9) on pull requests to `main`: jobs `check` (`make check`), `unit-python` (`make env` for a throwaway `.env`, `make simulator-test` incl. F14, `make consumer-test`) and `unit-spark` (`make spark-test`); no repository secret, every action pinned (checkout by SHA), runner label pinned, no full-stack smoke test. Green on the Task 6 PR. If building the Spark image makes CI impractically slow, the ADR 0006 O10 fallback may leave the Spark tests to local `make unit-test` and must record it; static checks, simulator (incl. F14) and consumer tests always run in CI. |
| F11 | **README as the single entry point.** (1) **Architecture**: diagram (ASCII or Mermaid) of the data flow and a service table (service, image:tag, purpose, host port, volume, `depends_on`, `mem_limit`) that matches `docker compose config`; (2) **Deploy from scratch** rewritten for a fresh clone: prerequisites per ADR 0006 §10 (Linux x86_64 tested; Docker Engine **≥ 25.0**, Compose plugin **≥ v2.24.1**; 8 GB RAM; **≥ 25 GB free disk** before the first build; internet on first build and which hosts; free ports; docker group and `systemctl enable docker`; SELinux; default umask 022 or `chmod -R a+rX data connect`; host tools `bash`, GNU `make`, `git`, `curl`, `python3` ≥ 3.9), numbered steps, expected timings cold and warm, how to verify (`make status`, then `make test`), stop / start / reset / clean start; per-task timing paragraphs replaced by one measured table; (3) **Upgrading an existing stack** (separate: Task 4→5 `spark_data`, new `.env` keys, and the **B1 access-key note**: `make env` never overwrites an existing `.env`, so an owner whose `.env` still has the `.env.example` values `MINIO_ROOT_USER=admin` / `SPARK_S3_ACCESS_KEY=spark-lake` must replace both by hand with random values (same rules as F1: alphanumerics, ≥ 3 characters, different from each other; e.g. move the old `.env` aside, run `make env`, copy over any own settings) and then do a **clean start** (`make clean-start` = `down -v && up -d --build`), because MinIO keeps the old root identity and the old Spark user in `minio_data` – a plain `up -d` would leave the public keys valid. The clean start wipes all data; everything is rebuilt from the seed); (4) **Operations** (runbook): failure-mode table symptom → check → fix for every AC7 row plus disk full, healthcheck table (F5), maintenance, where state lives, backup = none (volumes) – stated; (5) **Known limitations** updated (L1/L2 outcome, D4 superuser = accepted risk (Q9 = a), daemon-restart result and whether a real reboot was tested, unhealthy not auto-restarted, no alerting, manual lake maintenance, MinIO archived **plus CVE-2026-41145 and CVE-2026-40344** (CVSS 8.8; all MinIO releases from `RELEASE.2023-05-18` to before `RELEASE.2026-04-11T03-20-12Z`, including our pinned `RELEASE.2025-10-15T17-29-55Z`; anyone who knows a valid access key can write objects into every bucket that key can write to, without the secret, via the unsigned-trailer streaming `PutObject` / `PutObjectPart` / Snowball path; the fix exists only in commercial MinIO AIStor; mitigation: random access keys from `make env`, loopback-only ports, synthetic data; accepted residual risk, Head of Data B1 = a), platform tested only on Linux x86_64, empty console-consumer groups, `advance_status` guard-miss fallback = Task 1 nit 1 unchanged); (6) Status: Task 6 ticked with a link to the release report. Task deep-dive sections (CDC, consumer, Spark, lake, "Reading data from MinIO") stay; only cross-links and outdated sentences change. |
| F12 | **Release evidence.** `docs/handovers/task-6-release.md` + `docs/handovers/task-6-evidence/` (B0/B1 fingerprints from `infra/fingerprint.sh`, AC6 pre/post files): fresh-clone cold timeline, convention check output, failure-mode matrix results, daemon-restart/reboot result, disk measurements, regression results, runbook. |
| F13 | **Scope guard.** No change to data contracts (topics, subjects, bronze/silver/gold schemas, MERGE rules), simulator behaviour, connector config, Spark/gold logic. Allowed changes to earlier services: F2, F3, F4 (the `watch` mode in `connect/cdc-ctl.sh` and the log4j line in `connect/Dockerfile` per ADR 0006 §4 are allowed; `connect/shop-postgres-cdc.json` stays unchanged) and F14 (new test files under `simulator/tests/`, no change to simulator runtime code). Anything else goes back to the analyst as an issue first. |
| F14 | **Automated test of the simulator's status-change SQL path** (closes Task 1 review nit 7 / R2-3; Head of Data addition). A test drives `Simulator.advance_status()` (`simulator/simulation.py`) against a real, disposable PostgreSQL 16 server (`postgres:16.16-trixie`). Test data and cases are **binding in `## Data model` D4**: the **full production seed** (`data/*.csv`, 220 rows) loaded only by the simulator's own code (`csvmodel.load_plan` → `db.ensure_table`, connection via `db.connection_kwargs`), no fixture subset; scenarios are arranged afterwards by `UPDATE`s of `orders.status` / `orders.order_ts` only; constants come from `rules`, fixed `random.Random` seeds. It runs **without the full stack** (no Kafka, Connect, Spark, MinIO; never against the stack's Postgres or `pg_data`) and is part of `make unit-test` (F9) and CI (F10). Cases (D4): (1) successful transition – exactly one row changes, allowed lifecycle transition, `updated_ts` increases, all other columns and the other tables unchanged, all 5 lifecycle edges covered for the pinned seed; (2) oldest-open pick – **setup: `order_id` 1120 (a `NEW` order) moved to the oldest `order_ts`** (`2025-11-01 00:00:00+00`), so the pool is {1120, 1094, 1095, 1097, 1099}; over seeds 0…49 every pick is in that pool, 1101 and later are never picked, and all five are reached; (3) final statuses never change over a full drain (≤ 45 `True` calls, then `False`); (4) no open order → `False`, nothing changed, no WARNING, no random draw; (5a) guard miss via a second autocommit connection that commits a status change between the candidate pick and the guarded `UPDATE` → `False`, one `status change skipped` WARNING, the raced row keeps the other connection's values; (5b) **the `tick()` fallback is pinned**: same race with `rules.pick_event` forced to `advance_status` → `tick()` returns `True` because it falls back to `new_order` (121 rows, new order 1121 `NEW`) – this documents Task 1 nit 1 as today's behaviour, unchanged per F13; (6) same seed + fresh data → identical transition sequence (≥ 24 steps) over two RNG instances, a different seed → a different sequence. **Isolation per database (D4 isolation rule, binding):** the run owns a database on a disposable server (a separate schema is impossible, `db.SCHEMA` is hard-coded); connection only from the test variables `SIMTEST_PG_HOST` / `_PORT` / `_DB` / `_USER` / `_PASSWORD` (password generated per run, never printed) with throwaway credentials, never `POSTGRES_*` / `.env`; `SIMTEST_PG_HOST=postgres` is refused; the test refuses the stack's server and **errors out** (no skip, no drop) if any of the three tables already exists; it drops only its own tables between cases; no leftover container, volume or database. Without a configured test database, or without `psycopg` importable, it reports **skipped** with a clear reason (so `python3 -m unittest` on a bare host still works). Disposable-server mechanism (**decided, ADR 0006 §1**): `infra/simtest/compose.yml` run as its own project `-p mdp-simtest` (service `simtest-db` = `postgres:16.16-trixie` on tmpfs, no host port, never on the platform network) by `infra/simtest/run.sh` behind `make simulator-test`; test module `simulator/tests/test_advance_status_db.py`. |

---

## 3. Quality and sensitivity

**Known problems relevant to Task 6.**
- **Startup order is not guaranteed after a daemon restart** (F6): Postgres, Kafka or MinIO may come up after their
  clients. Known tolerant: simulator (exit 1 → restart), consumer (waits), spark (waits for SR subjects; for MinIO it
  relies on `minio-init` having completed, which is not re-checked on a daemon restart; ADR 0006 §6: an s3a error at
  start falls into `main()`'s catch-all → exit 1 → restart, proven by AC6), gold (logs `failed`/`skipped`, next run). Probed in ADR 0006 §6: the Connect worker
  exits 2 without Kafka and is restarted; a connector task started before Postgres goes `FAILED` and never self-heals
  → `cdc-watchdog` (F4).
- **Two key generations after `RESET_DATA`** – unchanged, documented (T5 Known limitations); reliability tests must not
  use `RESET_DATA`.
- **Placeholder secrets** in a copied `.env` make T5-AC22 fail and are weak → `make env` generates them (F1, Q2 = b).
- **Backlog after an outage** inflates whole-topic latency figures; the smoke test is already T0-anchored (T2 F1
  fixed), so failure-mode tests do not break later `make test` runs.

**Personal data.** No new store of customer data. New outputs (status command, watchdog log, CI logs, release report)
must never contain row values (`first_name`, `last_name`, `email`); the watchdog logs connector/task states and
Connect error class/message only (Debezium `errors.log.include.messages=false` stays). Log rotation for all services
(F2) bounds every log copy to ~30 MB per container – today the Connect, Kafka and Postgres logs are unbounded.
Masking options unchanged (T5 Q4: bronze/silver raw, gold masked).

**Secrets.** Only in `.env` (gitignored) and container env. The `.env` generated by `make env` (Q2 = b) gets random values for the 3 secrets **and the 2 MinIO access keys**
(B1 = a: with CVE-2026-41145 / CVE-2026-40344 a known access key alone allows writes, so the access keys are treated
like secrets – never printed, not the public `.env.example` defaults), file mode
`600`, is never overwritten if it exists, and its values are never printed. CI uses `.env.example` placeholders only
and needs no repository secrets. Reports never paste `docker compose config` output with environment values (the AC1
check prints structure only). Watchdog/status run in-network and need no secret (Connect REST and Docker state only;
no `docker.sock` mount – Q4 = a). The F14 test uses throwaway credentials for its disposable database, never the
`.env` secrets, and its database holds only the synthetic seed data (`example.com`), removed after the run; assertion messages carry ids
and statuses only (D4).

**Retention (stated in the runbook).** Kafka 7 days; Delta log 30 days / `VACUUM` 7 days (manual `make lake-optimize`, Q8 = a); Postgres
WAL for an inactive slot ≤ 1 GB; container logs ≤ 30 MB each; MinIO grows until maintenance (measured per day, F8);
release evidence in git.

---

## 4. Model suggestion (final word: data-modeler)

No new business entity, table, key or grain; bronze/silver/gold contracts of Task 5 stay binding. What the modeler is
asked to confirm or define:
- **"No data-contract change"** statement for Task 6 (F13), so the reviewer can check the diff against it.
- The **freshness signals** of `make status` (Q5 = a; operational, not stored): **defined in `## Data model` D2**
  (backlog + progress age, not the age of the last log line, because progress lines appear only when `input>0` and
  `customers`/`products` change only about every 17 s). My first proposal ("stale after 60 s without progress") was
  rejected there for that reason.
- Service inventory (entity = compose service; key = service name; attributes = image:tag, ports, volume, depends_on,
  limits) as the README Architecture table – derived from `docker compose config`, no history.
- F14 test data: **defined in `## Data model` D4** – the full production seed loaded by the simulator's own code
  (`load_plan` + `ensure_table`), scenarios arranged afterwards by `UPDATE`s only; no fixture subset (inference is
  data-driven, a subset could change the DDL).

## Data model

| | |
|---|---|
| Author | `data-modeler` (stage 3 Design – model), 2026-11-28 |
| Inputs | Blocks 1–5, Head of Data decisions; Task 1–5 `## Data model` sections (binding contracts, esp. Task 5 L1–L13); `simulator/{simulation,rules,db,csvmodel,inference,config,main,runtime}.py`; `data/*.csv`; `spark/app/{job,listener,healthcheck,gold_service,gold_healthcheck,config}.py`; `connect/shop-postgres-cdc.json`; `docker-compose.yml`; Task 5 release report |
| Scope | **No new business entity, table, topic, subject, Delta path or column.** This section defines (D1) the frozen contracts and the evidence for them, (D2) the operational freshness signals of `make status` (computed, never stored), (D3) the service inventory, (D4) the F14 test data. Mechanisms (scripts, clients, file names) → ADR 0006 |
| Marker | *(verify)* = to confirm by a probe during Build and correct here if it differs |

### D1. No data-contract change (F13) and how AC15 proves it

Every contract below stays **identical** to the Task 5 release (`main` 9c8b79e). Task 6 may only add operational
consumers of these contracts (status, watchdog, tests); none of them writes to a contract object.

| # | Contract | Frozen items | Static evidence (git) | Runtime evidence (B0 = Task 5 stack, B1 = Task 6 stack) |
|---|---|---|---|---|
| C1 | PostgreSQL tables (simulator DDL from `data/*.csv`) | 3 tables, columns, order, types, NOT NULL, identity PKs, FKs + FK indexes, `REPLICA IDENTITY FULL`; publication `shop_cdc_publication` (`puballtables`), slot `shop_cdc_slot` (`pgoutput`) | `data/` and simulator runtime code unchanged (E0) | **catalog fingerprint** equal: sha256 of the sorted output of `information_schema.columns` (table, ordinal, name, data_type, precision, scale, is_nullable, is_identity) + `pg_get_constraintdef` per constraint + `pg_indexes.indexdef` + `relreplident` + publication/slot name and plugin, for the 3 tables. No row values |
| C2 | Kafka topics | `shop.public.{customers,products,orders}` + `__debezium-heartbeat.shop`: 1 partition, RF 1, `cleanup.policy=delete`, `retention.ms=604800000` | `connect/shop-postgres-cdc.json` byte-identical | topic list + `kafka-configs --describe` of the 4 topics equal |
| C3 | AVRO subjects (Schema Registry) | 8 subjects (6 CDC + 2 heartbeat), global `BACKWARD` | same as C2 | subject list equal; per subject sha256 of the schema text of `versions/1` equal B0 ↔ B1; on B1 (fresh stack) every subject has exactly `[1]`; on any stack upgraded in place (AC5/AC6/AC7 runs, no `down -v`) the version list is **unchanged** before vs. after the Task 6 deploy |
| C4 | Connector config | `connect/shop-postgres-cdc.json` (incl. `errors.log.include.messages=false`, `decimal.handling.mode=string`, heartbeat 10 s) | `git diff main -- connect/shop-postgres-cdc.json` empty (the watchdog mode lives in `cdc-ctl.sh`, allowed) | `GET /connectors/shop-postgres-cdc/config` equals the file (`cdc-ctl.sh register` reports "unchanged" on a re-run) |
| C5 | Delta tables and paths | 12 tables (`bronze/<t>`, `silver/<t>`, `gold/{dim_customer,dim_product,dim_date,fact_orders,agg_daily_sales,agg_order_flow_1m}`; `bronze/quarantine/<t>` when created); columns, Spark types, nullability, partitioning (`ingest_date` on bronze only), table properties (`delta.appendOnly=true` on bronze/quarantine), MERGE rule (Task 5 L5), gold build rules (L7–L9), log wording (Task 5 L11, Task 1 log lines) | `spark/app/`, `spark/conf/`, `spark/jars.lock` unchanged | per table: sha256 of `df.schema.json()` + `DESCRIBE DETAIL` (`format`, `partitionColumns`, `properties`) equal B0 ↔ B1. A difference may only be a nullable column appended at the end on B0 that came from a B0 test history (Task 5 L13), never from Task 6 |
| C6 | Checkpoint layout | `s3a://lake/_checkpoints/{changes_customers,changes_products,changes_orders,order_flow_1m,order_flow_1m_console}` (5 dirs, one per query, outside the table prefixes) | as C5 | `MC ls local/lake/` = `_checkpoints/ bronze/ gold/ silver/`; `MC ls local/lake/_checkpoints/` = the 5 dirs (T5-AC4) |
| C7 | Consumer output | Task 3 render format, PII masking, topic regex `^shop\.public\..+` | `consumer/*.py` unchanged | consumer unit tests + smoke-test T3 checks PASS |
| C8 | Data equality end to end | bronze = Kafka, silver = PG, gold rules, no window twice | – | `make test` ALL PASS, `make test-ac13`, `make test-ac14` |

**E0 – the exact static check** (replaces the AC15 diff command, see issue I1):

```bash
git diff --stat main -- simulator ':(exclude)simulator/tests' consumer spark/app spark/conf spark/jars.lock \
  connect/shop-postgres-cdc.json data                     # expected: empty
git diff --name-status main -- simulator/tests            # expected: only `A` lines (new test files)
```

Image packaging files (`simulator/Dockerfile`, `.dockerignore`, `requirements.txt`) are not runtime code, but a change
there needs an ADR 0006 reason and must not change the installed runtime dependencies.

**Baseline rule.** The Task 5 release recorded no schema fingerprints, so B0 must be captured **from the running
Task 5 stack before any Task 6 image or compose change is deployed on it, and before AC3's `down -v` + project image removal**
(issue I3). Release evidence = the B0 and B1 fingerprint files side by side, with a `diff` that shows nothing. Every
fingerprint is structure only: names, types, counts, hashes, never a row value or a secret.

**AVRO / Delta evolution.** Task 6 changes nothing. Task 2 E8 and Task 5 L13 stay the rules: the only safe in-place
change is adding a nullable column (AVRO `BACKWARD` + Delta `mergeSchema` at the end); everything else is a reset.

### D2. Freshness signals of `make status` (F7, AC9)

**Principle: "stale" means data is waiting and nothing is processing it, not "no new commit for N seconds".**
A rule based only on age cannot tell a quiet source from a hung pipeline. The real cadence also rules it out for the
sparse tables: in `normal` mode the simulator runs 1 tick/s with weights 20/65/6/6/3, so `orders` changes ≈ 0.9×/s,
but `customers` and `products` change only ≈ 0.06×/s each (mean gap ≈ 17 s). The probability of 60 s without a
customers event is 0.94^60 ≈ 2.4 %, so the analyst's "60 s without progress" rule would show a healthy stack as STALE
in about 1 of 40 runs. And with the simulator stopped or `SIM_MAX_EVENTS` reached, every layer would turn STALE.
Each pipeline signal therefore combines **backlog** (unprocessed input exists upstream) with **progress age** (time since
the consumer of that input last started a batch).

**Status values (one per line):**

| Value | Meaning |
|---|---|
| `OK` | healthy. Pipeline lines add a word: `flowing` (backlog > 0 and progress within threshold, or a batch within threshold) or `idle` (backlog = 0, no batch for longer than the threshold = quiet source, **expected**) |
| `STALE` | backlog > 0 **and** progress age > threshold, confirmed by one re-sample (below) |
| `DOWN` | the service or one-shot is not in its required state, or the producing service of a pipeline signal is DOWN (the line names the cause, e.g. `DOWN (spark not running)`) |
| `UNKNOWN` | the signal could not be read (source unreachable, `health: starting`, first run not yet due) |

**Exit code:** `0` = every line `OK`; `1` = at least one `DOWN` or `STALE`; `2` = no `DOWN`/`STALE` but at least one
`UNKNOWN`. ADR 0006 may merge `2` into `1`, but it must stay non-zero. The last line is a summary such as
`status=STALE not_ok=silver/products`.

**Confirmation re-sample:** if a pipeline line is suspected `STALE` in the first sample, read only its backlog and
progress again after `W = trigger + 5 s` (15 s by default). It becomes `STALE` only if the progress position has not
moved. Why: when a quiet period ends, the first new message sees an old progress age for up to one trigger (10 s);
the re-sample removes that false positive. Budget: one read round plus at most one re-sample, ≤ 30 s in total (N/F7).

#### D2.1 Service lines (one per compose service, 11 + watchdog)

| Source (Docker state, `docker compose ps -a` / `docker inspect`) | Rule |
|---|---|
| long-running service: `State.Status`, `State.Health.Status`, `RestartCount`, `State.OOMKilled` | `running` + `healthy` → `OK`; `running` + `starting` → `UNKNOWN`; `unhealthy`, `restarting`, `exited`, `created`, missing → `DOWN`. Restart count and OOM flag are printed (information, not part of the verdict: the count is cumulative per container, so it has no baseline) |
| one-shot (`connect-init`, `minio-init`): `State.Status`, `State.ExitCode` | `exited` + `0` → `OK` (`exit 0`); any other exit code, never ran, or still running after its `CDC_WAIT_SEC` → `DOWN` |
| `simulator` extra detail (no effect on the verdict) | `activity=active` if the newest DML log line (`INSERT order`, `UPDATE order\|customer\|product`, `PURGE order`, read by its Docker timestamp only, never printed) is ≤ max(30 s, 10 × `SIM_INTERVAL_SEC`) old; `activity=idle (SIM_MAX_EVENTS reached)` if the current container logged `reached SIM_MAX_EVENTS`; else `activity=idle`. This explains an `idle` on the pipeline lines |

#### D2.2 CDC lines

| Line | Source | Read without a JVM (mechanism → ADR) | Threshold, rule | Why |
|---|---|---|---|---|
| `connector shop-postgres-cdc` | Connect REST `/connectors/shop-postgres-cdc/status`: connector state + task 0 state | curl (`cdc-ctl.sh status`); never print `trace` (it can hold values) | both `RUNNING` → `OK`; any `FAILED`, `PAUSED`, or 404 → `DOWN`; `UNASSIGNED` / `RESTARTING` → `UNKNOWN`; REST down → `UNKNOWN` (the `connect` line is `DOWN` anyway) | the watchdog (F4) heals `FAILED`; if it gave up, the state stays `FAILED` and shows here |
| `cdc heartbeat` | Kafka timestamp of the **last record** of `__debezium-heartbeat.shop` (offset = high watermark − 1). Only the timestamp is read, the value is not decoded | a Python Kafka client (e.g. in the consumer image) | age ≤ 60 s → `OK`; > 60 s while the connector is `RUNNING` → `STALE`; no record → `UNKNOWN` | `heartbeat.interval.ms=10000` makes Debezium write ≈ 1 record / 10 s **also when no table changes** (ADR 0002 N7), so this is quiet-proof. 60 s = 6 missed heartbeats. It catches a task that is `RUNNING` but stuck. *(verify)* in Build: with the simulator stopped, heartbeat records keep coming ≤ 10–15 s apart; the record timestamp type is `CreateTime` |

#### D2.3 Lake lines (bronze, silver, gold)

Notation per table `t ∈ {customers, products, orders}`: query `q = changes_<t>`, checkpoint `C = s3a://lake/_checkpoints/q`.
Threshold `T_lake = max(60 s, 6 × SPARK_TRIGGER_INTERVAL_SEC)`; the default is **60 s** (6 triggers, the same as the
spark healthcheck's `MAX_AGE_SEC`).

| Line | Backlog (unprocessed input) | Progress position / age | Rule | Extra detail printed (no verdict) |
|---|---|---|---|---|
| `bronze/<t>` and `silver/<t>` (two lines, same verdict) | `lag_t = E_t − P_t` (messages). `E_t` = high watermark of `shop.public.<t>` partition 0. `P_t` = the topic's partition-0 offset in the **newest** `C/offsets/<n>` file (Spark's "next offset to read", the same semantics as the high watermark). Note: `tombstones.on.delete=false`, no transactions, so every offset is one data record | progress = `batchTimestampMs` (line 2 of the newest `C/offsets/<n>`, i.e. the start of the newest planned batch); age = now − progress | not `running` spark → `DOWN`; `lag_t = 0` → `OK` (`idle` if age > `T_lake`, else `flowing`); `lag_t > 0` and age ≤ `T_lake` → `OK flowing`; `lag_t > 0` and age > `T_lake` → re-sample → `STALE` if `<n>` is unchanged; no checkpoint yet: `UNKNOWN` while spark is `starting`, else `STALE` if `E_t > 0` | `lag=<n>`; batch `<n>` and whether `C/commits/<n>` exists (`in_flight`); the table's latest Delta version and commit age (below) |
| `gold/agg_order_flow_1m` (streaming, query `order_flow_1m`) | backlog = the newest **data** commit of `bronze/orders` (operation not `OPTIMIZE`/`VACUUM*`) has a `commitInfo.timestamp` later than the progress time of `order_flow_1m` | as above, from `_checkpoints/order_flow_1m/offsets/<n>` | same rule and threshold | newest `window_start` is **not** a freshness signal: windows close only after window 1 min + watermark 2 min, so it trails the clock by ≈ 3 min by design |
| `gold (batch)` (5 star tables) | n/a: gold rebuilds by full overwrite every run, also with unchanged input, so a quiet source does not matter | progress = `commitInfo.timestamp` of the newest `WRITE` commit of **`gold/agg_daily_sales`** (written last in a run, Task 5 L9 4, so it means "all five tables written"). Allowed equivalent: Docker timestamp of the last `gold run status=ok` line | `T_gold = 2 × GOLD_INTERVAL_SEC + 60 s` (660 s by default). gold not `running` → `DOWN`; age ≤ `T_gold` → `OK`; > `T_gold` → `STALE`; no gold commit yet: `UNKNOWN` (`waiting for first run`) while the gold container has been up ≤ `T_gold`, else `STALE` | last outcome word (`ok` / `skipped` / `failed`) and `fact_orders` row count from the last `gold run status=ok` line (counts only) |

**Checked against the real cadence:**
- Spark trigger 10 s; a batch normally finishes in a few seconds. `orders` gets a batch about every 10 s, while
  customers/products get one only when an event arrived. The backlog condition makes the sparse tables safe.
- Simulator stopped (AC9), or `SIM_MAX_EVENTS` reached: no new Kafka records, so after at most one trigger
  `lag = 0` and every lake line shows `OK idle`. With `SIM_MAX_EVENTS` reached the simulator line is `OK` and the exit
  code is `0`. With the simulator stopped by hand, only the **simulator service line** is `DOWN` (script exit code `1`; `make status` returns `2` because GNU make reports every failing recipe as 2); the
  data lines correctly say `idle`, not `STALE` (issue I4).
- Purge (3 % of ticks, `CANCELLED` older than `SIM_PURGE_AFTER_SEC` = 300 s in `normal`) only adds `d` records to
  `orders`, without tombstones. It changes neither the lag arithmetic nor the cadence.
- Gold: fixed rate 300 s, timeout 240 s. Two successful runs normally end ≈ 300 s apart. With one failed or timed-out
  run in between, the gap is ≈ 600 s + (duration difference). So 660 s tolerates exactly **one** missed run and flags
  two, the same tolerance as the gold healthcheck. Deliberate difference: the healthcheck counts `skipped` as success
  (liveness of the scheduler), but freshness does not, because a skipped run writes nothing. On a clean start the
  `UNKNOWN`-until-`T_gold` grace covers the skipped runs before silver exists (first gold ≤ 12 min, N3).
- `make lake-optimize` writes `OPTIMIZE`/`VACUUM` commits. That is why no verdict uses the "latest Delta commit" of a
  bronze/silver table (a maintenance commit would make a stale table look fresh), and why gold and order flow use
  data commits (`WRITE`) only.
- After an outage with a backlog (AC7), `maxOffsetsPerTrigger=20000` batches start every trigger, so the progress
  age stays small: `OK flowing` with a decreasing `lag`, not `STALE`.

**Reading rules (what, not how):** checkpoint `offsets/` and `commits/` keep only the last ~100 batches (Spark default
`minBatchesToRetain`), so listing them is cheap. A `_delta_log/` must **never be listed in full** (≈ 8 600 commits per
table per day with 30-day log retention). Read `_last_checkpoint` and list only the keys from that version on.
MinIO is read with the existing `mc` helper, Kafka with a Python client, Docker and Connect with the CLI and curl.
No JVM is started.

**Output grain and privacy:** one line per service, one per connector, `cdc heartbeat`, 3 × bronze, 3 × silver,
`gold/agg_order_flow_1m`, `gold (batch)`, then the summary line. Allowed content: names, states, status words,
offsets, lags, batch ids, Delta versions, ages in seconds, UTC timestamps, row counts. Never allowed: log message
text, row values (`first_name`, `last_name`, `email`, city), Connect `trace`, environment values or secrets
(AC9 `@example.com` count = 0, AC18). `make status` is read-only. It stores nothing, so no status table exists in
the lake.

### D3. Service inventory (README "Architecture" table, F11 (1))

Entity = compose service. Key = `service` (compose service name). Columns: `image:tag`, `purpose`, `host port`
(loopback), `volume` (named / tmpfs / bind with label), `depends_on` (+ condition), `mem_limit`, `restart`,
`healthcheck` (what it proves, F5). History rule: **overwrite**. It is derived from `docker compose config` on every
change, never maintained by hand. AC13 compares it with compose.

### D4. F14 test data for `Simulator.advance_status()` (refines block 4)

**Schema and seed: the full production seed, no fixture subset.** The test builds its tables only with the
simulator's own code: `csvmodel.load_plan("<repo>/data")` → `db.ensure_table(conn, spec)` for each spec in plan
order. The connection is opened with `db.connection_kwargs(<test Config>)` (autocommit + `timezone=UTC`, as in
production; `conn.transaction()` relies on autocommit). A subset of the CSVs is **rejected**: inference is
data-driven (`NUMERIC(p,s)` from the digits seen, `NOT NULL` from the absence of empty values (e.g. `customers.city`
is nullable only because seed rows have an empty city), `INTEGER`/`BIGINT` from the range), so a subset could produce a
different DDL than production. Scenario states are arranged **after** the load by `UPDATE`s of `orders.status` /
`orders.order_ts` only, as listed per case. The 220 seed rows load in well under a second.

**Seed facts the cases rely on** (from `data/orders.csv`): 120 orders = 88 `DELIVERED`, 8 `CANCELLED`, 10 `SHIPPED`,
7 `PAID`, 7 `NEW`. Open orders by (`order_ts`, `order_id`): 1094, 1095, 1097, 1099, 1101 (all `SHIPPED`), then 1102 …
1120. In the seed, `order_ts` order **equals** `order_id` order and there are no ties, so case 2 arranges a row that
breaks this. Upper bound for draining all open orders: 7×3 + 7×2 + 10×1 = **45** successful calls (minimum 24).
Constants are referenced from `rules` (`OLDEST_OPEN_POOL`, `OPEN_STATUSES`, `FINAL_STATUSES`, `TRANSITIONS`), never
hard-coded. "Snapshot" = all columns of all rows of the table, keyed by PK.

| Case | Fixture / arrangement | Action | Expected outcome |
|---|---|---|---|
| (1) successful transition | seed; RNG `Random(S1)` | call until it returns `False`; snapshot `orders` before/after **each** call | each `True` call: exactly one row differs; `rules.is_allowed_transition(old, new)`; `updated_ts` after > before; `order_id`, `customer_id`, `product_id`, `quantity`, `unit_price`, `total_amount`, `payment_method`, `is_gift`, `order_ts` unchanged; row count 120; `customers`/`products` snapshots unchanged. Across the run, the observed `(old, new)` pairs cover all 5 lifecycle edges for the pinned seed `S1` (the engineer picks and documents a seed that does) |
| (2) oldest-open pick | seed + `UPDATE orders SET order_ts = '2025-11-01 00:00:00+00' WHERE order_id = 1120` (a `NEW` order that is now the oldest open order but has the highest id). Expected pool `P` = the first `OLDEST_OPEN_POOL` open orders by (`order_ts`, `order_id`) = {1120, 1094, 1095, 1097, 1099}; 1101 is 6th | 50 single-call trials with seeds 0…49, restoring the starting state between trials (re-seed or restore the changed row) | every changed `order_id` ∈ `P`; 1101 and later are never changed; the union of the picked ids = `P` (all five reachable; deterministic for these seeds). This proves the `ORDER BY order_ts, order_id LIMIT K` path, not just id order |
| (3) final statuses never change | seed (96 final rows); `Random(S1)` | drain run as in (1) | the loop ends after ≤ 45 `True` calls + 1 `False`; the 96 originally final rows are identical (all columns) afterwards; a row is never changed again once it reached a final status; at the end every order is final |
| (4) no open order | seed + `UPDATE orders SET status = 'DELIVERED' WHERE status = ANY('{NEW,PAID,SHIPPED}')` (or the end state of (3)) | one call | returns `False`; snapshots of all 3 tables unchanged (incl. `updated_ts`); **no** `status change skipped` WARNING (this is the "no candidate" path, not a guard miss); `rng.getstate()` unchanged (no random draw) |
| (5) guard miss | seed; a **second autocommit connection** B to the same test database; the hook wraps `simulator.rules.choose_oldest_open` (`unittest.mock.patch(..., wraps=...)`): it calls the real function, then B runs and commits `UPDATE orders SET status = <successor of old>, updated_ts = '2030-01-01 00:00:00+00' WHERE order_id = <chosen>`, then returns the chosen row. B commits **before** the guarded `UPDATE`, so there is no lock wait; under `READ COMMITTED` (server default) the guard re-checks the newest committed row and matches 0 rows | (5a) `advance_status()`; (5b) same hook + `rules.pick_event` patched to `"advance_status"`, then `tick()` | (5a) returns `False`; one WARNING on logger `simulator.simulation`, `status change skipped for order <id>: status is no longer <old>`; the raced row holds **B's** values (status and `updated_ts` 2030-01-01), so the simulator did not overwrite it; all other rows unchanged; 120 rows. (5b) **pins Task 1 nit 1**: `tick()` returns `True` because it falls back to `new_order`; 121 rows; the new row has `order_id` 1121 (identity after the seed's max), status `NEW`, `order_ts = updated_ts`; the raced row still holds B's values |
| (6) same seed → same sequence | seed loaded fresh before each run (`db.reset_tables` + `ensure_table`, in the test database only) | run A: `Random(S)`, drain, record `[(returned, order_id, old, new), …]` from the snapshot diffs (not from log text; `updated_ts` excluded); run B: new `Random(S)` instance, fresh data, same; run C: `Random(S')` with fixed `S' ≠ S` | `seqA == seqB`, length ≥ 24; `seqC != seqA`, deterministic for the pinned seeds. This fixes R2-3: two separate RNG instances over real data, and proof that the sequence depends on the seed |

**Isolation rule (binding):**
1. **Unit of isolation = a database the test run owns, on a disposable PostgreSQL 16 server**
   (`postgres:16.16-trixie`, the stack's version). A separate *schema* is not possible without changing runtime
   code: `db.SCHEMA = "public"` is hard-coded and `simulation.py` uses unqualified table names (issue I6).
2. Connection settings come only from **test-specific** variables (names → ADR 0006), never from `POSTGRES_*` / `.env`;
   the credentials are throwaway. The test refuses the stack's server (`postgres:5432` in the platform network, or the
   published `POSTGRES_HOST_PORT`).
3. At session start the test checks that `public.customers`, `public.products` and `public.orders` do **not** exist
   (`to_regclass` is null). If any exists, the test **errors out** (it does not skip, and it does not drop anything),
   because a database it did not create is a misconfiguration that must be visible (R13).
4. Between cases it drops only its own three tables (`db.reset_tables` in its own database). At the end, the database
   or the container is removed: no leftover container, volume or database (AC19).
5. No database configured, or `psycopg` not importable → `skipped` with a reason (F14). Assertion messages contain ids
   and statuses only, never names or emails.

### Issues for the analyst / architect (approved blocks not changed)

| # | To | Issue | Proposal |
|---|---|---|---|
| I1 | analyst | AC15's `git diff main -- simulator/*.py …`: in a git pathspec, `*` also matches `/`, so `simulator/*.py` includes `simulator/tests/*.py`. The diff can **never** be empty once F14 adds its test file | replace with E0 (D1): `':(exclude)simulator/tests'` + a separate `--name-status` check that shows only `A` lines |
| I2 | analyst | AC15 checks only code paths. F13's "no data-contract change" needs the runtime evidence C1–C8, and the static set misses `data/`, `spark/conf/` and `spark/jars.lock` (these change writes or DDL without touching `*.py`) | add E0 and "B0/B1 fingerprints C1, C3, C5, C6 equal" to AC15's expected output |
| I3 | analyst / orchestrator | The Task 5 release recorded no schema fingerprints. B0 can only be captured from the running Task 5 stack, so it is lost once Build redeploys or AC3 runs `down -v` | capture B0 at the **start of Build**, before any Task 6 deploy; store it with the release evidence |
| I4 | analyst | AC9 expects "stale-but-expected or stale" for a stopped simulator. Per D2 the data lines show `OK idle`, and the exit code is `1` only because of the `simulator` service line. Also, `SIM_MAX_EVENTS` reached must give exit code `0` | align AC9's expected text; optionally add an AC9 step with `SIM_MAX_EVENTS` (status `rc=0`, all data lines `OK idle`) |
| I5 | analyst | F7 / block 4 define freshness as "age of the last spark progress line / last `gold run status=ok`". Progress lines are written only when `input>0`, so their age has no meaning in quiet periods and for the sparse tables | F7 should refer to D2 (backlog + progress age, checkpoint offsets vs. Kafka watermark; gold = `agg_daily_sales` WRITE commit, log line as an allowed equivalent) |
| I6 | analyst | F14 allows "a small fixture set", and the brief speaks of a "database/schema it owns". A subset can change the inferred DDL, and schema isolation is impossible (`db.SCHEMA` hard-coded) | F14: full seed + in-test arrangement, isolation per database (D4); add case (5b) (`tick()` fallback); case (2) needs the arranged `order_ts` row |
| I7 | architect | D2 needs, without a JVM: Kafka high watermarks + the timestamp of one heartbeat record (a Python Kafka client, e.g. the consumer image), MinIO object reads (`mc`), Docker/Connect state, all within ≤ 30 s including one 15 s re-sample; the Delta log must not be listed in full | ADR 0006: the mechanism, and whether exit code `2` (UNKNOWN only) is kept |
| I8 | architect / data-engineer | *(verify)* Debezium PG heartbeats keep coming during a quiet window, and Kafka record timestamps are `CreateTime` | Build probe: simulator stopped 60 s, heartbeat offsets still rise ≈ every 10 s. If not, `cdc heartbeat` threshold = 3 × the observed maximum gap |

---

## 5. Acceptance and operations

### Assumptions for the commands
- Repo root, `bash`, host `curl` and `python3`, no `jq`, default host ports. Helpers reused verbatim from earlier specs:
  `PSQL` (Task 2), `KCLI`, `CONSUME`, `JSTAT` (Task 3), `SQL` (Task 4), `D`, `MC` (Task 5). Names from ADR 0006: targets
  `make env | check | simulator-test | unit-test | status | help`; watchdog service **`cdc-watchdog`**; F14 module
  `simulator/tests/test_advance_status_db.py` run by `infra/simtest/run.sh` (project `mdp-simtest`); fingerprints
  `infra/fingerprint.sh` into `docs/handovers/task-6-evidence/{b0,b1}/`; project image tag `:1.0.0`.
- "Quiet-window reconciliation" = T5-AC7 (bronze = Kafka exactly) + T5-AC9 (silver = PG exactly) with the simulator
  stopped ≥ 60 s, then started again.
- New helper – compose convention check = `infra/compose_check.py` (also step 2 of `make check`; prints names and
  findings only, never env values). Field names verified on Compose v5.8.0 (ADR 0006 probe C1: a build-only service
  has no `image` key, `mem_limit` is a byte string, `bind.selinux` = `z`):

```bash
CCHECK() { docker compose config --format json | python3 infra/compose_check.py; }
```

Reference logic of `infra/compose_check.py` (the builder may restructure it; the checks and output format are binding):

```python
import json, sys
c = json.load(sys.stdin); bad = 0; oneshot = {"connect-init", "minio-init"}
for n, s in sorted(c["services"].items()):
    m = []
    r = s.get("restart", "")
    if n in oneshot:
        m += [] if r.startswith("on-failure") else ["restart"]
    else:
        m += [] if r == "unless-stopped" else ["restart"]
        m += [] if s.get("healthcheck") and not s["healthcheck"].get("disable") else ["healthcheck"]
    m += [] if s.get("mem_limit") else ["mem_limit"]
    lg = s.get("logging", {})
    m += [] if lg.get("driver") == "json-file" and "max-size" in lg.get("options", {}) else ["logging"]
    m += [] if list(s.get("networks", {})) == ["platform"] else ["network"]
    m += ["port"] if any(p.get("host_ip") != "127.0.0.1" for p in s.get("ports", [])) else []
    m += ["selinux"] if any(v["type"] == "bind" and v.get("bind", {}).get("selinux") not in ("z", "Z") for v in s.get("volumes", [])) else []
    img = s.get("image") or ""; tag = img.rsplit("/", 1)[-1]
    m += ["image-tag"] if ":" not in tag or tag.endswith(":latest") or "bitnami" in img else []
    print(n, "OK" if not m else "MISSING " + ",".join(m)); bad += bool(m)
print("services=%d bad=%d" % (len(c["services"]), bad))
sys.exit(1 if bad else 0)
```

- New helper – memory per container from cgroup v2 (B3 rule, ADR 0006 §7; readable without sudo; prints numbers only):

```bash
# NONRECL <container id>: prints "<name> limit_mib nonreclaimable_mib pct oom_kill"
# non-reclaimable = anon + kernel - slab_reclaimable (memory.stat); oom_kill from memory.events
NONRECL() { local id; id=$(docker inspect -f '{{.Id}}' "$1"); local d=/sys/fs/cgroup/system.slice/docker-$id.scope
  awk -v name="$(docker inspect -f '{{.Name}}' "$1")" -v lim="$(cat "$d/memory.max")" -v oom="$(awk '$1=="oom_kill"{print $2}' "$d/memory.events")" '
    $1=="anon"{a=$2} $1=="kernel"{k=$2} $1=="slab_reclaimable"{s=$2}
    END{n=a+k-s; printf "%s %d %d %.1f%% oom_kill=%d\n", name, lim/1048576, n/1048576, 100*n/lim, oom}' "$d/memory.stat"; }
```

### Acceptance criteria

| # | Criterion | Command | Expected output |
|---|---|---|---|
| AC1 | **Compose conventions, all services** | `docker compose --env-file .env.example config -q; echo rc=$?`; `CCHECK`; `docker compose config --images \| grep -ciE ':latest\|bitnami'`; `docker compose config --images \| grep -vc ':'` | `rc=0`; one line `<service> OK` per service, `services=12 bad=0` (11 + `cdc-watchdog`), exit 0; `0`; `0` (every image has an explicit tag); `docker compose config --images` lists `mini-data-platform-{simulator,connect,consumer,spark}:1.0.0` and `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` |
| AC2 | **No anonymous volumes** | `for i in $(docker compose config --images); do echo "$i $(docker image inspect -f '{{json .Config.Volumes}}' "$i")"; done`; `N0=$(docker volume ls -qf dangling=true \| wc -l)`; `docker compose down && docker compose up -d`; wait healthy; `docker volume ls -qf dangling=true \| wc -l`; `docker compose config --volumes` | every declared `VOLUME` path of every image (postgres PGDATA; kafka ×3; schema-registry ×1; connect ×3 – ADR 0006 §4 table) is mounted by a named volume or tmpfs in compose; `N0` recorded (pre-existing dangling volumes on the host are not this project's to prune); dangling count after the cycle = `N0` (no growth); volumes `pg_data kafka_data minio_data` |
| AC3 | **Fresh clone on a cold machine** (Q1 = a: same host; project images and volumes removed; base images and other projects' build cache kept) | old stack, in the old checkout (after B0 was captured, AC15): `docker compose down -v`; `docker image rm $(docker compose config --images \| grep '^mini-data-platform-' \| sort -u)` (`--rmi local` would keep custom-tagged images, ADR 0006 B2; the unreferenced `mini-data-platform-*:latest` images of Tasks 1–4 may be removed too); `docker images --format '{{.Repository}}:{{.Tag}}' \| grep -c '^mini-data-platform-'` (record); `git clone <repo-url> <scratch>/mdp && cd <scratch>/mdp`; `git ls-files data/`; `make env`; `T0=$(date +%s)`; `docker compose up -d` (no `--build`); poll `docker compose ps -a` every 5 s; then `make cdc-status`; `docker compose logs --no-log-prefix gold \| grep -m1 'gold run status=ok'`; `docker system df`; `git status --porcelain` | none of the images that the Task 6 compose references is still present before the clone (the recorded count holds only unreferenced old tags, if kept); `data/customers.csv data/orders.csv data/products.csv` (plus `data/.gitkeep`); build + start with no further command (all 5 project images built during `up`); all long-running services `(healthy)`, `connect-init` and `minio-init` `Exited (0)`, connector + task `RUNNING`; first bronze/silver rows ≤ 5 min and first `gold run status=ok` with `fact_orders:>0` ≤ 12 min **after the build finished**; total cold time, download size and disk use recorded in the release report and README; `git status --porcelain` empty (`.env` ignored, nothing else generated in the tree) |
| AC4 | **`.env` handling (`make env`, Q2 = b)** | in the fresh clone before AC3: `docker compose up -d; echo rc=$?`; `docker compose ps -aq \| wc -l`; `docker volume ls -q \| grep -c mini-data-platform_`; `make env > <scratch>/env1.log 2>&1; echo rc=$?`; `stat -c %a .env`; `H1=$(sha256sum .env)`; `make env; echo rc=$?`; `[ "$(sha256sum .env)" = "$H1" ] && echo unchanged`; for each generated key `k` in `POSTGRES_PASSWORD MINIO_ROOT_PASSWORD SPARK_S3_SECRET_KEY MINIO_ROOT_USER SPARK_S3_ACCESS_KEY`: `S=$(sed -n "s/^$k=//p" .env); P=$(sed -n "s/^$k=//p" .env.example); printf '%s len=%s charset=%s placeholder=%s git=%s printed=%s\n' "$k" "${#S}" "$(printf '%s' "$S" \| grep -Eq '^[A-Za-z0-9-]+$' && echo ok \|\| echo bad)" "$([ "$S" = "$P" ] && echo same \|\| echo differs)" "$(git grep -lF -- "$S" \| wc -l)" "$(grep -cF -- "$S" <scratch>/env1.log)"` (values never printed); `[ "$(sed -n 's/^MINIO_ROOT_USER=//p' .env)" != "$(sed -n 's/^SPARK_S3_ACCESS_KEY=//p' .env)" ] && echo keys-differ`; `diff <(sed 's/=.*//' .env.example) <(sed 's/=.*//' .env)`; `diff <(grep -vE '^(POSTGRES_PASSWORD\|MINIO_ROOT_PASSWORD\|SPARK_S3_SECRET_KEY\|MINIO_ROOT_USER\|SPARK_S3_ACCESS_KEY)=' .env.example) <(grep -vE '^(POSTGRES_PASSWORD\|MINIO_ROOT_PASSWORD\|SPARK_S3_SECRET_KEY\|MINIO_ROOT_USER\|SPARK_S3_ACCESS_KEY)=' .env)`; `grep -E 'POSTGRES_PASSWORD\|MINIO_ROOT_USER' <scratch>/env1.log` (key names are allowed) | `rc` ≠ 0 with `required variable POSTGRES_USER is missing a value`; `0` containers; `0` volumes; first `make env` `rc=0`; `600`; second `make env` `rc=0` and prints `.env exists, kept unchanged`; `unchanged`; 5 lines: the 3 secrets `len=32`, `MINIO_ROOT_USER` and `SPARK_S3_ACCESS_KEY` `len=20` (prefix `admin-` / `spark-`), all `charset=ok`, **`placeholder=differs`** (none equals its `.env.example` value), `git=0`, **`printed=0`** (no value in the `make env` output); `keys-differ`; both `diff`s empty (same keys and order; every non-generated line byte-identical); the log names the generated keys only. After AC3's `up`: `minio-init` `Exited (0)` (`ok … spark_user=spark-…`), i.e. MinIO accepted the random keys |
| AC5 | **Stop / start keeps state; clean Postgres shutdown** (F3) | stack running ≥ 5 min; `docker compose logs -f postgres > <scratch>/pg.log &` (started **before** `down`, because `down` removes the container and its log); `SQL … cdc_op = 'r'` (below) once; `time docker compose down`; `docker compose up -d`; `docker compose logs -f postgres >> <scratch>/pg.log &`; wait healthy + 90 s; `grep -E 'database system is shut down\|not properly shut down' <scratch>/pg.log`; `SQL "SELECT count(*) FROM $(D bronze/orders) WHERE cdc_op = 'r'"` before and after; `make cdc-status`; quiet-window reconciliation | `down` ≤ 35 s and Postgres logs `database system is shut down` (no `not properly shut down` on the next start); `r` count unchanged (no new snapshot); connector `RUNNING`; spark batch ids continue (no checkpoint loss); T5-AC7 0 gaps / 0 duplicates; T5-AC9 silver = PG |
| AC6 | **Docker daemon restart** (Q7 = a; three-step hand-off, the **agent never runs sudo**) | **Step 1 – agent prepares and records the pre-state:** stack healthy and streaming ≥ 5 min; `make status > <scratch>/pre-status.txt; echo rc=$?`; `docker inspect -f '{{.Name}} {{.State.Status}} {{.RestartCount}} {{.State.StartedAt}}' $(docker compose ps -aq) > <scratch>/pre-inspect.txt`; `make cdc-status`; `KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -1`; `systemctl is-enabled docker`; the orchestrator then asks the Head of Data to run the command and waits. **Step 2 – Head of Data:** `date -u +%FT%TZ; sudo systemctl restart docker` and tells the orchestrator the printed time `T0` (optional instead: a real host reboot, same evidence). **Step 3 – agent collects the evidence** (no command typed between step 2 and the first poll result other than read-only ones): poll `docker compose ps -a` every 10 s up to 5 min after `T0`; `docker inspect -f '{{.Name}} {{.State.Status}} {{.RestartCount}} {{.State.OOMKilled}}' $(docker compose ps -aq)`; `make cdc-status`; `docker compose logs --since 10m spark gold connect \| grep -cE 'ERROR\|Exception'` (read the lines); `make status`; quiet-window reconciliation; `make test` | step 1: `pre-status` `rc=0`, `systemctl is-enabled docker` → `enabled` (recorded; if not, README prerequisite applies); step 3: all `StartedAt` later than `T0` (the restart really happened); all long-running services `(healthy)` within ≤ 5 min after `T0` with **no state-changing command typed** (watchdog actions allowed and logged); `make status` `rc=0`; one-shots still `Exited (0)` and did not re-run destructively; connector + task `RUNNING`; per-service restart counts recorded (a few exit-and-restart cycles while dependencies come up are allowed; no crash loop after 5 min); 0 OOM; reconciliation exact; `make test` ALL PASS. The release report records `T0`, who ran the command, pre/post inspect files and whether a real reboot was also done |
| AC7 | **Failure-mode matrix on the final stack** (re-run, existing ACs referenced) | (1) `docker compose restart postgres` (T2 AC15); (2) `docker compose stop postgres`, 90 s, `start postgres` (T2 AC23); (3) `restart kafka schema-registry` (T5 AC16c); (4) `restart connect` (T2 AC13); (5) `restart minio` (T5 AC16b); (6) spark hard kill with a batch in flight (T5 AC15) then `docker compose start spark`; (7) gold run killed (T5 AC15b); after each: wait ≤ 3 min, `docker compose ps`, `make cdc-status`, `make status`; at the end quiet-window reconciliation + T5-AC13 (no window twice) | every row back to healthy + flowing ≤ 3 min, `make status` `rc=0`; row (2): the task is `RUNNING` again ≤ 2 min after Postgres is healthy with **no command typed**, and the watchdog logged its detection and restart lines (`make cdc-restart` stays the documented manual fallback); row (6) the release states whether the kill hit a batch in flight; end: 0 gaps, 0 duplicates in bronze, silver = PG, no window twice |
| AC8 | **Watchdog does not hide real failures** (F4) | `docker compose logs cdc-watchdog` over the AC7 run; persistent failure per ADR 0006 §2 "AC8 mechanism" (`docker compose stop cdc-watchdog postgres`; wait until the task is `FAILED`; run a one-off watchdog with short backoff, e.g. `WATCHDOG_BACKOFF_MAX_SEC=15`, while Postgres stays down so each attempt really fails; then `docker compose start postgres cdc-watchdog`); `docker compose ps cdc-watchdog`; `docker stats --no-stream cdc-watchdog` | log lines with prefix `<UTC> cdc-ctl: watch:` – `started …`, `FAILED detected …`, `restart attempt k/6 …`, `recovered after k attempt(s)`; no periodic line while everything is RUNNING (one `watch: state …` line at start and per state change; liveness = healthcheck); after 6 failed attempts: one `ERROR: watch: giving up after 6 attempts connector=… connector_state=… task0=… error=<class>` line, no further restarts until the state changes, then `re-armed`; after Postgres is back, the service heals the task (≤ 20 s per ADR 0006 §2); never restarts a RUNNING task; `(healthy)`; memory ≤ 32 MiB limit (≤ 64 MB N1) |
| AC9 | **Status overview** (F7, statuses and exit codes per `## Data model` D2) | (a) `time make status; echo rc=$?` on the healthy, streaming stack; (b) `docker compose stop consumer; make status; echo rc=$?; STATUS; echo rc=$?; docker compose start consumer` (`STATUS` = `COMPOSE="docker compose" BUCKET=lake python3 infra/status/status.py`: GNU make turns every failing recipe into exit 2, so the exact code 1 is checked on the script); (c) `docker compose stop simulator`, wait 3 min, `make status; echo rc=$?; STATUS; echo rc=$?`, `docker compose start simulator`; (d) `SIM_MAX_EVENTS=20 docker compose up -d --force-recreate simulator`, wait until its log shows `reached SIM_MAX_EVENTS` + 3 min, `make status; echo rc=$?`, then `docker compose up -d --force-recreate simulator` and check `docker compose exec simulator env \| grep SIM_MAX_EVENTS` = `SIM_MAX_EVENTS=0`; (e) `make status \| grep -cF '@example.com'` | (a) one line per service (state, health, restarts, OOM), inits `exit 0`, connector `OK`, `cdc heartbeat` `OK`, every bronze/silver/order-flow line `OK flowing` or `OK idle`, `gold (batch)` `OK`, summary line, `rc=0`, ≤ 30 s; (b) the consumer line `DOWN`, `make status` `rc=2` and `STATUS` `rc=1`, the summary names `consumer`; (c) every bronze/silver/order-flow line `OK idle` (not `STALE`), `cdc heartbeat` `OK`, only the **simulator service line** `DOWN`, `make status` `rc=2` and `STATUS` `rc=1` because of that line alone; (d) simulator line `OK` with `activity=idle (SIM_MAX_EVENTS reached)`, every data line `OK idle`, `rc=0`; (e) `0` |
| AC10 | **Limits and log rotation in effect, memory fits** (measurement rule = ADR 0006 B3 / §7) | `docker inspect -f '{{.Name}} {{json .HostConfig.LogConfig}} {{.HostConfig.Memory}}' $(docker compose ps -aq)`; `docker stats` sampler (5 s) during `make test` (recorded as in T5-AC21); for every container with a `docker stats` peak ≥ 90 % of its limit, and for the whole-stack figure: `for c in $(docker compose ps -q); do NONRECL "$c"; done` at the peak (or right after `make test`); `docker inspect -f '{{.Name}} {{.State.OOMKilled}}' $(docker compose ps -aq)` | every container `json-file` with `max-size 10m`, `max-file 3`, `Memory` > 0; **a service passes if its non-reclaimable memory (`anon + kernel − slab_reclaimable` from cgroup `memory.stat`) is < 90 % of `mem_limit` AND `memory.events oom_kill = 0` AND `OOMKilled=false`** (a `docker stats` value ≥ 90 % alone is not a failure – it includes reclaimable slab / page cache, e.g. spark 90.3 % = 77 % non-reclaimable, minio 85–94 % ≈ 45 %); the `memory.stat` breakdown is attached for every service ≥ 90 % by `docker stats`; whole stack: sum of non-reclaimable at the simultaneous peak ≤ 6 GB; ADR 0005's spark escalation to `2560m` only on non-reclaimable ≥ 90 % |
| AC11 | **Disk growth measured** (real usage, not apparent size – ADR 0006 §11) | at T0 and T0 + ≥ 1 h of normal running: `docker compose exec -T kafka du -s /var/lib/kafka/data`; `docker compose exec -T postgres du -s /var/lib/postgresql/data`; `MC du --depth 1 local/lake`; (`docker system df -v` may be recorded for comparison only – it reports Kafka's sparse index files, 1.8 GB apparent vs. 22 MB real); per container `docker compose logs --no-log-prefix <svc> \| wc -c` | sizes at both times in the release report; growth per hour and extrapolated per day/week per volume in README "Operations" with the manual action `make lake-optimize` and its recommended cadence (Q8 = a); every container log ≤ 30 MB by construction (AC10) |
| AC12 | **README "Deploy from scratch" works verbatim** | the release engineer runs AC3/AC4 by copying every command block of the section from the fresh clone; `grep -nE '_To be completed\|comes in Task 6\|Current scope' README.md` | every command runs unedited (placeholders such as `<repo-url>` excepted) and prints what the section says; the section lists all F11 (2) prerequisites incl. minimum versions, disk, host tools; grep finds nothing |
| AC13 | **README "Architecture" matches compose** | `docker compose config --services \| while read s; do printf '%s %s\n' "$s" "$(grep -c "\`$s\`" README.md)"; done`; compare the table's image:tag, ports, `mem_limit` with `docker compose config --images` / `ps --format '{{.Name}} {{.Ports}}'` | every service ≥ 1; diagram shows simulator → Postgres → Debezium/Connect → Kafka (+ SR) → Spark → MinIO bronze/silver/gold (+ consumer, gold job, init jobs); table values identical to compose |
| AC14 | **README "Operations" and "Known limitations"** | `grep -nE '^## (Operations\|Known limitations)' README.md`; read; spot-run three runbook rows (e.g. the Postgres-stop row, disk row, reset row) | failure-mode table covers every AC7 row + disk full + `minio-init`/`connect-init` failed + unhealthy service; healthcheck table (F5); maintenance cadence; where state lives; Known limitations has the F11 (5) items; spot-run rows behave as written |
| AC15 | **No regression, no data-contract change** (F13, `## Data model` D1) | **Precondition – B0 captured at the very start of Build:** from the currently running Task 5 stack (`main` 9c8b79e images), **before** any Task 6 image or compose change is deployed on it and before AC3's `down -v` / image removal, run `infra/fingerprint.sh` (read-only, ADR 0006 §12 step 0) to record the D1 runtime fingerprints C1 (PG catalog), C2 (topics + configs), C3 (subjects + schema sha256), C5 (per Delta table schema sha256 + `DESCRIBE DETAIL` format/partitionColumns/properties), C6 (`_checkpoints` layout) into `docs/handovers/task-6-evidence/b0/` (structure only, no row values, no secrets). **On the final Task 6 stack:** capture B1 the same way into `docs/handovers/task-6-evidence/b1/`; `diff -r docs/handovers/task-6-evidence/b0 docs/handovers/task-6-evidence/b1`; E0 static check: `git diff --stat main -- simulator ':(exclude)simulator/tests' consumer spark/app spark/conf spark/jars.lock connect/shop-postgres-cdc.json data` and `git diff --name-status main -- simulator/tests`; then `make check`; `make unit-test`; `make spark-test`; `make consumer-test`; `make test`; `make test-ac13`; `make test-ac14` | B0 exists and its timestamp is before the first Task 6 deploy (release report states when and from which images it was taken); `diff -r` prints nothing (C1, C2, C3, C5, C6 equal; the only tolerated C5 difference is the one D1 names – a nullable column at the end from a B0 test history, never from Task 6); E0 first command prints nothing (no change to simulator runtime code, consumer, Spark app/conf/jars, connector config, seed data); E0 second command shows only `A` lines (new F14 test files); all make targets exit 0; `make test` `SMOKE TEST: ALL PASS` (38/38 or more); unit tests: 83 spark + consumer + simulator (53 + ≥ 7 F14 tests) all OK, `unit-test: simulator=0 consumer=0 spark=0`. Changes to `simulator/Dockerfile`, `.dockerignore`, `requirements.txt` only with an ADR 0006 reason and no change to installed runtime dependencies (D1) |
| AC16 | **CI** (F10) | `ls .github/workflows/`; PR checks of the Task 6 PR (`gh pr checks` or the PR page); `grep -nE 'uses: .+@' .github/workflows/*.yml`; `grep -nE 'secrets\.' .github/workflows/*.yml`; the CI log of job `unit-python` | one workflow `.github/workflows/ci.yml` with jobs `check`, `unit-python`, `unit-spark`; all checks green on the PR; every action pinned (checkout by SHA); runner label pinned (not `ubuntu-latest`); no `secrets.` reference; the `unit-python` log shows `test_advance_status_db` **ran** (not skipped) and passed; if the O10 fallback leaves the Spark tests out of CI, the README/ADR says so |
| AC17 | **Make entry points** | `make`; `make help`; `make -n unit-test check simulator-test` | bare `make` prints the help (default goal) and starts nothing; every target listed with its description; `unit-test` runs `simulator-test` (F14 via `infra/simtest/run.sh`), `consumer-test`, `spark-test` sequentially in containers (no host Python for the tests); `check` offline |
| AC18 | **No secrets / PII in new outputs** | T5-AC22 extended to the logs of `cdc-watchdog`, the `make simulator-test` output (`SIMTEST_PG_PASSWORD` never printed), `make status` and `make env` output; `git grep -nF -- "$S"` for each secret read from the container env | `0` everywhere |
| AC19 | **`advance_status` SQL path under automation, without the stack** (F14) | with the platform stack **stopped** (`docker compose stop`) to prove independence: `make unit-test 2>&1 \| tee <scratch>/ut.log; echo rc=$?`; `grep -E 'test_advance_status_db\|Ran [0-9]+ tests\|OK\|skipped\|unit-test:' <scratch>/ut.log`; `make simulator-test`; afterwards `docker ps -a --format '{{.Names}}' \| grep -c mdp-simtest`, `docker volume ls -qf dangling=true \| wc -l` vs. before; on a bare host without a database: `python3 -m unittest simulator.tests.test_advance_status_db -v`; `docker compose start` | `rc=0`, `unit-test: simulator=0 consumer=0 spark=0`; the simulator suite runs 53 existing + ≥ 7 new tests (D4 cases (1), (2), (3), (4), (5a), (5b), (6)) **run and OK, 0 skipped** inside `make unit-test`; (5b) asserts the `tick()` → `new_order` fallback (Task 1 nit 1 pinned); the stack's `pg_data` was not used (stack stopped, its Postgres untouched); `0` `mdp-simtest` containers and no new dangling volume left over (tmpfs database); on the bare host the module reports the tests as `skipped` with a reason naming the missing test database or `psycopg` (exit 0); the same tests run and pass in CI (AC16) |

### Non-functional requirements

| # | Requirement |
|---|---|
| N1 | **Proportional scope**: no new heavy component; at most one small new long-running service (watchdog, ≤ 64 MB), the F14 test database only during test runs, and no monitoring stack; stack peak stays ≤ 6 GB (T5 N4). |
| N2 | **Conventions** (CLAUDE.md, T5 N2) apply to every service including new ones; pinned tags everywhere, including local builds. |
| N3 | **Deploy time**: after images are built – all healthy ≤ 2 min, bronze/silver ≤ 5 min, gold facts ≤ 12 min; cold build time measured and documented (no fixed target – depends on bandwidth). |
| N4 | **Recovery**: single-service restart/outage → healthy and flowing ≤ 3 min without a command (per the AC7 matrix); daemon restart/reboot ≤ 5 min. |
| N5 | **Delivery** unchanged: no CDC event lost, exactly-once into bronze/silver/`agg_order_flow_1m`, gold idempotent – across every recovery test. |
| N6 | **Idempotency**: `docker compose up -d`, `make up`, init jobs, `make env`, `make status`, `make check` can run any number of times without side effects. |
| N7 | **Security** unchanged or better: loopback-only ports, no new exposed port, no `docker.sock` mount (Q4 = a), secrets never printed. |
| N9 | **Test speed**: `make unit-test` including the F14 database test finishes in a few minutes on a warm image cache (the Spark suite dominates, ~2.5 min); the F14 part alone ≤ 1 min including database start-up. |
| N8 | **Documentation is executable**: every README command block in the touched sections runs verbatim (AC12–AC14). |

### Operations / refresh
- Refresh and latency of the data unchanged (T5: bronze/silver ≤ 30 s, gold ~5 min).
- Availability: `restart: unless-stopped` for all long-running services; Docker service enabled at boot; automatic
  connector recovery by the watchdog (Q3 = a); table maintenance by hand, `make lake-optimize` (Q8 = a).
- Build/Release order (orchestrator schedules it, ADR 0006 §12): **step 0 of Build = the data-engineer writes
  `infra/fingerprint.sh` and captures B0 from the running Task 5 stack into `docs/handovers/task-6-evidence/b0/`**
  (AC15 precondition, `## Data model` D1) – before any Task 6 deploy and before AC3's `down -v` / image removal; then
  Build; Release runs AC3 (fresh clone) → AC4/AC5/AC7 → AC6 hand-off with the Head of Data → B1 + AC15 → `make test`.
- Monitoring: healthchecks + `make status` (Q5 = a) + logs; **no alerting** (single-user demo; stated in Known limitations).
- Runbook (devops-engineer → README "Operations" + `docs/handovers/task-6-release.md`): deploy, verify, stop/start,
  status, every AC7 failure row, disk full, init job failed, unhealthy service, maintenance, reset levels
  (`make gold` → `make spark-reset` → `make clean-start`), upgrade notes, rollback (= previous tag + clean start).

### Out of scope (Task 6)
- New data features, gold tables, or changes to data contracts (F13).
- Monitoring/alerting stack (Prometheus, Grafana, Alertmanager), on-call; Kubernetes; multi-node Kafka/MinIO; TLS,
  SASL, ACLs; backups of volumes.
- Rebuilding silver/gold from bronze without Kafka; `RESET_DATA` generation handling (T5 Q10).
- Hosts other than Linux x86_64 (macOS, Windows/WSL, arm64) – documented as untested.
- Replacing MinIO (archived upstream, CVE-2026-41145 / CVE-2026-40344 unfixed in open source) – mitigated by random
  access keys, residual risk accepted by the Head of Data (B1 = a, R16).

### Risks

| # | Risk | Impact | Mitigation / owner |
|---|---|---|---|
| R1 | Docker ignores `depends_on` on a daemon restart; a client hits a permanent failed state (e.g. connector task FAILED, Connect worker exits before Kafka) | stack not flowing after reboot | F6 + AC6 test; watchdog (F4); architect reviews each service's start-up tolerance |
| R2 | Watchdog restart loop hides a non-retriable error | silent data stop | F4 bounded attempts + ERROR line (AC8) |
| R3 | Cold build depends on Docker Hub, quay.io, Maven Central, `packages.confluent.io`, PyPI, GitHub, `proxy.golang.org` | build fails on a new machine / days later | measured in AC3; README lists the hosts; artefacts are pinned and checksummed (fails loudly, never silently different) |
| R4 | New `mem_limit` on postgres/simulator too tight | OOM kill under load | limits from measurements (ADR 0006 §7: postgres 512m, simulator 128m); AC10 non-reclaimable < 90 % and `oom_kill = 0` |
| R5 | Fixed project `name:` → a fresh clone shares the old stack's volumes/containers | clean-machine test is not clean, or wipes the user's running stack | AC3 runs `down -v` + `docker image rm` of the project images first, on purpose (after B0); README note |
| R6 | Unedited placeholder secrets in `.env` | weak secrets; T5-AC22 FAIL | `make env` (F1, AC4) |
| R7 | Host `umask 077` makes `data/` / `connect/` unreadable for container users | simulator exit 2 / connect-init fails on a fresh clone | confirmed (ADR 0006 probe U1); README prerequisite (default umask 022 or `chmod -R a+rX data connect`) + Common problems row |
| R8 | Old Docker Engine / Compose lacks `start_interval` or `service_completed_successfully` | compose error or ignored setting | minimum versions in prerequisites: Docker Engine ≥ 25.0, Compose plugin ≥ v2.24.1 (ADR 0006 §10) |
| R9 | MinIO lake fills the disk over days (small files, no automatic `VACUUM`) | write failures in spark/gold | F8 measured growth + documented manual cadence (Q8 = a) |
| R10 | Compose changes for Task 6 break earlier behaviour | regressions | AC15 full regression; F13 scope guard |
| R11 | CI runner limits (Spark image ~2 GB build, time) | slow or flaky CI | F10: static checks + unit tests only, no full-stack E2E; Spark tests may be left to local `make unit-test` if recorded in ADR 0006 |
| R13 | F14 test touches a real database: flaky start-up, port clash, or – worst case – runs against the stack's Postgres | false failures; damage to `pg_data` | ADR 0006 §1: own project `mdp-simtest`, tmpfs database, no host port, not on the platform network, healthcheck wait, `down -v` before and after; `SIMTEST_PG_HOST=postgres` refused; the test errors out if its tables already exist; AC19 runs with the stack stopped |
| R15 | B0 not captured before the Task 6 deploy or AC3's `down -v` (the Task 5 release recorded no fingerprints) | "no data-contract change" (F13) cannot be proven at runtime | B0 capture = first Build step (operations, AC15 precondition); if it is missed, the only fallback is to redeploy `main` 9c8b79e on a scratch project and capture B0 there – costs one extra clean start |
| R16 | **CVE-2026-41145 / CVE-2026-40344** (CVSS 8.8) in every MinIO release `RELEASE.2023-05-18` … before `RELEASE.2026-04-11T03-20-12Z`, incl. our pinned `RELEASE.2025-10-15T17-29-55Z`: anyone who knows a valid access key can write objects into the buckets that key can write to, without the secret; the fix exists only in commercial MinIO AIStor (open source archived). Today's keys are the public `.env.example` defaults `admin` / `spark-lake` | lake tables or checkpoints overwritten / poisoned by a local process | **Accepted residual risk (Head of Data, B1 = a, 2026-11-28).** Mitigation: `make env` generates random `MINIO_ROOT_USER` / `SPARK_S3_ACCESS_KEY` (F1, AC4) so no valid key is public; ports loopback-only; synthetic data; Upgrading note for existing `.env` files (F11 (3)); stated in Known limitations. Replacing MinIO stays out of scope |
| R14 | Head of Data not available when the Release reaches AC6 | release blocked or AC6 left out | the orchestrator announces the hand-off early; the rest of the release continues; AC6 is the last state-changing step before `make test` |
| R12 | Release test matrix is long (fresh clone + AC5–AC7 + `make test` ≈ 2 h) | agent time limits, partial evidence | run long steps in the background (T5 orchestrator lesson); evidence per AC in the release report |

---

## Definition of ready (checklist)

- [x] Block 1 Business goal and KPIs – filled, measurable targets
- [x] Block 2 Data needed and availability – have / to build / does not exist; F1–F14 for the gaps only
- [x] Block 3 Quality and sensitivity – known problems, PII in new outputs, secrets, retention
- [x] Block 4 Model suggestion – no data-contract change; operational signals and F14 test data for the modeler
- [x] Block 5 Acceptance and operations – AC1–AC19 with commands and expected output, NFRs N1–N9, runbook items, out of scope, risks R1–R16
- [x] Upstream exists and is released (Tasks 1–5 PASS, merged to `main` 9c8b79e)
- [x] Nothing contradicts `docs/TASKS.md` or `CLAUDE.md` (the `:z` deviation from `:Z` is the existing, justified ADR 0001 amendment)
- [x] Open questions Q1–Q10 answered by the Head of Data (2026-11-28)
- [x] `## Data model` filled by the data-modeler (D1 no-change contracts + evidence, D2 freshness signals, D3 inventory, D4 F14 test data; issues I1–I8)
- [x] ADR 0006 by the data-architect (`docs/adr/0006-task-6-automation-reliability.md`); its spec-text blockers B1
      (Head of Data: (a), random MinIO access keys + accepted CVE residual risk), B2 and B3 and the §14 notes are
      applied to this spec (2026-11-28)
- [x] Design approved by the Head of Data (2026-11-28)

## Head of Data decisions (2026-11-28)

| # | Decision | Effect in this spec |
|---|---|---|
| Q1 | **(a)** clean machine = same host, `down -v` + removal of the project images (`docker image rm`, ADR 0006 B2 – the question's `--rmi local` keeps custom-tagged images), fresh `git clone` in a new directory, build with no project images | F1, AC3, R5 |
| Q2 | **(b)** `make env` generates `.env` with random secrets, never overwrites, mode 600; no secret defaults in compose | F1, AC4, block 3, R6 |
| Q3 | **(a)** connector watchdog (reuse curl image + `cdc-ctl.sh`), bounded backoff, gives up loudly | F4 (on), AC7 row 2, AC8, F13 |
| Q4 | **(a)** unhealthy containers: accept and document; no autoheal, no Docker socket | F5, N7 |
| Q5 | **(a)** `make status` | F7 (on), AC9, block 4, `## Data model` |
| Q6 | **(a)** GitHub Actions on PRs: `make check` + unit tests, no full-stack E2E | F9, F10 (on), AC16, R11 |
| Q7 | **(a)** Docker daemon restart as the reboot proxy, **run by the Head of Data** (`sudo systemctl restart docker`) when the orchestrator asks during Release; the agent prepares and records the pre-state, then collects the evidence. A real reboot stays optional | F6, AC6 (three-step hand-off), R14 |
| Q8 | **(a)** lake maintenance stays manual (`make lake-optimize`) with measured growth and a recommended cadence | F8, AC11, R9 |
| Q9 | **(a)** Debezium keeps the superuser login; accepted risk stated in Known limitations | F11 (5), F13 |
| Q10 | **(a)** README: rewrite Deploy from scratch, add Architecture, Upgrading, Operations, update Known limitations; task sections stay | F11 |
| New | **Automated test of the simulator's `advance_status` SQL path** (Task 1 review nit 7 / R2-3), without the full stack, in `make unit-test` and CI; the disposable-database mechanism was an architect design point (decided in ADR 0006 §1: `infra/simtest/`) | F14 (new), F9, F10, F13, AC15–AC17, AC19 (new), N9, R13 |
| B1 (ADR 0006) | **(a)**, 2026-11-28: `make env` also randomises `MINIO_ROOT_USER` (`admin-` + 14) and `SPARK_S3_ACCESS_KEY` (`spark-` + 14), 20 alphanumeric characters each; CVE-2026-41145 / CVE-2026-40344 accepted as residual risk (random keys, loopback-only, synthetic data); MinIO is not replaced | F1, AC4, block 3, F11 (3) Upgrading + (5) Known limitations, R16, Out of scope, discovery F |
| Design | **APPROVED** by the Head of Data, 2026-11-28 (spec + `## Data model` + ADR 0006) | Status READY; next = Build step 0 (B0 capture) |

FYI (no spec change): the orchestrator clarified ADR 0002 line 47 (the lab's `publication.autocreate.mode=filtered`
vs. our `all_tables`).

## Open questions for the Head of Data (answered 2026-11-28, see above; kept for traceability)

| # | Question | Options | Analyst recommendation |
|---|---|---|---|
| Q1 | **What counts as a "clean machine" for the release test?** | (a) Same host: `docker compose down -v --rmi local` on the old stack (project images and volumes gone, shared base images and build cache of other projects kept), fresh `git clone` into a new directory, build with no project images. (b) (a) + `docker builder prune -a` and removal of the base images (a truly cold cache; also wipes cache of the user's other projects). (c) A fresh VM / new user account. | **(a).** Proves the repo, the init jobs and the docs from zero without damaging the owner's other Docker work; download sizes of the base images are documented from their manifests. (c) is the gold standard but costs a VM. |
| Q2 | **How does a newcomer get a `.env`?** | (a) Keep `cp .env.example .env` + edit; add a preflight (in `make up`) that stops and names variables still holding a placeholder. (b) `make env`: creates `.env` from `.env.example` with random secrets if it does not exist (never overwrites, mode 600); README step 2 = `make env`; plain `docker compose up -d` still fails loudly without `.env`. (c) Defaults in compose so `docker compose up -d` works with no `.env` at all. | **(b).** One command, strong secrets, T5-AC22 passes out of the box, and the "fail loudly" contract stays. (c) would bake known secrets into git and contradict the CLAUDE.md "no secrets" rule. |
| Q3 | **Connector task `FAILED` after a Postgres stop (T2 L2)** | (a) Small watchdog service (curl image + `cdc-ctl.sh watch` mode): checks every ~60 s, restarts only FAILED instances with backoff, gives up loudly after N attempts. (b) Visibility only: `make status` / the Connect healthcheck show the FAILED task; recovery stays `make cdc-restart`. (c) Unchanged: documented manual `make cdc-restart`. | **(a).** ADR 0002 already deferred "the automatic watchdog" to Task 6; it closes the only known failure that needs a human, reuses existing code, ≤ 64 MB. |
| Q4 | **Unhealthy containers are not restarted by Docker** | (a) Accept and document: services already exit on fatal errors (spark dead query, simulator DB loss, gold timeouts) and the restart policy handles that; healthchecks gate start-up and feed `make status`. (b) Add an autoheal sidecar (third-party image, needs the Docker socket = root-equivalent access). | **(a).** (b) adds a privileged component for a failure we have never observed. |
| Q5 | **One-command status overview?** | (a) `make status`: services, inits, connector/task, restarts/OOM, pipeline freshness; read-only, ≤ 30 s, exit code = overall health. (b) Keep `make ps` + `make cdc-status` + logs; document them together. (c) A monitoring stack (Prometheus/Grafana). | **(a).** Cheap (shell + existing signals), makes "operate" demonstrable (lecture stage 6 "monitor freshness, errors"); (c) is out of proportion. |
| Q6 | **CI?** | (a) GitHub Actions on PRs: `make check` (compose config with `.env.example`, convention check, shell syntax) + unit tests of simulator, consumer and spark in their images. (b) (a) + the full-stack smoke test on the runner (~20–30 min, RAM-tight, flaky risk). (c) No CI; local `make check` + `make unit-test` only. | **(a).** "Automation checks the rules" (lecture slide 22) at low cost; full E2E stays the release engineer's clean-start test. If the Spark image build makes CI too slow, the architect may limit CI to static checks + simulator/consumer tests and record it. |
| Q7 | **How is reboot robustness proven?** | (a) `sudo systemctl restart docker` as the reboot proxy (same restart path: no `depends_on` order), run once by the human (agents have no sudo) with the agent collecting evidence. (b) A real host reboot by the human, evidence collected afterwards. (c) Not tested; documented as not proven. | **(a)**, plus (b) optionally if the owner wants. The Task 4 checkpoint corruption shows this path matters; (a) is quick and repeatable. |
| Q8 | **Lake table maintenance** (Task 5 Q9: "Task 6 candidate") | (a) Stay manual (`make lake-optimize`), with the measured growth and a recommended cadence in the runbook. (b) Scheduled: the gold service runs `OPTIMIZE`/`VACUUM` e.g. daily, stopping/coordinating with the streaming writer (single-writer rule). (c) Delta auto-compaction table properties on the writers *(verify support in Delta 3.2.1)* + manual `VACUUM`. | **(a).** Demo volumes are small (hundreds of MB/day); (b) touches the single-writer guarantees of ADR 0005 and needs a new concurrency design late in the semester. |
| Q9 | **Dedicated Debezium DB role (ADR 0002 D4, deferred to Task 6)** | (a) Keep the accepted risk (superuser, loopback, synthetic data), state it in Known limitations. (b) Implement: replication role with `SELECT` on the 3 tables, publication created once by an init SQL step, `publication.autocreate.mode=disabled`, new `DEBEZIUM_DB_PASSWORD`. | **(a).** (b) changes Task 1/2 contracts and the `RESET_DATA` publication behaviour (ADR 0002 §6) and needs a full CDC regression, for little benefit in a loopback demo. |
| Q10 | **README restructuring depth** | (a) Rewrite only "Deploy from scratch", add "Architecture", "Upgrading", "Operations", update "Known limitations"; keep the task deep-dive sections in place. (b) Full restructure: short README (overview, deploy, verify, operate) and move per-task sections into `docs/runbook/*.md`. | **(a).** Meets the course guide with less risk; the deep-dive sections were verified verbatim in earlier releases (T5 AC20) and moving them would break links and that evidence. |

Technical points left to design (not questions for the Head of Data) → `data-architect` (ADR 0006): tag scheme for
local builds (and whether `spark:task5` is renamed); mechanism of F3 (depends_on vs. a stop hook); how `minio`/`spark`
behave when MinIO comes up late after a daemon restart; watchdog interval/backoff/N and whether it is a new service or
a mode of an existing one; status implementation (no JVM); `make env` implementation (no secret ever echoed);
CPU-limit decision; CI runner/image caching and whether the Spark tests run in CI; mem limits for
postgres/simulator/connect-init from measurements; covering image `VOLUME`s (named volume vs. tmpfs, e.g. Connect
`/kafka/data`, `/kafka/logs`); **F14 disposable database** (throwaway `postgres:16.16-trixie` via `docker run` /
`compose run` under a scratch project, a GitHub Actions service container, or another option; how the simulator tests
get `psycopg` and the test files – today `simulator/.dockerignore` excludes `tests/` from the image – e.g. a read-only
mount into a `compose run` of the simulator image; the skip rule; the guard against a non-empty database).
**All decided in ADR 0006** (2026-11-28): tags `:1.0.0` (§4), F3 = `depends_on` (§6), late MinIO = exit-and-restart
(§6), `cdc-watchdog` with `cdc-ctl.sh watch` (§2), status in `infra/status/*` (§3), `infra/make_env.py` (§5), no CPU
limits (§4), CI jobs (§9), limits (§7), image `VOLUME`s via tmpfs (§4), F14 via `infra/simtest/` + `SIMTEST_PG_*`
(§1). Where an earlier line of this spec differs, ADR 0006 wins.
