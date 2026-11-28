# Task 6 – Automation & reliability: deploy from scratch, survive restarts, operate it

| | |
|---|---|
| Author | `analyst` (stages 1 Discover, 2 Specify), 2026-11-28 |
| Status | **READY** – Head of Data answered Q1–Q10 on 2026-11-28: all as recommended (Q1 a, Q2 b, Q3 a, Q4 a, Q5 a, Q6 a, Q7 a – the Head of Data runs the daemon restart, a real reboot stays optional – Q8 a, Q9 a, Q10 a), plus a new item F14 / AC19 (automated test of the simulator's `advance_status` SQL path, closes Task 1 review nit 7 / R2-3). See "Head of Data decisions" |
| Branch | `task-6-automation-reliability` (from `main` 9c8b79e, Tasks 1–5 merged) |
| Course guide | `docs/TASKS.md` Task 6: "Fully automated docker-compose.yml with all services", "Updated documentation on how to deploy the project from scratch" |
| CLAUDE.md DoD | "`docker compose up -d` from a clean machine brings up everything, including bucket creation and connector registration; healthchecks, named volumes, one network, checkpoints, restart policies; README 'Deploy from scratch'" + conventions (pinned tags, never bitnami / `:latest`, healthcheck, `restart: unless-stopped`, named volumes, `:z`/`:Z` bind mounts, config only from env, no secrets) |
| Lectures | `reference/lecture-02-*` stage 5 Release ("CI/CD, test and prod environments, approvals"; release package = "reviewed code, tests, configuration, runbook"), stage 6 Operate ("monitor freshness, errors …; fix incidents"), slide 22 ("lint, unit and data tests … automation checks the rules, people check the logic"); `reference/lecture-01-*` DevOps/DataOps role ("automation, monitoring, security"; "metrics, logs, SLAs; data freshness; incident response") |
| Depends on | Tasks 1–5 released PASS (`docs/handovers/task-{1..5}-release.md`); ADR 0001–0005; open items carried forward to "Task 6" in ADR 0002 (§O5 / §7 watchdog, §10 D4 role), ADR 0003 (logging anchor, CPU limits), ADR 0005 (MinIO archived, re-evaluate), Task 2 release L1/L2, Task 5 release (AC15 not re-run), agent log (reboot) |
| Next stage | `data-modeler` (short `## Data model`: confirm no data-contract change; define the freshness signals of `make status`, Q5 = a) → `data-architect` (ADR 0006: compose hardening, watchdog, status, CI, `make env`, limits, the `advance_status` test database) |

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
| Named volumes | **Done** for state | `pg_data`, `kafka_data`, `minio_data`; `connect` `/kafka/config` = tmpfs | *(verify)* the Debezium image declares more `VOLUME`s (`/kafka/data`, `/kafka/logs`; T2 release mentions `connect-service.log` "in an anonymous volume"): anonymous volumes are left dangling after every `down` + `up` (F2, AC2) |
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
| Host state | UID: containers run as 10001 (simulator), 100 (curl), 1000 (minio), 185 (spark); bind mounts are read-only, so only "world-readable" matters. A clone made under `umask 077` gives `0600` CSVs that the simulator cannot read *(verify)*. SELinux handled by `:z`. Ports configurable. Docker group documented | Document umask/permissions; prerequisites lack **minimum Docker Engine / Compose versions** (`start_interval` in the kafka healthcheck needs a recent engine *(verify: Engine ≥ 25)*), **disk space**, and the **host tools** `make test` needs (`bash`, `python3`) (F11) |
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
files kept until `VACUUM`; only manual `make lake-optimize`), anonymous Connect volumes *(verify)*, Postgres `orders`
(delivered orders are kept; small). No measured per-day figure exists (F8, AC11).

### E. Operability

| Item | State | Gap |
|---|---|---|
| One-command entry points | `make up/down/reset/clean-start/ps/logs/test/cdc-*/spark-*/gold/lake-*` | no `make help` (targets have `##` comments but nothing prints them); no single "all unit tests" target; simulator unit tests run only on the host Python (tests are excluded from the image, no make target) (F9) |
| Health overview | `make ps` + `make cdc-status` + `make gold-logs` + Spark UI, separately | no one-command status that also shows connector/task state, init exit codes, restarts/OOM and pipeline freshness (Q5) |
| Runbook | spread over 5 README task sections and 5 release reports | no single Operations section / failure-mode table (F11) |
| Verification by a newcomer | `make test` (~9–12 min, needs ≥ 5 min of streaming, stops the simulator 60 s) | works; document host needs (`bash`, `python3`) and the order "deploy → wait → `make test`" in Deploy from scratch |
| CI | none (no `.github/`) | lecture slide 22 "automation checks the rules" (Q6 = a → F10) |
| Simulator DB code under test | 46 unit tests cover config, inference, CSV planning and rules only; `db.py` / `simulation.py` have no automated test. Task 1 review nit 7 / R2-3: "the SQL path of `advance_status` is still untested by automation" | F14, AC19 (Head of Data addition) |

### F. Open items carried forward (and what this spec does with them)

| Item | Source | Proposal |
|---|---|---|
| Connector watchdog + alerting | ADR 0002 §O5, §7; T2 L2; T3/T4/T5 releases | watchdog: F4 (Q3 = a); alerting: out of scope (Known limitations) |
| Connect stops after Postgres (clean shutdown) | T2 L1 | F3 |
| Dedicated Debezium DB role instead of the superuser (D4) | ADR 0002 §10 | stays an accepted risk, documented (Q9 = a) |
| `advance_status` SQL path untested | Task 1 review nit 7, R2-3 | F14, AC19 |
| Guard miss in `advance_status` falls back to `new_order` instead of "skipped" | Task 1 review round-1 nit 1 (code still returns `False`, `tick()` falls back) | **not fixed** (F13: no simulator behaviour change); F14's test pins the current behaviour; stays a known Task 1 nit |
| `logging` in the anchor; CPU limits decision | ADR 0003 | F2 |
| MinIO archived upstream – re-evaluate | ADR 0005 "Harder" | keep as accepted risk, re-confirm in ADR 0006 (no CVE trigger known); Known limitations already says so |
| AC15 (hard kill of the stream) not re-run | T5 release | AC7 |
| Reboot robustness not tested | agent log 2026-11-28 | F6, AC6, Q7 |
| Empty `console-consumer-*` groups | T4/T5 releases | no action: the smoke test already disables auto-commit, the groups hold no offsets and expire; one line in Known limitations |
| Table maintenance schedule (Task 5 Q9 "Task 6 candidate") | spec task-5 | stays manual with measured cadence (Q8 = a, F8) |
| Rebuild silver/gold from bronze without Kafka | T5 R12 | out of scope (stays a Known limitation) |
| Image tag `mini-data-platform-spark:task5` | compose | cosmetic; may be renamed together with F2's explicit tags (architect) |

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
| Compose conventions | 11/11 services pass the convention check (restart, healthcheck for long-running, `mem_limit`, json-file rotation, one network, loopback ports, explicit non-`latest` tag, labelled bind mounts); 0 anonymous volumes | AC1, AC2, AC10 |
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
| Disposable PostgreSQL for that test | – | **To build** (mechanism → ADR 0006) |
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
| F1 | **Fresh-clone deploy path (Q1 = a, Q2 = b).** From `git clone` the documented steps are: `make env`, then `docker compose up -d` (the literal DoD command, must also work **without** `--build` on a machine with no project images – compose builds them) or `make up`. Nothing else before the stack is healthy. `make env` creates `.env` from `.env.example` **only if it does not exist**, replaces every secret placeholder (`POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, `SPARK_S3_SECRET_KEY`) with a random value of ≥ 16 characters, sets mode `600`, keeps all other lines as in `.env.example`, never prints a secret and never overwrites an existing `.env` (it says it kept it). A missing `.env` still makes plain `docker compose up -d` fail loudly before anything is created (current behaviour, no secret defaults in compose). Cold build time, download volume and disk need are measured once and written into the README. |
| F2 | **Compose conventions complete for every service.** (1) json-file rotation `10m × 3` for **all 11** services, moved into the shared anchor (ADR 0003 item); (2) explicit `mem_limit` for `postgres`, `simulator`, `connect-init` sized from a measured peak (same < 90 % rule as T5-AC21); (3) an explicit, non-`latest` tag for every local build (`simulator`, `connect`, `consumer`; today they are implicitly `:latest`, CLAUDE.md "never `:latest`"); tag scheme by the architect; (4) every `VOLUME` declared by an image is covered by a named volume or a tmpfs, so `down` + `up` never leaves anonymous volumes; (5) CPU limits: an explicit decision in ADR 0006 (recommendation: none, documented why). Nothing else in the earlier services changes. |
| F3 | **Clean Postgres shutdown (T2 L1).** `docker compose down` / `make down` stops `connect` before `postgres`, so Postgres logs a clean shutdown and does not run crash recovery on the next start (proposal: `connect` `depends_on: postgres: condition: service_healthy`; mechanism → ADR 0006). The runbook keeps the manual order for a single-service `stop postgres`. |
| F4 | **Connector self-healing (T2 L2, Q3 = a).** A FAILED connector or task is restarted automatically (onlyFailed restart, as `make cdc-restart`), with bounded backoff, one log line per action, and a loud stop (ERROR line, no endless loop) when the same failure repeats N times, so a non-retriable error (bad config, invalidated slot) is visible, not hidden. Small footprint (≤ 64 MB), pinned image, healthcheck, conventions of F2; ideally reuses `curlimages/curl` + `connect/cdc-ctl.sh` (new mode) – no new image. Never restarts a RUNNING task. |
| F5 | **Unhealthy-state policy (Q4 = a: accept and document, no autoheal sidecar, no Docker socket mount).** README "Operations" contains a healthcheck table: per service what the check proves, which failure it misses, what Docker does when it turns unhealthy (nothing, except gating `depends_on` at start), and what covers the gap (self-exit + restart policy, watchdog, `make status`, human). |
| F6 | **Restart after a Docker daemon restart / host reboot.** With `restart: unless-stopped`, all long-running services come back and the pipeline flows again with no command typed, even though Docker ignores `depends_on` order on a daemon restart (every service must tolerate its dependencies starting later: retry or exit-and-restart, never a permanent failed state). One-shots that already exited 0 must not re-run harmfully (they are idempotent). README states the prerequisite that the Docker service starts at boot (`systemctl enable docker` or equivalent) and that a container stopped by hand (`docker compose stop` / `kill`) stays stopped. Tested by a Docker daemon restart (Q7 = a) that the **Head of Data runs** (`sudo systemctl restart docker`; agents have no sudo) when the orchestrator asks during Release; the agent prepares and records before and after (AC6). A real host reboot is optional, at the Head of Data's discretion, with the same evidence. |
| F7 | **Status overview (Q5 = a).** One read-only command (`make status`) that prints, per service, state/health/restart count/OOM, the exit code of both one-shots, connector + task state, and the pipeline freshness (age of the last spark progress line per query and of the last `gold run status=ok`); exits 0 only when all are OK and names what is not; ≤ 30 s; no JVM start; no secret or row value in the output. Freshness definitions by the data-modeler (`## Data model`). |
| F8 | **Disk growth measured and bounded.** All container logs bounded by F2 (1); per-volume growth (`pg_data`, `kafka_data`, `minio_data`) measured over ≥ 1 h of normal running and extrapolated per day/week in the runbook together with the maintenance action (`make lake-optimize`, run by hand – Q8 = a – with a recommended cadence derived from the measurement) and the "disk full" symptom → fix row. No scheduled or automatic `OPTIMIZE`/`VACUUM`. |
| F9 | **Make entry points.** `make help` (lists every target with its `##` text); `make unit-test` (simulator – including the F14 database test – + consumer + spark unit tests, each in a container, no host Python needed – the simulator tests today need host Python; one exit code for all); `make check` (static, offline, < 1 min: `docker compose --env-file .env.example config -q`, the convention check of AC1, `bash -n` / `sh -n` of the scripts). These are also what CI runs (F10). Existing targets (`spark-test`, `consumer-test`, …) keep their names and behaviour. |
| F10 | **CI (Q6 = a).** A GitHub Actions workflow on pull requests to `main` running `make check` and the unit tests (simulator incl. F14, consumer, spark) with `.env.example` only (no repository secret), every action pinned to a version tag or SHA, no full-stack smoke test. Green on the Task 6 PR. If building the Spark image makes CI impractically slow, ADR 0006 may leave the Spark tests to `make unit-test` locally and must record that; static checks, simulator (incl. F14) and consumer tests always run in CI. |
| F11 | **README as the single entry point.** (1) **Architecture**: diagram (ASCII or Mermaid) of the data flow and a service table (service, image:tag, purpose, host port, volume, `depends_on`, `mem_limit`) that matches `docker compose config`; (2) **Deploy from scratch** rewritten for a fresh clone: prerequisites (Linux x86_64 tested, Docker Engine + Compose v2 minimum versions, RAM, disk, internet on first build and which hosts, free ports, docker group, SELinux, umask/readability, host tools for `make test`), numbered steps, expected timings cold and warm, how to verify (`make status`, then `make test`), stop / start / reset / clean start; per-task timing paragraphs replaced by one measured table; (3) **Upgrading an existing stack** (separate: Task 4→5 `spark_data`, new `.env` keys); (4) **Operations** (runbook): failure-mode table symptom → check → fix for every AC7 row plus disk full, healthcheck table (F5), maintenance, where state lives, backup = none (volumes) – stated; (5) **Known limitations** updated (L1/L2 outcome, D4 superuser = accepted risk (Q9 = a), daemon-restart result and whether a real reboot was tested, unhealthy not auto-restarted, no alerting, manual lake maintenance, MinIO archived, platform tested only on Linux x86_64, empty console-consumer groups, `advance_status` guard-miss fallback = Task 1 nit 1 unchanged); (6) Status: Task 6 ticked with a link to the release report. Task deep-dive sections (CDC, consumer, Spark, lake, "Reading data from MinIO") stay; only cross-links and outdated sentences change. |
| F12 | **Release evidence.** `docs/handovers/task-6-release.md`: fresh-clone cold timeline, convention check output, failure-mode matrix results, daemon-restart/reboot result, disk measurements, regression results, runbook. |
| F13 | **Scope guard.** No change to data contracts (topics, subjects, bronze/silver/gold schemas, MERGE rules), simulator behaviour, connector config, Spark/gold logic. Allowed changes to earlier services: F2, F3, F4 (a watchdog mode in `connect/cdc-ctl.sh` is allowed; `connect/shop-postgres-cdc.json` stays unchanged) and F14 (new test files under `simulator/tests/`, no change to simulator runtime code). Anything else goes back to the analyst as an issue first. |
| F14 | **Automated test of the simulator's status-change SQL path** (closes Task 1 review nit 7 / R2-3; Head of Data addition). A test drives `Simulator.advance_status()` (`simulator/simulation.py`) against a real, disposable PostgreSQL 16 database with the three tables created and seeded **by the simulator's own code** (`load_plan` + `db.ensure_table` from the `data/` CSVs or a small fixture set, so the inferred schema is the production one), with a fixed `random.Random` seed. It runs **without the full stack** (no Kafka, Connect, Spark, MinIO; never against the stack's `pg_data`) and is part of `make unit-test` (F9) and CI (F10). It asserts at least: (1) on success exactly one row changes, its new status is an allowed lifecycle transition of its old one (`rules.is_allowed_transition`), `updated_ts` increases, `order_ts` and all other columns are unchanged, the method returns `True`; (2) the changed order was one of the `rules.OLDEST_OPEN_POOL` oldest open orders by (`order_ts`, `order_id`); (3) orders in a final status (`DELIVERED`, `CANCELLED`) are never changed, also over many calls; (4) with no open order it returns `False` and changes nothing; (5) guard miss: when the chosen row's status no longer equals the read status (e.g. a stale candidate injected, or a second connection updates it first – technique by the data-engineer), the guarded `UPDATE` changes 0 rows, the method returns `False` and logs the `status change skipped` WARNING (pins today's behaviour; Task 1 nit 1 is not changed, F13); (6) the same seed and the same starting data give the same sequence of transitions (deterministic, fixes the triviality noted in R2-3 for this path). The test database is created and removed by the test run (no leftovers), the run needs no `.env` secrets (throwaway credentials), and without a database configured (or without `psycopg` importable) the test reports **skipped** with a clear reason instead of failing (so `python3 -m unittest` on a bare host still works). Disposable-database mechanism (throwaway `postgres:16.16-trixie` container via `docker run`/`compose run -p <scratch project>`, a CI service container, or other) → **ADR 0006, open design point**. |

---

## 3. Quality and sensitivity

**Known problems relevant to Task 6.**
- **Startup order is not guaranteed after a daemon restart** (F6): Postgres, Kafka or MinIO may come up after their
  clients. Known tolerant: simulator (exit 1 → restart), consumer (waits), spark (waits for SR subjects; for MinIO it
  relies on `minio-init` having completed, which is not re-checked on a daemon restart *(verify: s3a failure → exit →
  restart)*), gold (logs `failed`/`skipped`, next run). Unknown: Connect worker start before Kafka, connector task
  start before Postgres accepts connections.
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

**Secrets.** Only in `.env` (gitignored) and container env. The `.env` generated by `make env` (Q2 = b) gets random values, file mode
`600`, is never overwritten if it exists, and its values are never printed. CI uses `.env.example` placeholders only
and needs no repository secrets. Reports never paste `docker compose config` output with environment values (the AC1
check prints structure only). Watchdog/status run in-network and need no secret (Connect REST and Docker state only;
no `docker.sock` mount – Q4 = a). The F14 test uses throwaway credentials for its disposable database, never the
`.env` secrets, and its database holds only seed/fixture data (synthetic, `example.com`), removed after the run.

**Retention (stated in the runbook).** Kafka 7 days; Delta log 30 days / `VACUUM` 7 days (manual `make lake-optimize`, Q8 = a); Postgres
WAL for an inactive slot ≤ 1 GB; container logs ≤ 30 MB each; MinIO grows until maintenance (measured per day, F8);
release evidence in git.

---

## 4. Model suggestion (final word: data-modeler)

No new business entity, table, key or grain; bronze/silver/gold contracts of Task 5 stay binding. What the modeler is
asked to confirm or define:
- **"No data-contract change"** statement for Task 6 (F13), so the reviewer can check the diff against it.
- The **freshness signals** of `make status` (Q5 = a) (operational, not stored): per layer which timestamp counts
  (bronze/silver: last `progress query=changes_<t>` line with `input>0` or the heartbeat; gold: last
  `gold run status=ok` line; order flow: last `order_flow_1m` progress), thresholds (proposal: bronze/silver stale
  after 60 s of no progress *while the simulator runs*; gold stale after 2 × `GOLD_INTERVAL_SEC` + 60 s, same rule as
  its healthcheck), and the output grain (one line per service + one per pipeline layer).
- Service inventory (entity = compose service; key = service name; attributes = image:tag, ports, volume, depends_on,
  limits) as the README Architecture table – derived from `docker compose config`, no history.
- F14 test data: the test schema must be the one the simulator infers from the CSVs (`load_plan` + `ensure_table`), so
  the test exercises the production DDL (identity PK, `NUMERIC`, `TIMESTAMPTZ`, status `TEXT`); a fixture subset of
  the seed is fine if it keeps open orders in every open status, final-status orders and a known `order_ts` order
  (proposal for the modeler/engineer; no contract change).

## Data model

_Placeholder for the `data-modeler` (stage 3 Design – model). Expected to be short: the no-change statement (F13),
the freshness signal definitions and thresholds of `make status` (Q5 = a), and a confirmation of the F14 test-data
rule above._

---

## 5. Acceptance and operations

### Assumptions for the commands
- Repo root, `bash`, host `curl` and `python3`, no `jq`, default host ports. Helpers reused verbatim from earlier specs:
  `PSQL` (Task 2), `KCLI`, `CONSUME`, `JSTAT` (Task 3), `SQL` (Task 4), `D`, `MC` (Task 5). Names of new targets/services
  (`make status`, `make env`, `make check`, `make unit-test`, the watchdog service – called **`<watchdog>`** below) follow
  ADR 0006; the commands follow. The test module of F14 is called `simulator/tests/test_advance_status_db.py` below
  (name and the exact invocation may be changed by ADR 0006).
- "Quiet-window reconciliation" = T5-AC7 (bronze = Kafka exactly) + T5-AC9 (silver = PG exactly) with the simulator
  stopped ≥ 60 s, then started again.
- New helper – compose convention check (prints names and findings only, never env values; field names *(verify)*
  against `docker compose config --format json` of the installed Compose):

```bash
CCHECK() { docker compose config --format json | python3 -c '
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
    img = s.get("image", ""); tag = img.rsplit("/", 1)[-1]
    m += ["image-tag"] if ":" not in tag or tag.endswith(":latest") or "bitnami" in img else []
    print(n, "OK" if not m else "MISSING " + ",".join(m)); bad += bool(m)
print("services=%d bad=%d" % (len(c["services"]), bad))'; }
```

### Acceptance criteria

| # | Criterion | Command | Expected output |
|---|---|---|---|
| AC1 | **Compose conventions, all services** | `docker compose --env-file .env.example config -q; echo rc=$?`; `CCHECK`; `docker compose config --images \| grep -ciE ':latest\|bitnami'`; `docker compose config --images \| grep -vc ':'` | `rc=0`; one line `<service> OK` per service, `services=12 bad=0` (11 + the watchdog; `services=11` if ADR 0006 makes the watchdog a mode of an existing service); `0`; `0` (every image has an explicit tag) |
| AC2 | **No anonymous volumes** | `for i in $(docker compose config --images); do echo "$i $(docker image inspect -f '{{json .Config.Volumes}}' "$i")"; done`; `N0=$(docker volume ls -qf dangling=true \| wc -l)`; `docker compose down && docker compose up -d`; wait healthy; `docker volume ls -qf dangling=true \| wc -l`; `docker compose config --volumes` | every declared `VOLUME` path is mounted by a named volume or tmpfs in compose; dangling count = `N0` (no growth); volumes `pg_data kafka_data minio_data` (+ any named volume ADR 0006 adds for an image `VOLUME`) |
| AC3 | **Fresh clone on a cold machine** (Q1 = a: same host; project images and volumes removed; base images and other projects' build cache kept) | old stack: `docker compose down -v --rmi local`; `git clone <repo-url> <scratch>/mdp && cd <scratch>/mdp`; `git ls-files data/`; `make env`; `T0=$(date +%s)`; `docker compose up -d` (no `--build`); poll `docker compose ps -a` every 5 s; then `make cdc-status`; `docker compose logs --no-log-prefix gold \| grep -m1 'gold run status=ok'`; `docker system df`; `git status --porcelain` | `data/customers.csv data/orders.csv data/products.csv`; build + start with no further command; all long-running services `(healthy)`, `connect-init` and `minio-init` `Exited (0)`, connector + task `RUNNING`; first bronze/silver rows ≤ 5 min and first `gold run status=ok` with `fact_orders:>0` ≤ 12 min **after the build finished**; total cold time, download size and disk use recorded in the release report and README; `git status --porcelain` empty (`.env` ignored, nothing else generated in the tree) |
| AC4 | **`.env` handling (`make env`, Q2 = b)** | in the fresh clone before AC3: `docker compose up -d; echo rc=$?`; `docker compose ps -aq \| wc -l`; `docker volume ls -q \| grep -c mini-data-platform_`; `make env > <scratch>/env1.log 2>&1; echo rc=$?`; `stat -c %a .env`; `H1=$(sha256sum .env)`; `make env; echo rc=$?`; `[ "$(sha256sum .env)" = "$H1" ] && echo unchanged`; per secret `k` in `POSTGRES_PASSWORD MINIO_ROOT_PASSWORD SPARK_S3_SECRET_KEY`: `S=$(sed -n "s/^$k=//p" .env); echo "$k len=${#S} git=$(git grep -cF -- "$S" \| wc -l)"; grep -cF -- "$S" <scratch>/env1.log` (values never printed); `diff <(sed 's/=.*//' .env.example) <(sed 's/=.*//' .env)` | `rc` ≠ 0 with `required variable POSTGRES_USER is missing a value`; `0` containers; `0` volumes; first `make env` `rc=0`; `600`; second `make env` `rc=0` and says it kept the existing file; `unchanged`; each secret `len` ≥ 16 and `git=0` (no placeholder or committed value); `0` (no secret in the output); `diff` empty (same keys, same order as `.env.example`) |
| AC5 | **Stop / start keeps state; clean Postgres shutdown** (F3) | stack running ≥ 5 min; `docker compose logs -f postgres > <scratch>/pg.log &` (started **before** `down`, because `down` removes the container and its log); `SQL … cdc_op = 'r'` (below) once; `time docker compose down`; `docker compose up -d`; `docker compose logs -f postgres >> <scratch>/pg.log &`; wait healthy + 90 s; `grep -E 'database system is shut down\|not properly shut down' <scratch>/pg.log`; `SQL "SELECT count(*) FROM $(D bronze/orders) WHERE cdc_op = 'r'"` before and after; `make cdc-status`; quiet-window reconciliation | `down` ≤ 35 s and Postgres logs `database system is shut down` (no `not properly shut down` on the next start); `r` count unchanged (no new snapshot); connector `RUNNING`; spark batch ids continue (no checkpoint loss); T5-AC7 0 gaps / 0 duplicates; T5-AC9 silver = PG |
| AC6 | **Docker daemon restart** (Q7 = a; three-step hand-off, the **agent never runs sudo**) | **Step 1 – agent prepares and records the pre-state:** stack healthy and streaming ≥ 5 min; `make status > <scratch>/pre-status.txt; echo rc=$?`; `docker inspect -f '{{.Name}} {{.State.Status}} {{.RestartCount}} {{.State.StartedAt}}' $(docker compose ps -aq) > <scratch>/pre-inspect.txt`; `make cdc-status`; `KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -1`; `systemctl is-enabled docker`; the orchestrator then asks the Head of Data to run the command and waits. **Step 2 – Head of Data:** `date -u +%FT%TZ; sudo systemctl restart docker` and tells the orchestrator the printed time `T0` (optional instead: a real host reboot, same evidence). **Step 3 – agent collects the evidence** (no command typed between step 2 and the first poll result other than read-only ones): poll `docker compose ps -a` every 10 s up to 5 min after `T0`; `docker inspect -f '{{.Name}} {{.State.Status}} {{.RestartCount}} {{.State.OOMKilled}}' $(docker compose ps -aq)`; `make cdc-status`; `docker compose logs --since 10m spark gold connect \| grep -cE 'ERROR\|Exception'` (read the lines); `make status`; quiet-window reconciliation; `make test` | step 1: `pre-status` `rc=0`, `systemctl is-enabled docker` → `enabled` (recorded; if not, README prerequisite applies); step 3: all `StartedAt` later than `T0` (the restart really happened); all long-running services `(healthy)` within ≤ 5 min after `T0` with **no state-changing command typed** (watchdog actions allowed and logged); `make status` `rc=0`; one-shots still `Exited (0)` and did not re-run destructively; connector + task `RUNNING`; per-service restart counts recorded (a few exit-and-restart cycles while dependencies come up are allowed; no crash loop after 5 min); 0 OOM; reconciliation exact; `make test` ALL PASS. The release report records `T0`, who ran the command, pre/post inspect files and whether a real reboot was also done |
| AC7 | **Failure-mode matrix on the final stack** (re-run, existing ACs referenced) | (1) `docker compose restart postgres` (T2 AC15); (2) `docker compose stop postgres`, 90 s, `start postgres` (T2 AC23); (3) `restart kafka schema-registry` (T5 AC16c); (4) `restart connect` (T2 AC13); (5) `restart minio` (T5 AC16b); (6) spark hard kill with a batch in flight (T5 AC15) then `docker compose start spark`; (7) gold run killed (T5 AC15b); after each: wait ≤ 3 min, `docker compose ps`, `make cdc-status`, `make status`; at the end quiet-window reconciliation + T5-AC13 (no window twice) | every row back to healthy + flowing ≤ 3 min, `make status` `rc=0`; row (2): the task is `RUNNING` again ≤ 2 min after Postgres is healthy with **no command typed**, and the watchdog logged its detection and restart lines (`make cdc-restart` stays the documented manual fallback); row (6) the release states whether the kill hit a batch in flight; end: 0 gaps, 0 duplicates in bronze, silver = PG, no window twice |
| AC8 | **Watchdog does not hide real failures** (F4) | `docker compose logs <watchdog>` over the AC7 run; force a persistent failure on a scratch connector or by keeping Postgres stopped > N × backoff (mechanism per ADR 0006); `docker compose ps <watchdog>` | one line per detected failure and per restart attempt, none while everything is RUNNING (or only a periodic heartbeat line, ADR); after N failed attempts for the same failure: one `ERROR` line naming connector, task and Connect's error class, no further restarts until the state changes; never restarts a RUNNING task; footprint ≤ 64 MB (`docker stats`) |
| AC9 | **Status overview** (F7) | `time make status; echo rc=$?` on the healthy stack; `docker compose stop consumer; make status; echo rc=$?; docker compose start consumer`; `docker compose stop simulator`, wait 3 min, `make status`, `docker compose start simulator`; `make status \| grep -cF '@example.com'` | healthy: one line per service (state, health, restarts, OOM), inits `exit 0`, connector/task `RUNNING`, freshness per layer within thresholds, `rc=0`, ≤ 30 s; consumer stopped: `rc` ≠ 0 and the consumer line says so; simulator stopped: bronze/silver freshness shown as stale-but-expected or stale (wording per `## Data model`); `0` |
| AC10 | **Limits and log rotation in effect, memory fits** | `docker inspect -f '{{.Name}} {{json .HostConfig.LogConfig}} {{.HostConfig.Memory}}' $(docker compose ps -aq)`; `docker stats` sampler (5 s) during `make test`; `docker inspect -f '{{.Name}} {{.State.OOMKilled}}' $(docker compose ps -aq)` | every container `json-file` with `max-size 10m`, `max-file 3`, `Memory` > 0; new limits (postgres, simulator, connect-init, watchdog) peak < 90 %; existing T5-AC21 limits unchanged and PASS; whole stack max simultaneous ≤ 6 GB; no `OOMKilled=true` |
| AC11 | **Disk growth measured** | at T0 and T0 + ≥ 1 h of normal running: `docker system df -v \| grep mini-data-platform_`; `MC du --depth 1 local/lake`; per container `docker compose logs --no-log-prefix <svc> \| wc -c` | sizes at both times in the release report; growth per hour and extrapolated per day/week per volume in README "Operations" with the manual action `make lake-optimize` and its recommended cadence (Q8 = a); every container log ≤ 30 MB by construction (AC10) |
| AC12 | **README "Deploy from scratch" works verbatim** | the release engineer runs AC3/AC4 by copying every command block of the section from the fresh clone; `grep -nE '_To be completed\|comes in Task 6\|Current scope' README.md` | every command runs unedited (placeholders such as `<repo-url>` excepted) and prints what the section says; the section lists all F11 (2) prerequisites incl. minimum versions, disk, host tools; grep finds nothing |
| AC13 | **README "Architecture" matches compose** | `docker compose config --services \| while read s; do printf '%s %s\n' "$s" "$(grep -c "\`$s\`" README.md)"; done`; compare the table's image:tag, ports, `mem_limit` with `docker compose config --images` / `ps --format '{{.Name}} {{.Ports}}'` | every service ≥ 1; diagram shows simulator → Postgres → Debezium/Connect → Kafka (+ SR) → Spark → MinIO bronze/silver/gold (+ consumer, gold job, init jobs); table values identical to compose |
| AC14 | **README "Operations" and "Known limitations"** | `grep -nE '^## (Operations\|Known limitations)' README.md`; read; spot-run three runbook rows (e.g. the Postgres-stop row, disk row, reset row) | failure-mode table covers every AC7 row + disk full + `minio-init`/`connect-init` failed + unhealthy service; healthcheck table (F5); maintenance cadence; where state lives; Known limitations has the F11 (5) items; spot-run rows behave as written |
| AC15 | **No regression** | `make check`; `make unit-test`; `make spark-test`; `make consumer-test`; `make test`; `make test-ac13`; `make test-ac14`; `git diff main -- simulator/*.py consumer/*.py spark/app/ connect/shop-postgres-cdc.json` | all exit 0; `make test` `SMOKE TEST: ALL PASS` (38/38 or more); unit tests: 83 spark + consumer + simulator (46 + the F14 tests) all OK; diff empty (simulator runtime code untouched; F14 adds files only under `simulator/tests/`) |
| AC16 | **CI** (F10) | `ls .github/workflows/`; PR checks of the Task 6 PR (`gh pr checks` or the PR page); `grep -nE 'uses: .+@' .github/workflows/*.yml`; `grep -nE 'secrets\.' .github/workflows/*.yml`; the CI log of the simulator job | one workflow; all checks green on the PR; every action pinned to a version tag or SHA; no `secrets.` reference; the CI log shows the F14 tests **ran** (not skipped) and passed; if ADR 0006 leaves the Spark tests out of CI, the README/ADR says so |
| AC17 | **Make entry points** | `make help`; `make -n unit-test check` | every target listed with its description; `unit-test` runs the three suites (incl. F14) in containers (no host Python for the simulator tests); `check` offline |
| AC18 | **No secrets / PII in new outputs** | T5-AC22 extended to the logs of the watchdog, `make status` and `make env` output; `git grep -nF -- "$S"` for each secret read from the container env | `0` everywhere |
| AC19 | **`advance_status` SQL path under automation, without the stack** (F14) | with the platform stack **stopped** (`docker compose stop`) to prove independence: `make unit-test 2>&1 \| tee <scratch>/ut.log; echo rc=$?`; `grep -E 'test_advance_status_db\|Ran [0-9]+ tests\|OK\|skipped' <scratch>/ut.log`; the simulator suite alone per ADR 0006 (e.g. `make simulator-test`); afterwards `docker ps -a --format '{{.Names}}' \| grep -ci advance`, `docker volume ls -qf dangling=true \| wc -l` vs. before; on a bare host without a database: `python3 -m unittest simulator.tests.test_advance_status_db -v`; `docker compose start` | `rc=0`; the simulator suite reports ≥ 6 new tests (cases (1)–(6) of F14) **run and OK, 0 skipped** inside `make unit-test`; the stack's `pg_data` was not used (stack stopped, its Postgres untouched); no test container or new dangling volume left over; on the bare host the module reports the tests as `skipped` with a reason naming the missing test database or `psycopg` (exit 0); the same tests run and pass in CI (AC16) |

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
- Replacing MinIO (archived upstream) – accepted risk, re-confirmed in ADR 0006.

### Risks

| # | Risk | Impact | Mitigation / owner |
|---|---|---|---|
| R1 | Docker ignores `depends_on` on a daemon restart; a client hits a permanent failed state (e.g. connector task FAILED, Connect worker exits before Kafka) | stack not flowing after reboot | F6 + AC6 test; watchdog (F4); architect reviews each service's start-up tolerance |
| R2 | Watchdog restart loop hides a non-retriable error | silent data stop | F4 bounded attempts + ERROR line (AC8) |
| R3 | Cold build depends on Docker Hub, quay.io, Maven Central, `packages.confluent.io`, PyPI, GitHub, `proxy.golang.org` | build fails on a new machine / days later | measured in AC3; README lists the hosts; artefacts are pinned and checksummed (fails loudly, never silently different) |
| R4 | New `mem_limit` on postgres/simulator too tight | OOM kill under load | size from a measured peak (AC10 < 90 %) |
| R5 | Fixed project `name:` → a fresh clone shares the old stack's volumes/containers | clean-machine test is not clean, or wipes the user's running stack | AC3 runs `down -v --rmi local` first, on purpose; README note |
| R6 | Unedited placeholder secrets in `.env` | weak secrets; T5-AC22 FAIL | `make env` (F1, AC4) |
| R7 | Host `umask 077` makes `data/` / `connect/` unreadable for container users | simulator exit 2 / connect-init fails on a fresh clone | README prerequisite + Common problems row *(verify with a 0600 test file)* |
| R8 | Old Docker Engine / Compose lacks `start_interval` or `service_completed_successfully` | compose error or ignored setting | minimum versions in prerequisites *(verify the exact minimum)* |
| R9 | MinIO lake fills the disk over days (small files, no automatic `VACUUM`) | write failures in spark/gold | F8 measured growth + documented manual cadence (Q8 = a) |
| R10 | Compose changes for Task 6 break earlier behaviour | regressions | AC15 full regression; F13 scope guard |
| R11 | CI runner limits (Spark image ~2 GB build, time) | slow or flaky CI | F10: static checks + unit tests only, no full-stack E2E; Spark tests may be left to local `make unit-test` if recorded in ADR 0006 |
| R13 | F14 test touches a real database: flaky start-up, port clash, or – worst case – runs against the stack's Postgres | false failures; damage to `pg_data` | disposable DB in its own container/project with no published fixed host port (or a random one), wait-for-ready, unique name, cleanup on exit; the test refuses to run against a DB that already contains tables it did not create (ADR 0006); AC19 runs with the stack stopped |
| R14 | Head of Data not available when the Release reaches AC6 | release blocked or AC6 left out | the orchestrator announces the hand-off early; the rest of the release continues; AC6 is the last state-changing step before `make test` |
| R12 | Release test matrix is long (fresh clone + AC5–AC7 + `make test` ≈ 2 h) | agent time limits, partial evidence | run long steps in the background (T5 orchestrator lesson); evidence per AC in the release report |

---

## Definition of ready (checklist)

- [x] Block 1 Business goal and KPIs – filled, measurable targets
- [x] Block 2 Data needed and availability – have / to build / does not exist; F1–F14 for the gaps only
- [x] Block 3 Quality and sensitivity – known problems, PII in new outputs, secrets, retention
- [x] Block 4 Model suggestion – no data-contract change; operational signals and F14 test data for the modeler
- [x] Block 5 Acceptance and operations – AC1–AC19 with commands and expected output, NFRs N1–N9, runbook items, out of scope, risks R1–R14
- [x] Upstream exists and is released (Tasks 1–5 PASS, merged to `main` 9c8b79e)
- [x] Nothing contradicts `docs/TASKS.md` or `CLAUDE.md` (the `:z` deviation from `:Z` is the existing, justified ADR 0001 amendment)
- [x] Open questions Q1–Q10 answered by the Head of Data (2026-11-28)
- [ ] `## Data model` filled by the data-modeler
- [ ] ADR 0006 by the data-architect

## Head of Data decisions (2026-11-28)

| # | Decision | Effect in this spec |
|---|---|---|
| Q1 | **(a)** clean machine = same host, `down -v --rmi local`, fresh `git clone` in a new directory, build with no project images | F1, AC3, R5 |
| Q2 | **(b)** `make env` generates `.env` with random secrets, never overwrites, mode 600; no secret defaults in compose | F1, AC4, block 3, R6 |
| Q3 | **(a)** connector watchdog (reuse curl image + `cdc-ctl.sh`), bounded backoff, gives up loudly | F4 (on), AC7 row 2, AC8, F13 |
| Q4 | **(a)** unhealthy containers: accept and document; no autoheal, no Docker socket | F5, N7 |
| Q5 | **(a)** `make status` | F7 (on), AC9, block 4, `## Data model` |
| Q6 | **(a)** GitHub Actions on PRs: `make check` + unit tests, no full-stack E2E | F9, F10 (on), AC16, R11 |
| Q7 | **(a)** Docker daemon restart as the reboot proxy, **run by the Head of Data** (`sudo systemctl restart docker`) when the orchestrator asks during Release; the agent prepares and records the pre-state, then collects the evidence. A real reboot stays optional | F6, AC6 (three-step hand-off), R14 |
| Q8 | **(a)** lake maintenance stays manual (`make lake-optimize`) with measured growth and a recommended cadence | F8, AC11, R9 |
| Q9 | **(a)** Debezium keeps the superuser login; accepted risk stated in Known limitations | F11 (5), F13 |
| Q10 | **(a)** README: rewrite Deploy from scratch, add Architecture, Upgrading, Operations, update Known limitations; task sections stay | F11 |
| New | **Automated test of the simulator's `advance_status` SQL path** (Task 1 review nit 7 / R2-3), without the full stack, in `make unit-test` and CI; the disposable-database mechanism is an architect design point | F14 (new), F9, F10, F13, AC15–AC17, AC19 (new), N9, R13 |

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
