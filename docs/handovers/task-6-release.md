# Task 6 – Release report (stage 5 Release / 6 Operate)

| | |
|---|---|
| Author | `devops-engineer`, 2026-11-28 |
| Branch | `task-6-automation-reliability`. Phase 1 ran at ea89463. The phase-1 evidence, the F1 smoke-test mask and the README `tail -4` fix were committed by the orchestrator in 45257ca. Phase 2 ran on 45257ca plus the uncommitted files listed under "Changes". The F5 fix is af8dbc9; the AC6 re-run (§8a) ran on af8dbc9 |
| Review | round 1 **APPROVE**, 0 blocking (`docs/handovers/task-6-review.md`) |
| Verdict | **READY TO MERGE (release PASS), AC16 (CI) PASS on PR #6.** The first AC6 run failed (F5: after the daemon restart at 17:19:29Z `spark` stayed `Exited (1)`, §8). The fix in af8dbc9 (ADR 0006 R3: every `stop_grace_period` ≤ 35 s, `make check` rule) was re-tested per ADR 0006 R4 with two daemon restarts (§8a): both stopped in < 45 s with no abort, all 10 long-running services came back healthy with no command typed, and `make test` was ALL PASS 38/38 afterwards. Every other release item passed: fresh-clone deploy (AC3/AC4), B0 = B1 fingerprints (AC15), no dangling volumes (AC2), the AC19 tests with the stack stopped, the AC18 scan, N3. The README "Task 6" box is ticked. One recorded deviation: the R-A precondition "≥ 5 min healthy" was met by 8 services but not by spark/gold (§8a) |
| Stack state at handover | RUNNING, all 10 long-running services healthy, both one-shots `Exited (0)`, connector + task `RUNNING`, `make status` rc 0 |

## Environment
| Item | Value |
|---|---|
| Host | Fedora Linux 45, kernel 7.3.6-300.fc45.x86_64, x86_64, 31 GiB RAM, user in the `docker` group (no `sudo` used by agents) |
| Docker | Engine 29.10.1, Compose v5.8.0, `live-restore` off, systemd `docker.service` `TimeoutStopSec=45s`, `systemctl is-enabled docker` = `enabled` |
| Images | `postgres:16.16-trixie`, `apache/kafka:3.7.2`, `confluentinc/cp-schema-registry:7.7.13`, `curlimages/curl:8.23.0`; local builds `mini-data-platform-{simulator,connect,consumer,spark}:1.0.0`, `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` |
| `.env` | Owner repo: the Head of Data set random `MINIO_ROOT_USER` / `SPARK_S3_ACCESS_KEY` (B1). Agents did not read the file; a count-only `grep` was refused by the permission system. The formats were checked in the container env, count only: `^admin-[A-Za-z0-9]{14}$` = 1, `^spark-[A-Za-z0-9]{14}$` = 1. Fresh clone: `.env` came from `make env`. Only lengths and charsets were checked, and the file was deleted after the test |

Times are UTC. Scratch evidence was kept in the session scratchpad (`…/scratchpad/t6rel/`); the files listed under
`docs/handovers/task-6-evidence/` are in git.

## Changes made in this release (devops-owned / documentation only)
- `README.md`: the "Expected timings" table now has the measured warm and cold values, and the clean-start
  Known-limitations bullet has the Task 6 measurements. The Operations daemon-restart row and Known limitations now
  describe the AC6 gap and its workaround (replaced in dbd8dec after the AC6 re-run, §8a). The disk-growth figures (AC11) were added to "Maintenance".
- `docs/specs/task-6.md` AC3: the `git ls-files data/` expectation now allows `data/.gitkeep` (one-word wording fix).
- Evidence: `docs/handovers/task-6-evidence/b1/` (phase 1, committed), `ac6/` (pre- and post-restart files),
  `ac10-logconfig.txt`, `ac11-disk.txt`.
- No code, compose or Makefile change in phase 2. The F1 fix (`infra/smoke_test.sh` T5-AC1 masks `spark_user=`) was
  made by the orchestrator in 45257ca.
- F5 fix (af8dbc9, ADR 0006 R3): `docker-compose.yml` spark `stop_grace_period` 35 s, gold 30 s; `infra/compose_check.py`
  rule `stop_grace_period ≤ 35 s`; README cause paragraph, recovery command and optional systemd drop-in.
- Release closure (this commit): AC6 re-run evidence `ac6/rerun-A-journal.txt`, `ac6/rerun-B-journal.txt`,
  `ac6/rerun-make-test.txt`; §8a below; README AC6 "open"/workaround wording removed and the Task 6 box ticked;
  ADR 0006 addendum line "R4 re-run passed".

## 1. Fresh clone + `make env` + cold `up` (AC3, AC4, AC12)

Method (Q1 a, ADR 0006 B2):
1. `docker compose down -v` of the live stack.
2. `docker image rm` of the 5 project images that compose references.
3. 5 unreferenced old tags were kept: `spark:task5` and the `:latest` tags of simulator, connect, consumer and spark.
4. `git clone --branch task-6-automation-reliability <repo> <scratch>/mdp` at ea89463, umask 0022.

The base images and the BuildKit cache were kept, as Q1 a allows.

| AC4 step | Result |
|---|---|
| `docker compose up -d` without `.env` | rc 1, `required variable POSTGRES_USER is missing a value: set POSTGRES_USER in .env - run make env` (one line per missing variable), 0 containers, 0 volumes |
| `make env` | rc 0, `created .env (mode 600) … random values for: POSTGRES_PASSWORD MINIO_ROOT_USER MINIO_ROOT_PASSWORD SPARK_S3_ACCESS_KEY SPARK_S3_SECRET_KEY`; `stat` = `600` |
| second `make env` | rc 0, `make env: .env exists, kept unchanged`; sha256 unchanged |
| 5 generated keys | `POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, `SPARK_S3_SECRET_KEY` len=32; `MINIO_ROOT_USER` len=20 prefix `admin-`; `SPARK_S3_ACCESS_KEY` len=20 prefix `spark-`; all `charset=ok placeholder=differs git=0 printed=0`; `keys-differ` |
| both `diff`s | empty (same keys and order; all non-generated lines byte-identical) |
| minio-init after `up` | `Exited (0)`; exactly 1 `ok bucket=lake spark_user=spark-<14 alnum> policy=lake-rw` line (count check), 0 `spark-lake` |

**AC3 timeline**: plain `docker compose up -d`, T0 = 16:41:34Z.

| Event | Fresh clone (no project images) | Owner `make clean-start` (16:46:19Z) |
|---|---|---|
| 5 images built, `up` returned | +29 s | +27 s |
| all 12 services `(healthy)` / `Exited (0)` | +35 s | +33 s |
| connector + task `RUNNING` (`connect-init` log) | +31 s | ≤ +33 s |
| first bronze/silver: `silver query=changes_orders batch=0 source_rows=126 inserted=126` | +51 s | +48 s |
| first `gold run status=ok` with `fact_orders:134` / `:135` | +97 s | +94 s |

- **True cold build** (the AC3 `up` reused the BuildKit cache). I measured it separately in the clone with
  `docker compose build --no-cache`: 66 s for the 5 images, about 604 MB downloaded (host `rx_bytes` delta).
  The base images were already present: about 10.5 GB on disk (Schema Registry 4.7 GB, Debezium Connect 2.2 GB,
  Spark 1.9 GB, Postgres 0.66 GB, Kafka 0.63 GB, Go/Python/curl/alpine). On a really new machine their pull comes on top.
- **Disk:**
  - Project images: spark 2.41 GB, connect 2.2 GB, consumer 0.23 GB, minio 0.21 GB, simulator 0.20 GB. They share
    layers with their bases.
  - The build cache grew from 10.21 to 13.91 GB.
  - Volumes: 1.9 GB "apparent" in `docker system df`. That is Kafka's sparse index files; the real use is MBs (AC11).
- **Other checks:**
  - `git status --porcelain` in the clone: empty.
  - `git ls-files data/` lists the 3 CSVs and `data/.gitkeep`. The spec wording is now fixed.
  - `make status` 60 s after `up`: rc 2 with only `gold (batch) UNKNOWN waiting for first run`. This is expected while
    starting.
- **Teardown:** the clone stack was removed with `down -v` (0 containers, volumes and networks left) and its `.env`
  deleted before the owner stack was started. Both checkouts use project name `mini-data-platform`, so only one stack
  ran at a time (README note).
- **AC12:** every command block of README "Deploy from scratch" (Steps and "Check that it works") ran unedited in
  the clone, apart from the `<repo-url>` placeholder, the scratch folder name and `--branch`. The grep for
  `_To be completed|comes in Task 6|Current scope` finds nothing.
  - One mismatch: `docker compose logs connect-init | tail -3` missed the `HTTP 201 (created)` line on a fresh deploy,
    which logs 4 lines (201, a harmless `restart call: HTTP 404, retrying`, 202, RUNNING). Fixed to `tail -4` in 45257ca.
  - Bare `make` prints the help (AC17).

## 2. Owner stack: random keys accepted (B1, review N7)
- `make clean-start` returned rc 0, with all services healthy at +33 s.
- minio-init: exit 0, 6 log lines. Exactly 1 `ok …` line with a random `spark-<14 alnum>` key, 0 `spark-lake` lines.
- MinIO and Spark both run with the random access keys (container-env format count 1/1), and Spark wrote bronze,
  silver and gold with them. So **the random-key path is proven** (N7 closed).

## 3. AC15 – B1 fingerprint, E0, regression
- `infra/fingerprint.sh docs/handovers/task-6-evidence/b1` returned rc 0 in 13.5 s.
- `diff -r b0 b1` is **empty**.
  - The first capture, about 2 minutes after the clean start, differed only by `gold/agg_order_flow_1m` being
    `MISSING`. That windowed append table gets its first rows only after the 1-minute window plus the 2-minute watermark.
  - Re-captured at about +9 minutes: identical to B0 (C1–C8 and `SUMMARY.sha256`). B0 was captured from the Task 5 stack
    (4445182, before any Task 6 deploy).
- E0:
  - The first `git diff --stat main -- simulator ':(exclude)simulator/tests' consumer spark/app spark/conf spark/jars.lock connect/shop-postgres-cdc.json data` is empty.
  - The second shows only `A simulator/tests/test_advance_status_db.py`.
- `make check`: `services=12 bad=0`, `check: ALL OK` (AC1).
- `make unit-test`: rc 0 (AC19 below).
- `make test` ALL PASS twice: 38/38 at 17:00Z (8 m 31 s) and 38/38 at 17:26Z after the daemon restart (8 m 52 s).
- `make test-ac13` and `make test-ac14` were not re-run in Release. They were rc 0 in the Build integration run on the
  same code (agent log), and no Spark or consumer code changed since (E0).

## 4. AC2 – no anonymous volumes
- Every image `VOLUME` is covered by a named volume or tmpfs:
  - postgres: `pg_data`
  - kafka: `kafka_data` plus tmpfs for secrets and `/mnt/shared/config`
  - schema-registry: tmpfs for secrets
  - connect: tmpfs for `/kafka/{config,data,logs}`
- `N0 = 22` dangling volumes. After `docker compose down && docker compose up -d` it is still **22**.
- Healthy 6 s after `up` returned. No container mounts an anonymous volume. `config --volumes` = `pg_data minio_data kafka_data`.

## 5. Review N3 – the `re-armed` line (AC8 gap closed)
1. `docker compose stop cdc-watchdog postgres`. The task went `FAILED`.
2. I started a one-off watchdog (`WATCHDOG_DB_ADDR=connect:8083 WATCHDOG_MAX_ATTEMPTS=3 WATCHDOG_BACKOFF_MAX_SEC=15`).
3. It logged:
   ```
   16:53:27Z watch: FAILED detected connector=RUNNING tasks=FAILED
   16:53:27Z / 16:53:57Z / 16:54:27Z watch: restart attempt 1/3, 2/3, 3/3 (onlyFailed) HTTP 202
   16:54:42Z ERROR: watch: giving up after 3 attempts connector=shop-postgres-cdc connector_state=RUNNING task0=FAILED error=io.debezium.DebeziumException; no further restarts until the state changes
   ```
4. `start postgres`: healthy at 16:54:55Z. 45 s later the task was still `FAILED`, so the given-up instance restarted nothing.
5. `make cdc-restart` at 16:55:41Z: `accepted: HTTP 202`, then `RUNNING`. The one-off logged:
   ```
   16:55:42Z watch: state connector=RUNNING tasks=RUNNING
   16:55:42Z watch: re-armed (state connector=RUNNING tasks=RUNNING)
   ```
6. One-off stopped. `docker compose start cdc-watchdog`: healthy, `state connector=RUNNING tasks=RUNNING`.

Side note: the single-service `stop postgres` while Connect was attached took 30 s (the known T2 L1 case; the runbook says
to stop Connect first).

## 6. AC19 – `advance_status` SQL path without the stack
1. `docker compose stop`: all 12 services `exited`. Before: dangling volumes 22, `mdp-simtest` containers 0.
2. `make unit-test`: rc 0, `unit-test: simulator=0 consumer=0 spark=0`.
   - The simulator suite ran 60 tests, OK. That includes the 7 D4 tests `test_1` … `test_6`, `test_5a`, `test_5b`; all ran
     and passed, none skipped.
   - Consumer: 48 tests. Spark: 83 tests. Total time 2 m 8 s.
3. `make simulator-test`: 60 tests, OK.
4. Afterwards: 0 `mdp-simtest` containers, 0 `mdp-simtest` volumes, dangling still 22. The stack's Postgres stayed stopped.
5. Bare host: `python3 -m unittest simulator.tests.test_advance_status_db -v` → `skipped 'no test database configured
   (SIMTEST_PG_HOST unset)'`, `OK (skipped=1)`, rc 0.
6. `docker compose start`: healthy after 32 s, connector `RUNNING`. Both one-shots re-ran and were idempotent:
   `connect-init` logged `config … unchanged … are RUNNING`, and `minio-init` exited 0.

## 7. AC18 – secrets / PII in outputs
The secrets were read from the container env into shell variables, never printed, and counted (`S/ac18-scan.txt`):

| Item | git files | git history | all service logs | make outputs* | evidence dir |
|---|---|---|---|---|---|
| Postgres password | 0 | 0 | 0 | 0 | 0 |
| MinIO root password | 0 | 0 | 0 | 0 | 0 |
| MinIO root user (access key) | 0 | 0 | 0 | 0 | 0 |
| Spark secret key | 0 | 0 | 0 | 0 | 0 |
| Spark access key | 0 | 0 | **9, all in `minio-init`** (3 lines × 3 runs; accepted N-A6) | **1 → finding F1** (`make test` T5-AC1), now fixed | 0 |

\* `make status`, `make simulator-test`, `make unit-test`, `make env` (clone), `make test`, the watchdog logs (service and
one-off).

`@example.com`: 0 in the `make status`, watchdog, simtest and unit-test outputs and in the evidence. `SIMTEST_PG_PASSWORD=`
is never printed. After the fix, the full `make test` output after the restart contains the Spark access key **0** times,
and its T5-AC1 field reads `minio-init ok bucket=lake spark_user=<masked> policy=lake-rw`.

## 8. AC6 – Docker daemon restart: **FAIL** (Spark not restarted)
**Step 1 (agent, 17:13:34Z):** files in `docs/handovers/task-6-evidence/ac6/pre-*`.
- `make status` rc 0, all lake lines `OK flowing`, gold OK `fact_orders=346`.
- All `RestartCount` 0. Connector + task `RUNNING`.
- End offsets: customers 127, orders 1049, products 94.
- `systemctl is-enabled docker` = `enabled`.

**Step 2 (Head of Data):** `date -u +%FT%TZ; sudo systemctl restart docker`, T0 = **17:19:29Z**. No real host reboot.
The docker journal (`ac6/post-journal-docker.txt`, local time = UTC+1) shows **two** daemon restarts:

| # | Stop requested | Daemon stopped | Daemon up again | Outcome |
|---|---|---|---|---|
| 1 | 17:18:24Z | 17:18:54Z, "Daemon shutdown complete" (30 s: Postgres SIGKILLed after its 30 s grace) | 17:18:57Z | all containers started again by Docker; Spark `queries started` 17:19:16Z; watchdog `RUNNING` 17:19:13Z. Not polled (it was not the announced T0) |
| 2 = T0 | 17:19:30Z | **17:20:15Z: `docker.service: State 'stop-sigterm' timed out. Aborting.` → dockerd SIGABRT** | 17:20:23Z | 11 of 12 containers back; **`spark` `Exited (1)`, not restarted** |

**Step 3 (agent):** read-only polls every 10 s from 17:20:52Z to 17:24:40Z (`ac6/post-ps-first-poll.txt`,
`ac6/post-poll.txt`); final state at 17:25:16Z (`ac6/post-ps-final.txt`, `post-inspect*.txt`).

| Criterion | Result |
|---|---|
| all `StartedAt` > T0 | 9 long-running services and `cdc-watchdog`: StartedAt 17:20:21–17:20:22Z ✔. **spark: StartedAt 17:18:55Z** (from restart #1), `FinishedAt 17:20:20Z`, exit 1 ✘ |
| all long-running `(healthy)` ≤ 5 min with no command | **FAIL**: `spark` `Exited (1)` in every poll up to T0 + 5 min 47 s; every other service `(healthy)` at the first poll (T0 + 83 s) |
| `make status` rc 0 | **rc 2** at 17:25:18Z: `status=DOWN not_ok=spark,bronze/…,silver/…,gold/agg_order_flow_1m` (all other lines OK, gold OK) |
| one-shots | `connect-init` StartedAt 16:59:50Z and `minio-init` 17:08:12Z, both unchanged, `Exited (0)`: **not re-run** ✔ |
| connector + task | `RUNNING` ✔. The watchdog logged `state unreachable` then `state connector=RUNNING tasks=RUNNING` (17:20:39Z); no restart was needed |
| restart counts / OOM | all `RestartCount` 0, `OOMKilled` false for all 12 ✔ |
| ERROR/Exception lines (10 min; `ac6/post-error-count.txt`, read) | 88 lines, all from the two shutdowns: `UnknownHostException: kafka` while Kafka was gone, Debezium `Producer failure` / `Graceful stop of task … failed`, `PSQLException: terminating connection due to administrator command`, one `gold run status=failed error=Terminated` (17:18:24Z, the gold run killed by restart #1; the next run was ok), Spark `graceful stop after SIGTERM exceeded 50 s, forcing exit`. None after the restart |
| Postgres | both restarts: `received fast shutdown request` and then `not properly shut down; automatic recovery` on start. The daemon stops containers in parallel, so Debezium was still attached and Postgres was killed after 30 s (T2 L1 pattern; `make down` stays clean, AC5). Recovery took < 1 s |

**Manual recovery** (state-changing, typed by the agent at 17:25:26Z = T0 + 357 s, the documented runbook command):
- `docker compose start spark`: healthy after 6 s, `queries started` at 17:25:40Z.
- `make status` at 17:26:06Z: rc 0, `status=OK`.

**After recovery:**
- `make test`: **ALL PASS 38/38** (`ac6/post-make-test.txt`). It includes the quiet-window reconciliation:
  - T5-AC7: bronze = Kafka exactly, 0 gaps and 0 duplicates (customers 183, products 168, orders 1994).
  - T5-AC9: silver = PG exactly.
- **No data was lost or duplicated.** Spark resumed from its checkpoints.

**Root cause** (from the journal and the Spark log):
1. Restart #2 came 34 s after Spark's restart-#1 start. Spark was still catching up: `Current batch is falling behind`
   at 17:19:27–28Z.
2. The daemon sent SIGTERM to all containers at once. Kafka went away under a running batch, so Spark's graceful drain
   hung: `UnknownHostException: kafka`, then `exceeded 50 s, forcing exit`.
3. dockerd waits up to each container's stop timeout: spark 60 s (`stop_grace_period: 60s`), gold 40 s. systemd's
   `TimeoutStopSec=45s` for `docker.service` expired first, and systemd SIGABRTed dockerd at 17:20:15Z.
4. Spark's container (kept alive by its containerd shim) exited by itself at 17:20:20Z while no dockerd was running. The
   new dockerd found it exited and did not apply `unless-stopped`.
5. Restart #1, from a steady state, did not hit this: Spark stopped cleanly in 14 ms.

**So the failure needs a Spark drain that lasts longer than systemd's 45 s.** It is not deterministic, but any restart
can trigger it while a batch waits on Kafka.

**Options for the architect** (no change made; it needs an ADR 0006 decision and a re-run of AC6):
- (a) Keep every container's stop budget below systemd's 45 s: spark `stop_grace_period` 60 s → ≤ 40 s.
  - The in-app drain cap (50 s in `spark/app`, frozen by F13) must also drop below that, for example to 30 s.
  - That needs an F13 exception, because it touches Spark code.
- (b) Document a host prerequisite: a systemd drop-in `TimeoutStopSec=120` for `docker.service` (one-time `sudo`), so
  dockerd always outlives the slowest container stop.
- (c) Both. (a) alone keeps the "no host change" promise; (b) also covers a slower future service.

In all cases, re-run AC6 with one restart from a steady state and with Spark in catch-up (restart again ≈ 30 s after the
first).

Decision: ADR 0006 release addendum, PO approved R-Q1 = (a) and R-Q2 = accept; implemented in af8dbc9. Re-run: §8a.

## 8a. AC6 re-run (ADR 0006 R4): **PASS**
Setup: af8dbc9 deployed with `docker compose up -d` (spark and gold recreated at ≈ 20:27:40Z; the one-shots re-ran
idempotently at 20:27:37Z, exit 0). Every `StopTimeout` ≤ 35 (spark 35, gold 30). `make check` rc 0. The Head of Data
ran `sudo systemctl restart docker` twice; the orchestrator polled read-only and saved the docker journal of each
restart (`ac6/rerun-A-journal.txt`, `ac6/rerun-B-journal.txt`; journal times are local, UTC+1).

| Item | R-A (steady state) | R-B (Spark catch-up, the F5 scenario) |
|---|---|---|
| Trigger | T0 ≈ 20:29:03Z | script restarted spark, `queries started` 20:36:53Z; daemon restart T0 20:37:24Z (+31 s) |
| `Stopping docker.service` → `Daemon shutdown complete` / `Stopped` | 20:29:03 → 20:29:39 = **36 s** (< 45) | 20:37:25 → 20:37:55.5 = **30.3 s** (< 45) |
| `stop-sigterm timed out` / `Aborting` | none | none |
| Spark exit at the stop | `stop requested (SIGTERM), draining 5 queries` 20:29:04Z, no clean stop; dockerd `failed to exit within 35s of signal 15 - using the force` at 20:29:38Z for c940581… (= spark) → **SIGKILL at 35 s (exit 137)**, the case accepted in R-Q2 | `stop requested (SIGTERM)` 20:37:25.666Z, `stopped cleanly` 20:37:25.678Z → **graceful, exit 0** (12 ms) |
| Other forced stops (expected, ≤ 30 s budgets) | 858107… (= consumer) after 15 s, postgres (signal 2, 091d3a…) and 954a4e… (= connect) after 30 s | 858107… (= consumer) after 15 s, 954a4e… (= connect) and postgres (signal 2, 091d3a…) after 30 s |
| New dockerd: `Restoring containers: start.` → `Loading containers: done.` | PID 70849, 20:29:39.28 → 20:29:41.46; **no** `stopping restart-manager` in between | PID 98291, 20:37:55.60 → 20:37:57.45; **no** `stopping restart-manager` in between |
| All 10 long-running `StartedAt` > T0 | yes, all 20:29:40Z | yes, all 20:37:56Z |
| All `(healthy)` with no command typed | by 20:31:21Z (T0 + 2 min 18 s, ≤ 5 min) | by 20:38:23Z (T0 + 59 s); Spark `queries started` 20:38:18Z |
| One-shots re-run | no (StartedAt 20:27:37Z unchanged, `Exited (0)`) | no (unchanged) |
| `RestartCount` / `OOMKilled` | 0 / false for all | 0 / false for all |
| `make status` | rc 0 | rc 0 |

After R-B: `make test` rc 0, **38 PASS / 0 FAIL, `SMOKE TEST: ALL PASS`** (`ac6/rerun-make-test.txt`).
- T5-AC7: bronze = Kafka exactly, 0 gaps, 0 duplicates (customers 497, products 476, orders 6347).
- T5-AC9: silver = PG exactly. So the SIGKILL at R-A lost and duplicated nothing.
- The saved evidence contains the Spark access key pattern `spark-[A-Za-z0-9]{14}` 0 times (count check).

**Deviation from R4:** the precondition "the stack is ≥ 5 min healthy" was not fully met for R-A. Spark and gold had
been recreated by the af8dbc9 deploy at ≈ 20:27:40Z, so they were only ≈ 1.5 min old at T0; the other services had been
up ≈ 23 min. This makes R-A closer to the catch-up case than intended (it is probably why Spark's drain did not finish
and was SIGKILLed at 35 s). It does not weaken the pass: the criterion under test is that the daemon stop stays under
45 s even when a drain hangs, and R-A shows exactly that worst case (35 s SIGKILL, 36 s total, recovered by itself).
R-B covered the graceful path. I did not ask for a third restart.

**Result: AC6 PASS.** F5 is closed.

## 9. AC11 – disk growth (real usage)
Raw samples: `docs/handovers/task-6-evidence/ac11-disk.txt`, every 15 min from 17:09:09Z to 18:09:21Z (3 612 s).
Commands: `docker compose exec -T kafka du -s /var/lib/kafka/data`, `docker compose exec -T postgres du -s
/var/lib/postgresql/data`, `MC du --depth 1 local/lake`, and `docker compose logs --no-log-prefix <svc> | wc -c` per service.

| Item | T0 17:09Z | T0 + 60 min | Growth / h | Extrapolated / day | / week |
|---|---|---|---|---|---|
| Kafka `du -s` | 1 576 KB | 3 664 KB | 2.0 MB | ≈ 49 MB | ≈ 345 MB, levels off by the 7-day retention |
| Postgres `du -s` | 47 464 KB | 63 992 KB | +16 MB in this hour, of which 16 MB is one new WAL segment (17:54→18:09); 160 KB/h before it | ≈ 4 MB table data | ≈ 30 MB (WAL recycled) |
| MinIO lake `mc du` | 7.1 MiB, 1 998 objects | 41 MiB, 5 987 objects | 33.8 MiB, 3 976 objects (last 30 min: 42 MiB/h) | ≈ 0.8–1.0 GiB, ≈ 95 000 objects | ≈ 6–7 GiB until `VACUUM` |
| `docker system df` kafka_data (comparison) | 1.825 GB | 1.827 GB | – | – | apparent size only (sparse index files) |
| Largest logs | connect 0.65 MB, kafka 0.45 MB, spark 0.19 MB | connect 1.35 MB, spark 1.23 MB, consumer 0.91 MB | spark 1.04 MB, consumer 0.77 MB, connect 0.69 MB | – | each capped at 30 MB (spark reaches it after ≈ 29 h) |

Caveat: the window contains the AC6 restarts, Spark down 17:20–17:25Z and one `make test` quiet window (simulator
stopped ≈ 2 min). So the first interval is low (5.9 MiB lake vs. 10–11 MiB per 15 min later), and the per-day figures
use the range 34–42 MiB/h. The lake rate rises slowly (gold rewrites its five tables every 5 min and `fact_orders`
grows). Cadence: keep `make lake-optimize` **weekly** (README Operations). It bounds the lake to roughly 1–2 weeks of
growth (≈ 7–14 GiB). The README "Maintenance" table holds these figures.

## 10. AC10 – limits and log rotation (Release check)
- `docker inspect` (`ac10-logconfig.txt`): all 12 containers use `json-file` with `max-size 10m`, `max-file 3`, and
  `Memory` > 0.
- `make test` memory checks:
  - T4-AC17 and T5-AC21 PASS: spark peak 1 503 MiB = 73.4 % of 2 GiB; minio 56.6 %; gold 58.3 %.
  - Stack simultaneous maximum 4 272 MiB with a gold run active (≤ 6 GiB).
  - OOMKilled 0.
- **Review N6:** the smoke test reads non-reclaimable memory (`anon + kernel − slab_reclaimable`) from cgroup
  `memory.stat` after the sampling run, not at the moment of the `docker stats` peak. The per-service non-reclaimable
  figures are therefore a lower bound of the value at the peak. The margin to 90 % (spark 73 %, others < 60 % by
  `docker stats`, which also counts page cache) makes this acceptable.

## Acceptance criteria
| AC | Result | Evidence |
|---|---|---|
| AC1 | **PASS** | `make check` `services=12 bad=0`, ALL OK; `config --images` 0 `:latest`/bitnami, every image tagged (`:1.0.0`, minio release tag) |
| AC2 | **PASS** | §4: every image VOLUME covered; dangling 22 → 22 |
| AC3 | **PASS** | §1: fresh clone, plain `up -d`; healthy +35 s, bronze/silver +51 s, gold facts +97 s (targets ≤ 2 / 5 / 12 min); no-cache build 66 s / ≈ 604 MB; porcelain empty |
| AC4 | **PASS** | §1 table; random keys accepted by MinIO (clone and owner, §2), count-only evidence |
| AC5 | PASS (Build, review round 1) | `make down` 5 s, `database system is shut down`, no new snapshot; not re-run in Release |
| AC6 | **PASS** (re-run) | §8a: two daemon restarts after the F5 fix (af8dbc9); stops 36 s / 30.3 s, no abort, no restart-manager stop on restore; all healthy by T0 + 2 min 18 s / T0 + 59 s with no command; `make test` 38/38, bronze = Kafka, silver = PG; `ac6/rerun-*`. First run FAILED (§8, F5) |
| AC7 | PASS (Build, review round 1) | all 7 rows ≤ 3 min; row (2) healed by the watchdog. The Postgres-stop row was re-exercised in Release (N3, §5) |
| AC8 | **PASS** (N3 gap closed) | §5: give-up after 3 attempts, nothing restarted while FAILED, `re-armed` 1 s after `make cdc-restart` |
| AC9 | PASS (Build, review round 1) | Release spot checks: `make status` rc 0 on the healthy stack (§2, §8 recovery), rc 2 naming `spark` + lake lines while Spark was down (§8) |
| AC10 | **PASS** | §10 |
| AC11 | **PASS** | §9: 60 min window; per-volume growth per hour, day and week in the README "Maintenance" table; logs bounded by AC10 |
| AC12 | **PASS** | §1: every block ran unedited; the `tail -3` mismatch was fixed (`tail -4`, 45257ca); placeholder grep empty |
| AC13 | **PASS** | every service name ≥ 2 mentions in README; image tags as in compose (reviewed in round 1, re-checked) |
| AC14 | **PASS** | sections present (round 1). Spot runs: the Postgres-stop row (§5), the reset row (`make clean-start`, §2) and the disk row commands (AC11 sampler) behave as written. The daemon-restart row explains the cause and the recovery command (F5) |
| AC15 | **PASS** | §3: `diff -r b0 b1` empty; E0 as expected; make targets rc 0; `make test` 38/38 twice; unit tests 60/48/83 |
| AC16 | **PASS** | PR #6, Actions run 46189013988 on c09ba59: `check` pass (8 s), `unit-python` pass (31 s), `unit-spark` pass (4 m 35 s); `gh pr checks 6` all pass |
| AC17 | **PASS** | bare `make` prints the help in the fresh clone (§1); `unit-test` runs all three suites (§6) |
| AC18 | **PASS after the F1 fix** | §7 |
| AC19 | **PASS** | §6 |

## Findings and dispositions
| # | Finding | Disposition |
|---|---|---|
| F1 | `make test` T5-AC1 printed the last `minio-init` line, which contains the Spark access key (`spark_user=…`), on stdout. Since B1 that key counts as a secret | **Fixed** by the orchestrator in 45257ca (`sed` mask in `infra/smoke_test.sh`). Verified after the restart: 0 occurrences in the full `make test` output, field reads `spark_user=<masked>`. The phase-1 scratch log was masked by hand |
| F2 | `minio-init` names the Spark access key in **3** lines (`user <key> created/updated`, `policy lake-rw attached to <key>`, `ok … spark_user=<key>`), not only the `ok` line the review named | Backlog item "mask the key in the minio-init log" must cover all 3 lines (F13 froze `infra/minio/*` for Task 6). Accepted residual risk N-A6 unchanged (logs are readable by the same people as the container env) |
| F3 | In phase 1 my own tool output showed the **fresh clone's throwaway** Spark access key once (my redaction covered only `spark_user=`) | That clone's `.env` was deleted and its stack and volumes removed (`down -v`). The value is in no file and not in the repo. The owner's keys were never displayed. Lesson: redact with a pattern for the value (`spark-[A-Za-z0-9]{14}`), not a field name |
| F4 | The owner's `POSTGRES_PASSWORD` and `MINIO_ROOT_PASSWORD` are 24 characters long (`make env` makes 32) | Information only: set by the owner, not the placeholders (git = 0); no action |
| F5 | **AC6**: a daemon restart can leave `spark` stopped (systemd `TimeoutStopSec=45s` < spark stop budget 60 s; §8) | Was blocking for the release. Back to the architect (options a/b/c in §8), then re-run AC6. README documents the workaround meanwhile. Update 2026-11-28: root cause and fix in ADR 0006 release addendum; PO approved R-Q1 = (a), R-Q2 = accept; R3 implemented (spark 35 s, gold 30 s, `make check` rule ≤ 35 s); **Closed**: fixed by af8dbc9; AC6 re-run (R4) PASS on 2026-11-28 (§8a) |
| F6 | The Head of Data's restart ran twice (17:18:24Z and 17:19:30Z) | The second one is the announced T0 and the one evaluated. The first one (steady state) recovered by itself, unpolled |
| F7 | After ADR 0006 R3 (spark `stop_grace_period` 60 s → 35 s, gold 40 s → 30 s) three Spark-side comments are stale: `spark/app/main.py` L31 ("a hard watchdog below compose's stop_grace_period (60 s)"), `spark/tests/test_main.py` L48 (`assertLess(SHUTDOWN_WATCHDOG_SEC, 60)  # below compose stop_grace_period`) and `spark/app/gold_service.py` L18 ("compose stop_grace_period 40 s") | **Backlog** (Head of Data, R-Q2 accepted 2026-11-28): F13 freezes `spark/` in Task 6, so fix the wording in the next task that may touch Spark code. No behaviour impact: Docker now SIGKILLs a hung drain at 35 s, before the 50 s in-app watchdog |

## Not proven
- **AC6 from a fully steady state** (every service ≥ 5 min old): R-A ran with spark/gold only ≈ 1.5 min old (§8a
  deviation). Recovery without a command is proven for both a hung drain (SIGKILL at 35 s) and a graceful one.
- **Hosts whose systemd stop timeout is shorter than 45 s** are not covered by the 35 s budget; the README optional
  drop-in covers them.
- A **real host reboot** was not tested (optional; the Head of Data did not run one).
- **AC16 CI** passed on PR #6 (run 46189013988).
- **A truly new machine:** base image pulls (≈ 10.5 GB on disk) were not measured. The base images stayed on the host
  per Q1 a, so the AC3 timing is "no project images, base images present". The `--no-cache` build gives the real build
  time for the project images.
- AC5, AC7, AC9 and the AC13/AC14 deep reads were proven in Build and review round 1 on the same code and were not
  fully re-run in Release. `make test-ac13` / `make test-ac14` were not re-run either (no code change since, E0).
- AC11 ran over a window that includes the AC6 restarts, Spark's 5-minute outage and one smoke-test quiet window. The
  per-day figures are therefore a slight under-estimate of uninterrupted running (§9).

## Runbook (short)
- **Deploy:** `make env` → `docker compose up -d` → wait for `docker compose ps -a` (all healthy, inits `Exited (0)`,
  ≈ 35 s on a warm host) → `make status` → `make test` (≈ 9 min, after ≥ 5 min of streaming).
- **Restart:**
  - Stop and start, keeping data: `make down` / `docker compose up -d`.
  - One service: `docker compose restart <svc>`.
  - After a daemon restart or reboot: `make status` after ≈ 5 min; everything comes back by itself (AC6, §8a). If a
    service is still found `Exited` (e.g. a host with a shorter systemd stop timeout), run `docker compose up -d`.
- **Logs:**
  - `make logs SVC=<svc>`; `json-file`, 10 MB × 3 per container; `docker compose logs --since 10m <svc>`.
  - Connector: `make cdc-status`, `docker compose logs cdc-watchdog`.
  - Lake: `make lake-ls`, `make spark-logs`, `make gold-logs`.
  - Daemon: `journalctl -u docker`.
- **Common failures:**
  - Connector task `FAILED` after a Postgres stop: auto-healed by `cdc-watchdog`; manual `make cdc-restart`.
  - Watchdog `giving up`: read `docker compose logs connect`, fix the cause, then `make cdc-restart` (it re-arms itself).
  - `required variable … missing`: `make env`.
  - Disk: `make lake-optimize` weekly; the lake grows ≈ 1 GiB/day (§9).
  - Full reset: `make clean-start` (wipes all data).
- **Where state lives:** `mini-data-platform_{pg_data,kafka_data,minio_data}`. No backup.

## Rollback
Check out the previous release (`main`, Task 5) and `docker compose up -d --build`. It rebuilds the Task 5 images if
they were removed. No data migration is involved.
