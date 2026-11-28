# ADR 0006: Task 6 – hardened compose conventions, a gated connector watchdog, a no-JVM `make status`, a scratch-project test database, CI

- Status: accepted – **APPROVED** (re-check 2026-11-28, see "Re-check"); Design approved by the Head of Data 2026-11-28; release addendum (AC6 F5) APPROVED (Head of Data R-Q1 = a, R-Q2 = accept), R4 re-run PASS
- Date: 2026-11-28
- Task: 6
- Author: data-architect (agent), approved by: Head of Data (Design approval, 2026-11-28)

## Re-check (2026-11-28) – verdict APPROVED

I re-read `docs/specs/task-6.md` (commit `15726eb` plus the uncommitted working tree with the analyst's B1 changes)
against this ADR. All three blockers are resolved:

| # | Resolution in the spec | Matches the ADR |
|---|---|---|
| B1 | Head of Data decided **(a)** on 2026-11-28. F1: `make env` generates 5 values: 3 secrets of 32 `[A-Za-z0-9]`, `MINIO_ROOT_USER=admin-<14>` and `SPARK_S3_ACCESS_KEY=spark-<14>`. AC4 loops over the 5 keys and expects `len` 32/20, `charset=ok`, `placeholder=differs`, `git=0`, `printed=0`, `keys-differ`, then `minio-init` exit 0 with the random keys. Block 3, R16, Known limitations, Out of scope, discovery F and the Upgrading note record CVE-2026-41145 / -40344 as an accepted residual risk | yes (§5, §11) |
| B2 | AC3 (and Q1, D1) use `docker compose down -v` + `docker image rm $(docker compose config --images \| grep '^mini-data-platform-' \| sort -u)` and record the remaining count | yes |
| B3 | AC10 uses the non-reclaimable rule (`anon + kernel − slab_reclaimable` < 90 % of `mem_limit`, `oom_kill = 0`, `OOMKilled=false`, ≤ 6 GB stack sum) with a `NONRECL` helper reading cgroup v2 `memory.stat`/`memory.events`; spark's `2560m` escalation applies only at non-reclaimable ≥ 90 % | yes (§7) |

Names and paths (`cdc-watchdog`, `make simulator-test`, `infra/make_env.py`, prerequisites, 53 simulator tests) match
§1–§12. The Head of Data approved the Design (spec, `## Data model`, this ADR) on 2026-11-28. Build may start with step
0 = B0 capture (§12). One non-blocking note was added (§14 N-A6).

## Build addendum (2026-11-28) – rulings on three Build findings

The verdict stays **APPROVED**. All checks below were read-only (`docker image inspect`, file reads).

| # | Finding | Ruling |
|---|---|---|
| A1 | **Image IDs changed after the rename** (spark `840faf647b94` → `24c2c4a1a437`; minio also got a new ID). The cause is that compose writes `com.docker.compose.service` into the image config, so services sharing one tag (spark/gold, minio/minio-init) produce a new config digest | **Confirmed; O6's "same image ID" was wrong.** I checked that `mini-data-platform-spark:task5` (label `service=gold`) and `:1.0.0` (label `service=spark`) have different IDs but an **identical `RootFS.Layers` list**. The `:1.0.0` and `:latest` tags of simulator and consumer share their layers too. I cannot re-check minio's layers because its old ID is no longer on the host; the devops-engineer's check stands. **Rule: F13 / AC15 evidence compares content (the `RootFS.Layers` digests, or the code/conf/jar sha256 as in `infra/fingerprint.sh` C7) and never image IDs or tags.** `infra/fingerprint.sh` complies: it prints image names to stdout only as run metadata (line 338), and none of the B0 evidence files contains an image ID or tag |
| A2 | `kafka_probe.py` sets `group.id=mdp-status-probe-assign-only` (librdkafka requires one) | **Accepted.** It uses `assign()` only, never `subscribe`, and never commits, so there is no JoinGroup and no OffsetCommit and the broker stores nothing. `make groups` lists only `shop-cdc-printer`. This meets §3's real requirement ("no consumer group is created"); a client-side `group.id` string is not a group. The distinctive name makes it easy to spot if a later change ever commits. Keep `enable.auto.commit=false` explicit |
| A3 | On the rolling update, compose re-attached the old anonymous volumes under the new tmpfs paths. The fix is `up -d -V --no-deps kafka schema-registry connect`, documented in README "Upgrading" | **Accepted as a one-time upgrade step.** `-V` (`--renew-anon-volumes`) replaces only **anonymous** volumes; the named volumes `kafka_data`/`pg_data`/`minio_data` are kept, so no data is lost. Those 3 services hold no state in their anonymous volumes (empty secrets/config dirs, Connect's unused `/kafka/data`, and `/kafka/logs` with the dropped log file). A fresh clone never needs it. The dangling count rose 17 → **22** (+5 = the 5 volumes found in probe V1). **AC2's `N0` is taken after this step (22 on this host).** The criterion is "no growth across `down` + `up`", not zero. The README's `docker volume rm <id>` (no `prune`) is correct, because pruning could hit other projects. Note: README "Upgrading" also suggests removing `spark:task5`. That is fine, but rollback then rebuilds the Task 5 image from the reverted tree instead of reusing the tag (the Consequences "Rollback" paragraph says the tag is still on the host) |

## Release addendum (2026-11-28) – AC6 failure F5: daemon restart left `spark` stopped

**Verdict: APPROVED (compose + check + README change below). The Head of Data approved R-Q1 = (a) (compose only; the (b) drop-in is optional README hardening) and R-Q2 = accept on 2026-11-28.**
All checks were read-only: the docker journal (`journalctl -u docker`, both daemon PIDs), `systemctl show docker`,
`docker inspect`, `docker info`, and the moby source at the exact running daemon version.

### R1. Root cause (verified)

Host: Docker Engine **29.10.1** (`docker-ce-29.10.1-1.fc45`, commit `54cd494`), `LiveRestoreEnabled=false`.

1. **The 45 s comes from Fedora, not from Docker.** `docker-ce`'s `docker.service` sets no `TimeoutStopSec`, so it inherits
   systemd's `DefaultTimeoutStopUSec=45s` (Fedora "Shorter Shutdown Timer"; upstream systemd uses 90 s). Fedora's
   `/usr/lib/systemd/system/service.d/10-timeout-abort.conf` (package `systemd`) adds `TimeoutStopFailureMode=abort`,
   so systemd SIGABRTs dockerd when the timeout expires. `KillMode=process` kills only dockerd, so the containerd shims
   and the containers stay alive.
2. **The compose stop budget was above 45 s.** dockerd stops all containers in parallel and waits up to each
   container's `StopTimeout`. Spark's is 60 s (`stop_grace_period`) and gold's 40 s. At T0 (17:19:30Z), Spark was 34 s
   into its catch-up after restart #1. Kafka went away under a running batch, so the drain hung (`UnknownHostException:
   kafka`). Postgres and connect were SIGKILLed at their 30 s. systemd aborted dockerd at 17:20:15Z (45 s), while
   Spark was still alive.
3. **The decisive step: the new daemon itself stopped Spark and marked it "manually stopped".** The release report says
   Spark "exited while no daemon was running". The journal shows otherwise. The new dockerd (PID 3056641) logged
   `Restoring containers: start.` at 17:20:15.43Z and then, at **17:20:15.49Z, `stopping restart-manager`
   container=467b8279…** (= `mini-data-platform-spark-1`). Spark then exited at 17:20:20.37Z: its own 50 s watchdog,
   17:19:30 + 50 s, exit 1. In moby `docker-v29.10.1`:
   - `daemon/daemon.go` L462–486 (restore): a task still alive with live-restore off goes to `shutdownContainer(c)` ("shutting
     down container considered alive by containerd").
   - `daemon/kill.go` L80–96: `killWithSignal` calls `ExitOnNext()` (which logs `stopping restart-manager`) and, because the
     new daemon is **not** shutting down (`!daemon.IsShuttingDown()`), sets **`HasBeenManuallyStopped = true`** and
     checkpoints it to disk.
   - `daemon/internal/restartmanager/restartmanager.go` L84: `unless-stopped` restarts only if `!hasBeenManuallyStopped`,
     so restore's `c.ShouldRestart()` (`daemon.go` L581) is false and Spark is not put on the restart list.

   The rule is: **any container that is still alive when dockerd is aborted is stopped by the next dockerd and is
   treated like `docker stop`, so `unless-stopped` never restarts it.** Restart #1 (17:18:24Z) did not hit this,
   because every container had stopped within 30.3 s.
   - Related upstream report: moby#47792.
   - The post-recovery `docker inspect` (all `RestartCount` 0, spark `exit=1`, `FinishedAt` 17:20:20.37Z) matches.
   - The `HasBeenManuallyStopped` flag itself is not in the inspect API, and the manual `docker compose start spark`
     reset it. It cannot be read afterwards without root (`config.v2.json`). The journal line and the source path are
     the evidence.
4. The data path was not at fault. The forced exit is data-safe by design (`spark/app/main.py` `_force_exit`: an
   interrupted batch is re-run, and its Delta writes are skipped by their txn ids, ADR 0005 §5.2). The release's
   reconciliation (T5-AC7/AC9 exact) confirms it.

**So the failure needs two conditions together:** (i) the containers' worst-case parallel stop is longer than systemd's
stop timeout, and (ii) moby's restore path treats a container that is still alive as manually stopped. We cannot change
(ii). We can remove (i).

### R2. Options

| # | Option | Pros | Cons | Verdict |
|---|---|---|---|---|
| a | **Every container's stop budget ≤ 35 s via compose only**: spark `stop_grace_period` 60 s → **35 s**, gold 40 s → **30 s**; the rest are already ≤ 30 s. Docker SIGKILLs Spark at 35 s, so the in-app 50 s watchdog can no longer be reached and is never touched | In-repo, no host change, works on a clean machine. **No code change, so F13 stays intact (no exception needed):** compose is F2 scope. The worst case drops from 60 s to 35 s, 10 s under Fedora's 45 s (restart #1 shows ≈ 0.3 s of daemon overhead) | Spark's normal graceful path (drain budget 30 s, `spark/app/main.py` `DRAIN_BUDGET_SEC`) still fits. A **hung** drain now ends by SIGKILL at 35 s instead of `os._exit(1)` at 50 s. That is data-equivalent (both are a non-graceful exit, txn-id idempotent) but loses the `graceful stop … exceeded` log line (exit 137 instead of 1). The `main.py` comment "below compose's stop_grace_period (60 s)" becomes stale; it is frozen by F13, so it is recorded here and fixed in a later task | **Chosen** |
| b | Host prerequisite: systemd drop-in `/etc/systemd/system/docker.service.d/10-stop-timeout.conf` with `[Service]` `TimeoutStopSec=120` (one-time `sudo`, `daemon-reload`) | Covers any future slow service; no compose change | A host change outside the repo: a "clean machine" fails AC6 again until the owner does it. It also slows every host shutdown by up to 120 s. Only Fedora-like hosts need it | **Optional hardening**, documented in README, not a prerequisite and not part of AC6 |
| c | a + b | Belt and braces | (b)'s cons; AC6 would then not show that the repo alone is enough | Not chosen as a requirement (b stays optional) |
| d | `restart: always` for long-running services | moby restarts `always` containers even when the flag is set (`restartmanager.go` L82), so the system heals itself whatever the timing | Breaks F6 ("a container stopped by hand stays stopped"), the CLAUDE.md convention and `make check` (`infra/compose_check.py` L41). A daemon restart during `make spark-reset` or `make gold` (spark/gold deliberately stopped) would start a second writer while the lake is being reset | Rejected |
| e | A self-healing sidecar (the watchdog starts `spark` through the Docker socket) | Heals anything | The Docker socket is root-equivalent inside a container; it is a new privileged component | Rejected |
| f | `live-restore: true` in `/etc/docker/daemon.json` | Containers keep running across a daemon restart | A host change (sudo). It turns AC6 into a no-op instead of proving recovery, and it does not cover a host reboot | Rejected |

Why not a narrow F13 exception to lower `SHUTDOWN_WATCHDOG_SEC` to ≈ 30 s: it would only keep a log line and an exit
code, and it would reopen the frozen Spark code and AC15's E0 diff for no data or availability benefit. Option (a)
gets the same 35 s bound without touching code.

### R3. Decision – exact changes (owner: **devops-engineer**; no data-engineer work)

1. `docker-compose.yml`:
   - spark `stop_grace_period: 35s`. Rewrite the comment above it: the drain budget is 30 s; 35 s keeps every
     container's stop ≤ 35 s, under Fedora's 45 s `DefaultTimeoutStopSec` (ADR 0006 release addendum R1). A hung drain
     is SIGKILLed, which is data-safe (txn ids).
   - gold `stop_grace_period: 30s`. Comment: the scheduler's 20 s child grace + margin, ≤ 35 s rule.
   - No other value changes (postgres/connect/kafka/schema-registry 30 s, watchdog 10 s, consumer 15 s).
2. `infra/compose_check.py` (run by `make check` and CI): a new rule for every service whose restart policy is not
   `on-failure`: `stop_grace_period` (compose default 10 s if unset) **≤ 35 s**, message `stop_grace_period > 35s
   (systemd 45 s stop timeout, ADR 0006 R3)`. Add one negative test case if the check has tests.
3. `README.md`:
   - In the daemon-restart runbook row / Known limitation, explain the cause in one paragraph: on Fedora, systemd
     allows 45 s; a container still running when dockerd is aborted is not restarted by `unless-stopped`.
   - Give the recovery command: `docker compose up -d` (idempotent; starts only what is stopped).
   - Add the optional (b) drop-in with its exact 3 commands, marked "optional, not required".
   - Remove the AC6 workaround wording once the re-run passes.
4. No change to `spark/app`, `spark/conf`, `spark/tests` or any data contract. The stale `main.py` comment and the
   `test_main.py` L48 rationale ("below compose stop_grace_period") go to the backlog for the next task that may
   touch Spark code.

### R4. AC6 re-run (Head of Data runs `sudo systemctl restart docker`; the devops-engineer records)

Preconditions:
- The changed compose is deployed (`docker compose up -d`, which recreates spark and gold).
- `docker inspect -f '{{.Name}} {{.Config.StopTimeout}}' $(docker compose ps -q)` shows every value ≤ 35.
- `make check` rc 0.
- The stack is ≥ 5 min healthy and `make status` rc 0.

Steps:
1. **R-A (steady state):** restart at T0. Read-only polls every 10 s until all are healthy (≤ 5 min).
2. **R-B (catch-up, the F5 scenario):** wait for spark's `queries started` log line after R-A's recovery, then
   restart again **≈ 30 s later**, while Spark is still in its first batches. Poll the same way.

Pass for each restart:
- The journal shows `Daemon shutdown complete`, and the time between `Stopping docker.service` and `Stopped` is
  **< 45 s**. There is **no** `State 'stop-sigterm' timed out. Aborting`.
- The new daemon logs **no** `stopping restart-manager` between `Restoring containers: start.` and `Loading
  containers: done.`
- All long-running `StartedAt` > T0 and `(healthy)` ≤ 5 min with no command typed. The one-shots are not re-run.
- `make status` rc 0, connector + task `RUNNING`, `OOMKilled` false.
- After R-B: `make test` ALL PASS (38/38), with T5-AC7/AC9 exact.

The release report records both stop durations, and the spark exit code at each stop (0 graceful, 137 = SIGKILL after
35 s; both acceptable).

**Result (2026-11-28): the R4 re-run passed** – R-A stop 36 s (spark SIGKILLed at 35 s), R-B stop 30.3 s (spark exit 0), no abort, all healthy with no command, `make test` 38/38; see `docs/handovers/task-6-release.md` §8a.

### R5. Questions for the Head of Data

- **R-Q1:** Is (a) alone acceptable (in-repo, no host change), with (b) only as optional README hardening? The architect
  recommends yes.
- **R-Q2:** Do you accept that a hung Spark drain now ends by SIGKILL at 35 s (exit 137, no `forcing exit` log line)
  instead of the in-app forced exit at 50 s, with the stale code comment deferred because of F13? The architect
  recommends yes: it is data-equivalent.

Sources:
- moby `docker-v29.10.1`, all on github.com/moby/moby/blob/docker-v29.10.1/:
  - `daemon/daemon.go` (restore, L462–486 and L581)
  - `daemon/kill.go` (L80–96)
  - `daemon/internal/restartmanager/restartmanager.go` (L46–95)
  - `daemon/container/container.go` (`ExitOnNext` L418, `ShouldRestart` L547)
- https://github.com/moby/moby/issues/47792
- https://fedoraproject.org/wiki/Changes/Shorter_Shutdown_Timer
- https://docs.docker.com/engine/containers/start-containers-automatically/

## Verdict (original, 2026-11-28 – superseded by the re-check above)

**CHANGES NEEDED – spec edits only, the design is complete.** The spec (`docs/specs/task-6.md`: F1–F14, AC1–AC19,
N1–N9, Q1–Q10 decided) and the data model (D1–D4, I1–I8) fit the platform. Every design point the spec left to the
architect is decided below. Probes back every *(verify)* marker. Build can start as soon as the analyst has applied the
three items below. They change acceptance text and one Head of Data premise, not the design, so this ADR does not need a
second architect pass if they are applied as written.

| # | To | Blocking item | Why |
|---|---|---|---|
| **B1** | analyst → **Head of Data** | **The "MinIO archived, no CVE trigger known" premise no longer holds.** CVE-2026-41145 and CVE-2026-40344 (CVSS 4.0 8.8, published 2026-04-22) affect every MinIO release from `RELEASE.2023-05-18` to before `RELEASE.2026-04-11T03-20-12Z`, which includes our `RELEASE.2025-10-15T17-29-55Z`. The flaw is in the `PutObject` / `PutObjectPart` / Snowball-extract path (unsigned-trailer streaming): anyone who knows a **valid access key** can write objects into any bucket that key can write to, without the secret. The fix exists only in MinIO AIStor (commercial); the open-source repo is archived. Our two access keys are the `.env.example` defaults `admin` and `spark-lake`, so they are **public**. Proposal (section 5, Q2 b extended): `make env` also replaces `MINIO_ROOT_USER` and `SPARK_S3_ACCESS_KEY` with random 20-character values. That removes the precondition of both CVEs (the attacker needs a valid access key) at zero runtime cost. F1, AC4 (loop over 5 keys, length ≥ 16) and Known limitations (name the CVEs, loopback-only exposure, keys random) change accordingly. ADR 0005 itself said "re-evaluate … whenever a CVE affects the S3 API path we use". Replacing MinIO stays out of scope (spec Out of scope). | A Head of Data risk decision (security) plus a change to F1 wording ("keeps all other lines as in `.env.example`") |
| **B2** | analyst | **AC3's `docker compose down -v --rmi local` does not remove the project images.** Docker docs: `--rmi local` removes "only images that don't have a custom tag". After F2 (3) every project image has a custom tag (spark and minio already have one today), so the "cold" deploy would reuse them. Replace with: `docker compose down -v` then `docker image rm $(docker compose config --images \| grep '^mini-data-platform-' \| sort -u)`. That keeps base images and other projects' build cache (Q1 a). | AC3 would not test a cold build |
| **B3** | analyst | **AC10's "< 90 %" rule, measured by `docker stats`, already fails on the unchanged Task 5 limits at steady state.** Read-only measurement on the live stack after 9–10 h: `spark` 1.81 GiB / 2 GiB = **90.3 %**, `minio` 650–721 MiB / 768 MiB = **85–94 %**. The cgroup breakdown shows this is mostly reclaimable kernel memory, not a leak or OOM risk: spark `anon` 1 542 MiB + `slab_reclaimable` 279 MiB; minio `anon` 322 MiB + `file` 289 MiB (page cache); `oom_kill` = 0 for both. Proposed AC10 rule (section 7): record `docker stats` as in T5-AC21. If a service is at ≥ 90 %, attach its `memory.stat` breakdown; the service passes if **non-reclaimable = `anon` + `kernel` − `slab_reclaimable` < 90 %** of `mem_limit` and `memory.events oom_kill = 0`. The ≤ 6 GB whole-stack check uses the same figure. | Without it, AC10 FAILs on limits that Task 6 does not change, or forces limit raises that only let more cache grow |

Non-blocking notes for the analyst, the modeler and the builders are in section 14.

| # | Topic | Section |
|---|---|---|
| 1 | F14 disposable test database | 1 |
| 2 | Connector watchdog `cdc-watchdog` (F4, AC7 row 2, AC8) | 2 |
| 3 | `make status` mechanism (F7, D2, I7) | 3 |
| 4 | Compose conventions: logging anchor, limits, tags, image `VOLUME`s, CPU, SELinux (F2) | 4 |
| 5 | `make env` (F1, Q2 b, B1) | 5 |
| 6 | Shutdown order and start-up tolerance (F3, F6) | 6 |
| 7 | Memory budget and the AC10 measurement rule | 7 |
| 8 | Make entry points (F9) | 8 |
| 9 | CI (F10) | 9 |
| 10 | Prerequisites: Docker/Compose minimums, disk, host tools (F11) | 10 |
| 11 | Accepted risks carried forward | 11 |
| 12 | File ownership and order for Build | 12 |
| 13 | Probe results | 13 |
| 14 | Notes for other roles | 14 |

## Context

Course guide Task 6: "Fully automated docker-compose.yml with all services" and "documentation on how to deploy the
project from scratch". CLAUDE.md adds the DoD (a clean machine, healthchecks, named volumes, one network, checkpoints,
restart policies, README) and the conventions: pinned tags, never `:latest`, never bitnami, `restart: unless-stopped`,
a named volume for state, `:z`/`:Z` on bind mounts, config only from env, no secrets in git. Lecture 2 stage 5
(Release: CI/CD, tests, runbook) and stage 6 (Operate: monitor freshness and errors, fix incidents), and lecture 2
slide 22 ("automation checks the rules"), set the scope.

The Head of Data decisions that shape this ADR are Q2 b (`make env`), Q3 a (watchdog: curl image + `cdc-ctl.sh`,
bounded, gives up loudly), Q4 a (no autoheal, no Docker socket), Q5 a (`make status`), Q6 a (CI without E2E), Q7 a
(daemon restart run by the Head of Data), Q8 a (manual lake maintenance), Q9 a (Debezium superuser stays), and F14
(automated `advance_status` test against a disposable PostgreSQL).

Constraints:
- **Platform as released in Task 5** (11 services, ADR 0001–0005). F13: no change to data contracts, simulator
  behaviour, the connector JSON, or the Spark/gold logic. B0 fingerprints must be captured from the running Task 5
  stack before anything here is deployed (D1, I3).
- **Memory**: whole stack ≤ 6 GB (T5 N4); new services small (N1: watchdog ≤ 64 MB).
- **Host**: Fedora (SELinux), Docker Engine 29.10.1, Compose v5.8.0 (measured); CI on GitHub-hosted Ubuntu.
- **The running stack must not be touched** during Design: every probe below ran in separate compose projects
  (`t6probe`, `t6probe-simtest`) without host ports, or read-only against the live stack, and was removed afterwards.

## Options

### O1. F14 disposable database (R13)
1. **Separate test compose file, run as its own project (`-p mdp-simtest`): a `postgres:16.16-trixie` service with
   PGDATA on a tmpfs plus the simulator image with the test files bind-mounted read-only; `down -v` always. Chosen.**
   The same command runs locally and in CI. The healthcheck-gated `depends_on` replaces wait loops. There is no host
   port, and the project network cannot resolve the stack's `postgres`. The tmpfs means no anonymous volume (probe S1:
   dangling count unchanged). It needs no change to the simulator image.
2. A GitHub Actions `services:` container. Works only in CI, so `make unit-test` would need a second mechanism, and the
   service publishes a host port. Rejected.
3. A scratch database inside the stack's Postgres. Breaks R13 and AC19 ("stack stopped"). Rejected.
4. Plain `docker run` × 2 plus a network in a script. Works, but re-implements the healthcheck gating and cleanup that
   compose provides. Rejected in favour of 1.

How the tests get their files: (a) bake `tests/` into the image (change `.dockerignore`): this changes the runtime
image, which AC15 asks us to avoid. (b) Mount the whole `./simulator` over `/app/simulator`: this would test the
working tree instead of the shipped code. **(c) Mount only `./simulator/tests` → `/app/simulator/tests:ro,z` and
`./data` → `/app/data:ro,z`: chosen.** The tests then run against the image's code, `psycopg` is already a runtime
dependency of the image, and `test_csvmodel.py`'s `parents[2] / "data"` resolves to `/app/data` (probe S1: 53 existing
tests OK in the container).

### O2. Watchdog form (F4)
1. A `watch` mode of the `connect-init` service. Impossible as a mode of the *service*: `connect-init` is a one-shot
   with `on-failure:3`, and Docker does not restart `on-failure` containers on a daemon restart (Docker docs), so the
   watchdog would be gone exactly when F6 needs it.
2. **A new long-running service `cdc-watchdog` = the same `curlimages/curl:8.23.0` image and the same
   `connect/cdc-ctl.sh` with a new `watch` mode. Chosen.** No new image, `unless-stopped`, survives a daemon restart.
3. A Python watchdog in the consumer image. More code and another runtime for a 40-line loop. Rejected.

### O3. What counts as a restart attempt
1. Count every restart call. A Postgres outage longer than N × backoff exhausts the budget, and the connector then
   stays `FAILED` after Postgres returns. A human is needed for a failure that heals itself.
2. **Gate each attempt on a TCP check of the connector's database (`nc -z -w 2 <database.hostname> <database.port>`,
   both read from the connector JSON). Chosen.** While the database is unreachable the watchdog waits without spending
   attempts, so long outages heal automatically. Attempts are only spent while the database accepts connections, and N
   failures then really mean a non-retriable error (bad config, invalidated slot, wrong password), which is what F4
   wants to surface. Probe W3: busybox `nc -z` returns 0 / 1 correctly; curl's `telnet://` cannot tell "connected" from
   "DNS timeout", so it is not used.

### O4. `make status` mechanism (I7)
1. Everything through JVM CLIs (`kafka-get-offsets.sh`, `spark-sql`). Violates "no JVM" and the 30 s budget. Rejected.
2. Host tools (`kcat`, `mc`, `jq` on the host). New host dependencies. Rejected.
3. **A host orchestrator (`python3`, stdlib only) that reads Docker state via the CLI and starts two short in-network
   probe containers in parallel: the consumer image (confluent-kafka: watermarks, heartbeat timestamp; urllib: Connect
   status) and the minio image (`mc`: checkpoint files, Delta `_last_checkpoint`, prefix listing). Chosen.** Probes:
   Kafka 0.06 s inside the container, MinIO about 1.0 s per container round trip, Docker state 0.2 s.

### O5. `make env` generator
1. `sed` + `/dev/urandom` in the Makefile. Hard to make "never overwrite" race-free and the mode `600` independent of
   umask, and quoting secrets in make recipes is error-prone.
2. **`python3` stdlib (`secrets`, `os.open(O_CREAT|O_EXCL, 0o600)`). Chosen.** `O_EXCL` makes "never overwrite" atomic,
   and the mode is set at creation whatever the umask. `python3` is already a README prerequisite (`make test`).

### O6. Local image tags
1. Per-task tags (`:task6`). Meaningless per component, and they change on every task even when the content does not.
2. Git SHA via an env variable. Not a literal pin, and it breaks the "compose alone pins everything" rule.
3. **One platform release tag for all project-built images, `1.0.0` (Task 6 = first release), bumped semver-style
   on change. Chosen.** The MinIO image keeps its upstream release tag. `spark:task5` is renamed: `spark/` is
   unchanged in Task 6, so the build cache gives the **same image ID** under the new tag, which also serves as
   evidence for F13.

### O7. The Debezium image's `VOLUME`s (`/kafka/data`, `/kafka/logs`) and its unbounded log file
1. Named volumes. They keep a log file nobody needs and add two volumes to AC2.
2. tmpfs only. `connect-service.log` (hourly `DailyRollingFileAppender`, never deleted; measured about 120 KB/h) would
   fill a size-capped tmpfs after days.
3. **tmpfs for both paths and drop the duplicate file appender from the Debezium log4j config, so the stdout copy
   (json-file `10m × 3`) is the only one. Chosen.**

### O8. CPU limits
1. `cpus:` per service. CPU is compressible, so a limit throttles instead of protecting anything. It would slow Spark's
   catch-up after an outage (N4 recovery) and JVM starts, and could push JVM healthchecks into timeouts. Rejected.
2. **No CPU limits (and no `cpu_shares`). Chosen.** Documented. Re-evaluate only if AC6/AC7 shows healthcheck
   timeouts under contention.

### O9. Clean Postgres shutdown (F3)
1. A stop hook or a pre-stop script. Not a compose feature for `down`.
2. **`connect` `depends_on: postgres: condition: service_healthy`. Chosen.** Compose "always starts and stops
   containers in dependency order" (Docker docs, startup-order page); probe F3: `stop` took Connect down first, then
   Postgres logged `database system is shut down`. The start-up cost is nil: Postgres is healthy long before Kafka.

### O10. Spark unit tests in CI (F10, R11)
1. Local only. The 83 Spark tests are the largest code suite, so leaving them out of CI weakens "automation checks
   the rules".
2. **A separate parallel CI job that builds the Spark image (≈ 1.9 GB base + 9 jars) and runs `make spark-test`,
   `timeout-minutes: 30`. Chosen.** Pre-approved fallback (no new ADR): if the job's median exceeds 20 min or it fails
   for runner reasons (disk, network) on two PR runs, move it to local-only and record that in README + the release
   report.

## Decision

### 1. F14 disposable test database (O1)

Files (devops-engineer): `infra/simtest/compose.yml`, `infra/simtest/run.sh` (bash). Test module (data-engineer):
`simulator/tests/test_advance_status_db.py` (name as in the spec).

`infra/simtest/compose.yml` (no `name:`; always run with `-p mdp-simtest`; it never joins the platform network):

| Service | Settings |
|---|---|
| `simtest-db` | `image: postgres:16.16-trixie`; env `POSTGRES_USER=simtest`, `POSTGRES_DB=simtest`, `POSTGRES_PASSWORD=${SIMTEST_PG_PASSWORD:?}`; `tmpfs: /var/lib/postgresql/data:size=256m` (covers the image `VOLUME`; no anonymous volume, fast); `mem_limit: 256m`; healthcheck `pg_isready -h 127.0.0.1 -U simtest -d simtest`, interval 1s, retries 30; **no `ports:`**; no restart |
| `simtest` | `build: ../../simulator` + `image: mini-data-platform-simulator:1.0.0` (the same tag as the stack, so an existing image is reused); `entrypoint: ["python"]`; `command: ["-m","unittest","discover","-s","simulator/tests","-t",".","-v"]`; env `SIMTEST_PG_HOST=simtest-db`, `SIMTEST_PG_PASSWORD=${SIMTEST_PG_PASSWORD:?}` (port/db/user default in the test); volumes `../../simulator/tests:/app/simulator/tests:ro,z` and `../../data:/app/data:ro,z`; `mem_limit: 256m`; `depends_on: simtest-db: service_healthy`; no restart |

`infra/simtest/run.sh`: generate `SIMTEST_PG_PASSWORD` per run (`od -An -tx1 -N16 /dev/urandom | tr -d ' \n'`,
never printed, never in git); `trap` cleanup; `docker compose -f infra/simtest/compose.yml -p mdp-simtest down -v
--remove-orphans` (clears leftovers), then `run --rm simtest`, keep its exit code, always `down -v --remove-orphans`,
exit with the test exit code. Not concurrency-safe on one host (fixed project name, on purpose: leftovers are always
cleaned); CI jobs run on separate runners.

Test module rules (data-engineer, binding with D4):
- Variables `SIMTEST_PG_HOST` (required; unset → **skipped** "no test database configured (SIMTEST_PG_HOST unset)"),
  `SIMTEST_PG_PORT` (5432), `SIMTEST_PG_DB` (`simtest`), `SIMTEST_PG_USER` (`simtest`), `SIMTEST_PG_PASSWORD`.
  `psycopg` not importable → **skipped** with that reason. Never read `POSTGRES_*` or `.env`.
- Refuse the stack's server: `SIMTEST_PG_HOST == "postgres"` → error. `SIMTEST_PG_DB` must start with `simtest`,
  otherwise error. Then D4.3: any of the 3 tables exists (`to_regclass`) → **error** (no skip, no drop).
- Build a `simulator.config.Config` directly with the test values and connect via `db.connection_kwargs` (D4).
- No fixed host port anywhere; nothing outlives `run.sh`.

Probe S1: 53 existing simulator tests ran OK in 3.1 s including the database start. A second run built the 3 tables
from the full seed (60/40/120 rows) through `load_plan` + `ensure_table` on PostgreSQL 16.16; `to_regclass` was null
before. `down -v` took 0.5 s, and no container, network or volume was left.

No change to `simulator/Dockerfile`, `.dockerignore` or `requirements.txt` (AC15 satisfied by design).

### 2. Connector watchdog `cdc-watchdog` (O2, O3)

**Compose block** (devops-engineer):

```yaml
  cdc-watchdog:
    <<: *service-defaults            # unless-stopped, platform, json-file 10m x 3
    image: curlimages/curl:8.23.0
    entrypoint: ["sh", "/connect/cdc-ctl.sh"]
    command: ["watch"]
    depends_on:
      connect:
        condition: service_healthy    # not connect-init: a 404 (not registered yet) is handled in the loop
    environment:
      CONNECT_URL: http://connect:8083
      CONNECTOR_NAME: shop-postgres-cdc
      WATCHDOG_INTERVAL_SEC: "15"
      WATCHDOG_MAX_ATTEMPTS: "6"
      WATCHDOG_BACKOFF_MAX_SEC: "120"
    volumes:
      - ./connect:/connect:ro,z
    mem_limit: 32m
    healthcheck:
      test: ["CMD-SHELL", "[ $$(( $$(date +%s) - $$(stat -c %Y /tmp/cdc-watchdog.alive) )) -lt 60 ]"]
      interval: 30s
      timeout: 5s
      retries: 3
      start_period: 30s
    stop_grace_period: 10s
```

**`watch` mode in `connect/cdc-ctl.sh`** (data-engineer; busybox `sh`, no new tools; `register|restart|status`
unchanged):

| Item | Rule |
|---|---|
| Loop | every `WATCHDOG_INTERVAL_SEC` (15 s): touch `/tmp/cdc-watchdog.alive`, `GET /connectors/$CONNECTOR_NAME/status`. Sleep as `sleep N & wait $!` under `trap 'exit 0' TERM INT` (probe W4: stops in 0.17 s; without it PID-1 `sh` ignores SIGTERM and waits for SIGKILL) |
| FAILED = | connector state `FAILED` **or** any task state `FAILED` (probe W1: after a Postgres stop the **connector stays `RUNNING` and only task 0 turns `FAILED`**, 21–50 s after the stop) |
| No action on | `RUNNING` (never restarted), `PAUSED` (deliberate), `UNASSIGNED`/`RESTARTING` (transient), HTTP 404 (not registered: registration stays `connect-init`'s job), REST unreachable. Each of these logs one line **on a state change only** |
| Gate (O3) | before each attempt: `nc -z -w 2 <host> <port>`, read from `database.hostname` / `database.port` in `$CONNECTOR_CONFIG` (default `/connect/shop-postgres-cdc.json`; override `WATCHDOG_DB_ADDR=host:port` for tests). Unreachable → log `waiting, <host>:<port> not reachable` once, **no attempt spent, backoff not advanced** |
| Attempt | `POST …/restart?includeTasks=true&onlyFailed=true` (as `make cdc-restart`), then poll the status every 3 s for up to `min(backoff, 60)` s. `RUNNING` → `recovered after k attempt(s)`, counter reset. Still/again `FAILED` → next attempt after the backoff |
| Backoff | after failed attempt k: `min(15 × 2^(k−1), WATCHDOG_BACKOFF_MAX_SEC)` = 15, 30, 60, 120, 120 s |
| Give up | after `WATCHDOG_MAX_ATTEMPTS` (6) failed attempts in one episode (≈ 6 min with the database reachable): one line `ERROR: watch: giving up after 6 attempts connector=<n> connector_state=<s> task0=<s> error=<class>; no further restarts until the state changes`. Then it only polls (no restart, no further lines) until the state is no longer `FAILED` (e.g. a human `make cdc-restart` → `RUNNING`), which re-arms it (`re-armed`). A restarted watchdog process starts a new episode |
| Error class | the exception class only, taken from the start of `trace` (`sed` up to the first `:`, e.g. `io.debezium.DebeziumException`). **Never** the message or the trace text (they can contain values; block 3) |
| Log lines | prefix as `log()` today (`<UTC> cdc-ctl: watch: …`): `started connector=… interval=15s max_attempts=6 backoff_max=120s db=postgres:5432`; `FAILED detected …`; `waiting, … not reachable`; `restart attempt k/6 (onlyFailed) HTTP <code>`; `recovered after k attempt(s)`; `ERROR: … giving up …`; `re-armed`. No periodic heartbeat line (liveness = healthcheck) |
| Fatal config | connector JSON unreadable and no `WATCHDOG_DB_ADDR` → `ERROR` + exit 2 (the restart policy repeats it loudly) |
| Healthy means | the loop is alive. It stays healthy after a give-up: the give-up shows in `make status` (connector line `DOWN`) and in the log |

**AC7 row 2 timeline** (from probes W1/W2): Postgres stopped → task `FAILED` within ≤ 50 s → detected ≤ 15 s later →
gate closed, waiting → Postgres started, healthy in ≈ 2 s → next poll ≤ 15 s → one attempt → `RUNNING` within 3 s.
That is **≤ 20 s after Postgres is healthy** (target ≤ 2 min). If Postgres accepts TCP while still in recovery, the
first attempt may fail, and the next comes 15 s later (still ≪ 2 min). Probe W2 also showed that a `FAILED` task
**never heals by itself** after Postgres returns (15 s observed, no change), which is why the watchdog is needed, and
that an `onlyFailed` restart while Postgres is down fails again at once (why the gate exists).

**AC8 mechanism** (persistent failure): `docker compose stop cdc-watchdog postgres`; wait until the task is `FAILED`;
then `docker compose run --rm --no-deps -e WATCHDOG_DB_ADDR=connect:8083 -e WATCHDOG_MAX_ATTEMPTS=3 -e
WATCHDOG_BACKOFF_MAX_SEC=15 cdc-watchdog`. The gate passes because `connect:8083` listens, so each attempt really fails
because Postgres is down. Expect 3 attempt lines, one `ERROR … giving up` line, then `docker compose start postgres`:
the given-up instance does **not** restart anything (state unchanged = `FAILED`) during 60 s. Stop it (Ctrl-C) and
`docker compose start cdc-watchdog`: the service heals the task within ≤ 20 s. Footprint: probe W5 measured a curl
poll loop at 0.8 MiB (peak 6.3 MiB), against a limit of 32m.

### 3. `make status` (F7, D2, I7)

Files (data-engineer): `infra/status/status.py` (host, **stdlib only, Python ≥ 3.9**: `from __future__ import
annotations`, no `match`), `infra/status/kafka_probe.py` (runs in the consumer image), `infra/status/lake_probe.sh`
(POSIX sh, runs in the minio image). Makefile target (devops-engineer): `status:` → `COMPOSE="$(COMPOSE)"
BUCKET="$(BUCKET)" python3 infra/status/status.py`. Probe scripts go to the containers **on stdin**, so no image changes
(consumer and minio images stay byte-identical, F13).

| Signal (D2) | How it is read | Notes |
|---|---|---|
| Service lines, one-shots | `$COMPOSE ps -a --format json` (accept NDJSON **and** a JSON array) + one `docker inspect` for `RestartCount`, `State.OOMKilled`, `State.StartedAt` | **Ignore one-off containers** (label `com.docker.compose.oneoff=True`), which include the status probes themselves. 0.2 s measured |
| `SPARK_TRIGGER_INTERVAL_SEC`, `GOLD_INTERVAL_SEC`, `CDC_WAIT_SEC` (thresholds) | `docker inspect` `Config.Env` of the container; **keep only these keys, drop the rest at once** (the env holds secrets), defaults 10 / 300 / 300 | never printed |
| simulator `activity`, gold last outcome + `fact_orders` count | `$COMPOSE logs --timestamps --no-log-prefix --tail 400 simulator` / `--tail 50 gold`; regex on the D2 tokens only | the message text is never printed |
| Kafka high watermarks (3 topics), heartbeat record timestamp, connector + task states | **container K**: `$COMPOSE run --rm --no-deps -T --entrypoint python consumer - < infra/status/kafka_probe.py`. confluent-kafka `get_watermark_offsets` (timeout 5 s); heartbeat = `assign` at `high − 1`, `poll` one record, `msg.timestamp()` only (value never decoded), `enable.auto.commit=false`, never `subscribe`/`commit`; Connect via `urllib` `GET http://connect:8083/connectors/<n>/status`, **only the `state` fields** are kept (never `trace`). Prints one JSON object | probe K1: 0.06 s for 4 watermarks + 40 records; heartbeat `CreateTime` (I8). Reading Connect here instead of by curl saves a container start (equivalent to D2.2's "curl") |
| Checkpoint progress per query, Delta data commits | **container L**: `$COMPOSE run --rm --no-deps -T --entrypoint sh minio-init -s < infra/status/lake_probe.sh` (sets the alias exactly like `mc-local`). Per query: `mc ls _checkpoints/<q>/offsets/` (≤ ~100 entries), newest `<n>`, `mc cat` → `batchTimestampMs` (line 2) and the topic partition-0 offset (line 3+); `mc stat commits/<n>` → `in_flight`. Delta: `mc cat _delta_log/_last_checkpoint` → version v; **prefix listing** `mc ls _delta_log/<first 18 digits of %020d(v)>` (and the next prefix if v is within 10 of a hundred boundary), newest commit JSONs, from those only the **`commitInfo` line**, and from it only `timestamp` and `operation`. Prints `key=value` lines | probe L1: 3 queries + gold log in **1.0 s** in one container. **Privacy rule:** never print or pass on other Delta log lines: `add` actions carry `stats` with column **min/max values** (for silver/customers that means names and emails) |
| Re-sample (D2) | only if a pipeline line is suspected `STALE`: wait `W = trigger + 5 s` (15 s), re-run only K and/or L (in parallel), recompute | budget: first round ≈ 2–3 s (K and L in parallel) + 15 s + ≈ 2 s ≤ 30 s |
| Dependencies | if `kafka` is DOWN, K is skipped and its lines are `DOWN (kafka not running)`; if `minio` is DOWN, the same for L. All probe calls have timeouts (≤ 10 s) | `make status` never starts a stack service (`--no-deps`) |

Exit codes: **kept as D2: `0` all OK, `1` any `DOWN`/`STALE`, `2` only `UNKNOWN` beside OK** (tells "still
starting" apart from "broken" right after `up`). Read-only: no file in the repo or the lake is written, and no consumer
group is created (only `assign`; the data-engineer checks with `make groups` that no group appears). Output only as
D2 "Output grain and privacy".

### 4. Compose conventions (F2)

1. **Logging in the anchor.** Move `x-json-logs` above `x-service-defaults` and add `logging: *json-logs` to the
   anchor (`json-file`, `max-size: "10m"`, `max-file: "3"`), so all 12 services inherit it, one-shots and the watchdog
   included. Remove the now-duplicate per-service `logging:` blocks (consumer, minio, minio-init, spark, gold).
2. **`mem_limit`** (from measurements, section 7): `postgres: 512m`, `simulator: 128m`, `connect-init: 64m`,
   `cdc-watchdog: 32m`. Other limits unchanged.
3. **Local image tags (O6)**: `image:` next to every `build:`:
   `mini-data-platform-simulator:1.0.0`, `mini-data-platform-connect:1.0.0`, `mini-data-platform-consumer:1.0.0`,
   `mini-data-platform-spark:1.0.0` (spark **and** gold, replacing `:task5`),
   `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` (unchanged). Rule for later changes: patch = fix without a
   contract change, minor = new feature, major = a change that needs `make spark-reset`/`clean-start`. Old tags stay on
   the host (rollback = previous tag + clean start).
4. **Image `VOLUME`s** (probe V1, `docker image inspect`): there are more than the spec listed. All are covered so
   `down` + `up` creates no anonymous volume (probe V2: 0 new dangling volumes):

   | Service | Declared `VOLUME` | Covered by |
   |---|---|---|
   | postgres | `/var/lib/postgresql/data` | `pg_data` (unchanged) |
   | kafka | `/var/lib/kafka/data` | `kafka_data` (unchanged) |
   | kafka | `/etc/kafka/secrets`, `/mnt/shared/config` | **tmpfs** `size=1m` each (empty; only read by the image's configure script when files exist) |
   | schema-registry | `/etc/schema-registry/secrets` | **tmpfs** `size=1m` |
   | connect | `/kafka/config` | tmpfs (unchanged) |
   | connect | `/kafka/data` | **tmpfs** `uid=1001,gid=1001,mode=0755,size=1m` (file offsets of standalone mode; unused) |
   | connect | `/kafka/logs` | **tmpfs** `uid=1001,gid=1001,mode=0755,size=16m`, plus O7: `connect/Dockerfile` writes `config.orig/log4j.properties` with `log4j.rootLogger=INFO, stdout` (file appender removed) and fails the build if that line is missing. The entrypoint's `LOG_LEVEL` substitution (`=INFO, stdout`) still matches |

   AC2's expected volume list stays `pg_data kafka_data minio_data`.
5. **CPU**: none (O8).
6. **SELinux**: keep **`:z`** (shared label) on every bind mount, including the new `cdc-watchdog` and the simtest
   mounts. `:Z` would relabel `./data` and `./connect` privately on each mount, so the running stack's simulator or
   connect-init would be locked out the moment `make simulator-test` mounts `./data` (ADR 0001 amendment).
7. **Healthcheck on every long-running service** (the watchdog's is new); no `container_name`; no new host port.

### 5. `make env` (F1, Q2 b, B1)

File `infra/make_env.py` (devops-engineer, stdlib only). Target `env:` → `python3 infra/make_env.py`.
- `.env` exists → print `make env: .env exists, kept unchanged` and exit 0. If it still holds a `.env.example`
  placeholder value for a generated key, also print `make env: WARNING: <KEY> still has the placeholder value` (key
  names only, never values).
- Otherwise read `.env.example` line by line. For the generated keys replace only the value after the first `=`;
  every other line (comments, commented keys, order) stays byte-identical, so AC4's key diff is empty. Write via
  `os.open(".env", O_WRONLY|O_CREAT|O_EXCL, 0o600)`: atomic never-overwrite, mode `600` whatever the umask.
- Generated keys: `POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, `SPARK_S3_SECRET_KEY` → 32 characters `[A-Za-z0-9]` via
  `secrets.choice`. **B1 = (a), Head of Data 2026-11-28:** also `MINIO_ROOT_USER` → `admin-` + 14 random characters, and
  `SPARK_S3_ACCESS_KEY` → `spark-` + 14 random characters (20 characters, they always differ, MinIO minimum 3). Alphanumerics only, so
  no quoting issue in compose, JDBC or `mc`.
- Output: one line naming the created file, its mode and the generated **key names**. Never a value. Exit 0.
- `.env.example` gets a first-line hint `# Create .env with random secrets: make env  (or copy and edit)`.

### 6. Shutdown order and start-up tolerance (F3, F6)

- **F3**: add `postgres: condition: service_healthy` to `connect.depends_on` (O9). Keep `stop_grace_period: 30s` on
  postgres and connect. `down`/`stop` then stops `connect` (and the other dependants) first, Postgres next, Kafka last.
  Probe F3: compose stopped connect → postgres + SR → kafka in 4.3 s, and Postgres logged `database system is shut
  down`. Note: in the quiet probe database even a `stop postgres` with Debezium attached finished in 1 s, so T2 L1 (the
  30 s wait) depends on load and could not be reproduced here. AC5 proves it on the real stack. A single-service `stop
  postgres` stays a documented manual order (stop connect first) in the runbook.
- **F6 (daemon restart, no `depends_on` order)**: every service must reach a good state on its own:

  | Service | When a dependency is late | Evidence |
  |---|---|---|
  | connect (worker) | without Kafka: `Stopping due to error`, **exit 2** after ≈ 12 s → `unless-stopped` restarts it | probe F6a |
  | connector task | without Postgres: task `FAILED` (`Couldn't obtain encoding for database`), never self-heals → **watchdog** (gate waits for Postgres) | probes W1, W2 |
  | spark | SR: waits (Task 4). MinIO: an s3a error during `create_tables()` falls into `main()`'s catch-all → exit 1 → restart | code `spark/app/main.py` 226–250; AC6 proves it |
  | gold | MinIO/silver missing: logs `failed`/`skipped`, next run | Task 5 |
  | simulator, consumer, schema-registry | exit-and-restart / wait | Tasks 1–3 |
  | connect-init, minio-init | exited 0 → **not re-run** (Docker docs: `on-failure` does not restart on a daemon restart); bucket, key and connector persist in volumes/topics | Docker docs |
  | cdc-watchdog | REST unreachable → waits | section 2 |

  Late MinIO needs no extra wait loop: exit-and-restart is enough because MinIO (a Go binary) is ready in seconds while
  the Spark JVM and its SR wait take longer. AC6 is the proof. README prerequisite: `systemctl enable docker`.

### 7. Memory budget and the AC10 measurement rule

Measured read-only on the live Task 5 stack (2026-11-28, 9–10 h uptime, `docker stats` + cgroup `memory.stat`):

| Service | `mem_limit` | `docker stats` | cgroup breakdown | Decision |
|---|---|---|---|---|
| postgres | – → **512m** | 38 MiB | current 102 MiB = `anon` 12 + `shmem` 18 + `file` 82 | shared_buffers 128 MB can be fully touched + backends + cache: 512m |
| simulator | – → **128m** | 23 MiB | – | 5× headroom |
| connect-init | – → **64m** | one-shot | curl + sh ≈ 6 MiB peak (W5) | |
| cdc-watchdog | new → **32m** | – | 0.8 MiB steady, 6.3 MiB peak (W5) | ≤ 64 MB (N1) |
| spark | 2g (unchanged) | 1.81 GiB = 90.3 % | `anon` 1 542 MiB, `kernel` 305 MiB of which `slab_reclaimable` 279 MiB; threads 672–682, stable over 20 min | non-reclaimable 1 568 MiB = **77 %** → PASS under the B3 rule. ADR 0005's pre-approved escalation to `2560m` now triggers on **non-reclaimable ≥ 90 %** |
| minio | 768m (unchanged) | 650–721 MiB = 85–94 % | `anon` 322 MiB, `file` 289 MiB (page cache); `memory.events max` 34 227 (reclaim at the limit), `oom_kill` 0 | non-reclaimable ≈ 45 % → PASS. Raising the limit would only let the cache grow |
| kafka / SR / connect / consumer / gold | unchanged | 650 / 401 / 599 / 24 / 11 MiB | – | |
| simtest-db / simtest | 256m / 256m | test project only | – | not part of the stack peak |

Stack: ≈ 4.4 GiB steady + gold run ≈ 1.1 GiB ≈ **5.5 GiB ≤ 6 GB**. Sum of the new limits: +736 MiB of ceilings, ≈ 60 MiB
real. AC10 rule: see B3. Read the figures from `/sys/fs/cgroup/system.slice/docker-<id>.scope/memory.{stat,events}`
(readable without sudo on cgroup v2, as done here).

### 8. Make entry points (F9)

- `.DEFAULT_GOAL := help`, so a bare `make` no longer starts the stack.
- `help`: prints every `target: … ## text` line, sorted (grep/awk, no Python).
- `simulator-test` (new): `bash infra/simtest/run.sh` (section 1).
- `unit-test`: runs `simulator-test`, `consumer-test`, `spark-test` **sequentially** (memory), **all three even if one
  fails**; prints `unit-test: simulator=<rc> consumer=<rc> spark=<rc>`; exit 0 only if all three are 0. No host Python.
  Images are built by compose on first use (Build verifies that `compose run` builds a missing image; if not, add
  `--build` to these three targets only).
- `check` (static, offline, < 1 min, needs host `python3` like `make test`):
  1. `docker compose --env-file .env.example config -q`
  2. `docker compose --env-file .env.example config --format json | python3 infra/compose_check.py` = the spec's
     `CCHECK` as a file. Field names were verified on Compose v5.8.0: a build-only service has **no** `image` key, so
     the script must use `s.get("image") or ""`. One-shots = `connect-init`, `minio-init`. Expected `services=12 bad=0`.
     The script also fails on an image without an explicit tag, on `:latest` and on bitnami (covers AC1's two greps).
  3. `bash -n` on `infra/*.sh` and `infra/simtest/run.sh`; `sh -n` on `connect/cdc-ctl.sh`, `infra/minio/minio-init.sh`,
     `infra/minio/mc-local`, `infra/status/lake_probe.sh`.
  4. `python3 -m py_compile` on `infra/*.py`, `infra/status/*.py` (into a temp dir, so no `__pycache__` in the tree).
  5. `git ls-files --error-unmatch .env` must **fail** (`.env` never tracked).
  - **No shellcheck**: the Task 1–5 scripts were not written against it, and making them clean would touch released
    scripts outside F13. `bash -n`/`sh -n` catch syntax errors, the reviewer checks the logic.
- `env` (section 5), `status` (section 3).
- Existing targets keep their names and behaviour.

### 9. CI (F10)

File `.github/workflows/ci.yml` (devops-engineer):

- `on: pull_request: branches: [main]` and `workflow_dispatch`; `permissions: contents: read`;
  `concurrency: { group: ci-${{ github.ref }}, cancel-in-progress: true }`; `runs-on: ubuntu-24.04` (pinned label, not
  `ubuntu-latest`). **No `secrets.` reference.**
- Every job starts with `actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1  # v7.0.1` and
  `persist-credentials: false`. No other action. Everything else is `make`/`docker`, which are on the runner image.
- Jobs (parallel):
  1. `check`: `make check`. It needs no `.env`.
  2. `unit-python`: `make env` (random throwaway `.env`, so compose's `${…:?}` interpolation works without any
     repository secret), `docker compose build simulator consumer`, `make simulator-test` (F14 runs against a real
     PostgreSQL in the scratch project, as locally; AC16 expects `test_advance_status_db` **ran**, 0 skipped),
     `make consumer-test`. `timeout-minutes: 15`.
  3. `unit-spark`: `make env`, `docker compose build spark`, `make spark-test`. `timeout-minutes: 30`. Fallback per O10.
- No image cache and no registry push (simplicity). CI does not build `connect`/`minio` (its Dockerfiles change rarely,
  and AC3 builds them cold).
- The runner image (ubuntu-24.04, version 20261122.23.1) ships Docker 28.0.4, Compose 2.38.2, Python 3.12.3, GNU
  make 4.3 and bash 5.2.21, all above the minimums in section 10.

### 10. Prerequisites (F11 (2))

| Item | Minimum | Why (feature actually used) |
|---|---|---|
| Docker Engine | **25.0** | `healthcheck.start_interval` (kafka): "This option requires Docker Engine version 25.0 or later" (Docker docs) |
| Docker Compose plugin | **v2.24.1** | `start_interval` added in v2.24.0, its engine-version check fixed in v2.24.1; also covers `service_completed_successfully`, top-level `name:`, `config --format json`, the `ps --format json` layout of v2.21+ |
| Tested on | Engine 29.10.1 + Compose v5.8.0 (Fedora host, full stack); Engine 28.0.4 + Compose 2.38.2 (CI: config, build, unit tests only) | |
| OS / arch | Linux x86_64 tested; others untested (spec Out of scope) | |
| RAM | 8 GB host minimum (stack ≈ 5.5 GiB at peak) | section 7 |
| Disk | **≥ 25 GB free** before the first build (measured now: images 11 GB, build cache 10.2 GB, volumes ≈ 1.5 GB real). AC3 records the exact cold figures | |
| Host tools | `bash`, GNU `make`, `git`, `curl`, `python3` ≥ 3.9 (stdlib only: `make env`, `make check`, `make status`, `make test`), coreutils (`od`, `sha256sum`). **Not** needed: `jq`, `psql`, `mc`, Kafka tools, host Python packages | |
| Docker service | `systemctl enable docker` (F6); user in the `docker` group | |
| Files | readable for container users: a clone made under `umask 077` breaks it. **Probe U1: a `0600` CSV bind-mounted `ro,z` → `PermissionError` for uid 10001; `0644` → readable.** README: clone with the default umask 022, or `chmod -R a+rX data connect` | R7 |
| Network on first build | Docker Hub, quay.io, Maven Central, packages.confluent.io, PyPI, GitHub, proxy.golang.org | R3 |

### 11. Accepted risks carried forward

| Risk | Ruling |
|---|---|
| **MinIO archived upstream** | **Revised (B1).** Still no replacement (out of scope, and MinIO is in the course diagram), but there is now a concrete trigger: CVE-2026-41145 / -40344 (write without the secret, valid access key needed), fixed only in AIStor. Mitigation: loopback-only ports (unchanged), **random access keys via `make env`** (Head of Data B1 = (a), 2026-11-28; residual risk accepted, spec R16). Residual risk: a local process or container that learns the access key from `.env` (mode 600) or the container env. CVE-2026-42600 (path traversal, internode `ReadMultiple` storage endpoint) is not on our single-node S3 path; listed for completeness. Re-evaluate when the Head of Data wants a maintained S3 server (new ADR) |
| Debezium superuser (Q9 a, ADR 0002 D4) | **Confirmed.** Loopback-only, synthetic data, `FOR ALL TABLES` needs a superuser. Unchanged in Known limitations |
| Unhealthy containers not restarted (Q4 a) | **Confirmed.** The only observed "hung-but-healthy" case (connector task `FAILED` while Connect is healthy) is now healed by the watchdog. The rest is covered by self-exit + restart policy and shown by `make status`. No Docker socket mount |
| Manual lake maintenance (Q8 a) | **Confirmed**, with the measured cadence (AC11). Measuring note: `docker system df -v` reports the **apparent** size of `kafka_data` (1.8 GB on the live stack) because Kafka preallocates sparse 10 MB index files; real usage is **22 MB** (`du -s` in the container). AC11 must use `du -s` (Kafka, Postgres) and `MC du` (MinIO) |
| New: watchdog gives up | after 6 failed attempts with the database reachable: visible (ERROR line, `make status` connector `DOWN`), human `make cdc-restart` after the fix. Intended (R2) |
| New: no alerting | as spec (single-user demo) |

### 12. File ownership and order for Build

**Step 0 (before anything is built or deployed, I3/R15):** data-engineer writes `infra/fingerprint.sh` (read-only:
PG catalog via `exec postgres psql`, topic configs via `kafka-configs.sh` with `KAFKA_HEAP_OPTS=-Xmx128m`, subjects via
SR REST, Delta schema + `DESCRIBE DETAIL` via a one-shot `compose run --no-deps spark` **read-only**, `_checkpoints`
layout via `MC ls`) and captures **B0** from the running Task 5 stack into `docs/handovers/task-6-evidence/b0/`
(structure and hashes only). Only then may anyone run `up`/`build` on the project.

**Then in parallel, no shared file:**

| Owner | Files |
|---|---|
| data-engineer | `infra/fingerprint.sh`; `simulator/tests/test_advance_status_db.py` (+ helper modules under `simulator/tests/` if needed, new files only); `connect/cdc-ctl.sh` (`watch` mode only); `infra/status/status.py`, `infra/status/kafka_probe.py`, `infra/status/lake_probe.sh` |
| devops-engineer | `docker-compose.yml`; `connect/Dockerfile` (log4j line); `Makefile`; `infra/make_env.py`; `infra/compose_check.py`; `infra/simtest/compose.yml`, `infra/simtest/run.sh`; `.github/workflows/ci.yml`; `.env.example` (hint line; comments for random access keys if B1); `README.md`; `infra/smoke_test.sh` only if a check needs the new tags (none found today) |

Interfaces between the two: env names (`SIMTEST_PG_*`, `WATCHDOG_*`, `WATCHDOG_DB_ADDR`), `cdc-ctl.sh watch` and its log
lines (section 2), `/tmp/cdc-watchdog.alive`, the invocation `COMPOSE=… BUCKET=… python3 infra/status/status.py` and
its exit codes, and the simtest container paths (`/app/simulator/tests`, `/app/data`). The devops-engineer may wire
Makefile targets before the data-engineer's files land. Integration (`make unit-test`, `make status`, AC7/AC8) runs
after both.

Untouched (E0): `simulator/*.py`, `simulator/Dockerfile`, `.dockerignore`, `requirements.txt`, `consumer/`,
`spark/app`, `spark/conf`, `spark/jars.lock`, `spark/Dockerfile`, `connect/shop-postgres-cdc.json`, `connect/jars.lock`,
`data/`, `infra/minio/*`.

## Verified versions

All checked on 2026-11-28. No new third-party image or package: Task 6 reuses pinned images.

| Component | Version / tag | Source (link) |
|---|---|---|
| Test DB image | `postgres:16.16-trixie` (= stack), manifest exists, digest `sha256:07abc3f43c93…6dd8`, server reports 16.16 | https://hub.docker.com/_/postgres/tags?name=16.16-trixie |
| Watchdog image | `curlimages/curl:8.23.0` (= connect-init), manifest exists, digest `sha256:3fb7e13e5d17…fd93`; curl 8.23.0 (2026-10-14), BusyBox 1.37.0 with `nc -z -w`, `stat -c %Y`, `trap` | https://hub.docker.com/r/curlimages/curl/tags?name=8.23.0 |
| actions/checkout | `v7.0.1` (latest, published 2026-07-20) = commit `3d3c42e5aac5ba805825da76410c181273ba90b1` (`git ls-remote`; lightweight tag, `v7` points at the same commit) | https://github.com/actions/checkout/releases/tag/v7.0.1 |
| GitHub runner | `ubuntu-24.04` image 20261122.23.1: Docker 28.0.4, Compose 2.38.2, Python 3.12.3, make 4.3, bash 5.2.21, ShellCheck 0.9.0 (not used) | https://github.com/actions/runner-images/blob/main/images/ubuntu/Ubuntu2404-Readme.md |
| Docker Engine minimum | 25.0 for `start_interval` | https://docs.docker.com/reference/dockerfile/#healthcheck |
| Compose minimum | v2.24.0 "Add support for start_interval" (#10939); v2.24.1 "fix engine version require to use healthcheck.start_interval" (#11360); v2.21.0 changed the `ps --format json` layout | https://github.com/docker/compose/releases/tag/v2.24.1 ; https://github.com/docker/compose/releases/tag/v2.24.0 ; https://github.com/docker/compose/releases/tag/v2.21.0 |
| Compose stop order | "Compose always starts and stops containers in dependency order" | https://docs.docker.com/compose/how-tos/startup-order/ |
| `down --rmi` | "`local` remove only images that don't have a custom tag" | https://docs.docker.com/reference/cli/docker/compose/down/ |
| Restart policies | `unless-stopped`: restarted when the daemon restarts unless stopped by hand; `on-failure`: "doesn't restart the container if the daemon restarts" | https://docs.docker.com/engine/containers/start-containers-automatically/ |
| MinIO CVEs | CVE-2026-41145, CVE-2026-40344 (8.8, affected `RELEASE.2023-05-18T00-05-36Z` ≤ v < `RELEASE.2026-04-11T03-20-12Z`, fix in AIStor, needs a valid access key); CVE-2026-42600 (storage `ReadMultiple` path traversal) | https://www.tenable.com/cve/CVE-2026-41145 ; https://www.rapid7.com/db/vulnerabilities/cve-2026-40344/ ; https://scout.docker.com/v/CVE-2026-42600 |
| Local tools seen | Docker Engine 29.10.1 (API 1.57), Compose v5.8.0 | `docker version`, `docker compose version` |

## 13. Probe results (2026-11-28)

Scratch projects `t6probe` and `t6probe-simtest` (no host ports, own networks and volumes), plain `docker run` on
`t6probe_default`, or read-only against the live stack. All scratch containers, networks and volumes were removed
(checked: 0 left; dangling volumes 17 before = 17 after, the 17 predate this work).

| # | Check | Result |
|---|---|---|
| **I8-a** | Live stack, read-only: last 40 records of `__debezium-heartbeat.shop` via confluent-kafka from a `docker run` of the consumer image on the platform network (assign only, no group join, no commit) | timestamp type **`CreateTime`**; gaps 10.0–10.5 s (mean 10.1); 3 553 records ≈ 1 per 10 s over the uptime; 0.06 s |
| **I8-b** | `t6probe`: PG 16.16 + Kafka 3.7.2 + SR 7.7.13 + our Connect image, connector = the repo JSON with `table.include.list=public.t`; one snapshot row, then **no writes** for ≈ 100 s | heartbeat topic 12 records, gaps **9.5–10.5 s**, `CreateTime`; table topic still 1 record. **Heartbeats continue in a quiet window** → D2's 60 s threshold stands (6 missed beats) |
| W1 | `stop postgres` with the connector running; status at +21/+50/+91 s | `RUNNING/RUNNING`, then `RUNNING/FAILED`, `RUNNING/FAILED` (connector stays RUNNING, task FAILED) |
| W2 | `onlyFailed` restart with PG down; PG start; wait 15 s; restart; restart on RUNNING | 202 → task FAILED again at once (`DebeziumException: Couldn't obtain encoding…`); after PG healthy (2 s) still FAILED with no action; restart → `RUNNING` within 3 s; `onlyFailed` on RUNNING → 202, no change |
| W3 | busybox `nc -z -w 2` in the curl image | listening 0 (0 s), closed port 1 (0 s), unknown host 1 (4 s). curl `telnet://`: 28 for both "connected" and "DNS timeout" → not usable |
| W4 | `sh` loop with `trap … TERM` + `sleep & wait` | `docker stop` returns in 0.17 s |
| W5 | curl poll loop every 2 s, `--memory 64m` | 0.8 MiB steady, cgroup peak 6.3 MiB |
| F3 | `t6probe`: `compose stop` with `connect depends_on postgres` | order connect → postgres + SR → kafka, 4.3 s total; PG `received fast shutdown request` → `database system is shut down` (0.06 s) |
| F6a | `t6probe`: Connect started alone (Kafka and PG stopped) | `Stopping due to error` after ≈ 12 s, **exit 2** (would be restarted by `unless-stopped`) |
| V1 | `docker image inspect` of every image | VOLUMEs: connect `/kafka/{config,data,logs}`, kafka `/var/lib/kafka/data`, `/etc/kafka/secrets`, `/mnt/shared/config`, SR `/etc/schema-registry/secrets`, postgres PGDATA; the live stack has **5 anonymous volumes mounted today** (connect ×2, kafka ×2, SR ×1) |
| V2 | `t6probe` with tmpfs on all of them, `up` → `down -v` | all services healthy, **0 new dangling volumes** |
| V3 | live Connect, read-only | `/kafka/logs` 1.6 MB, 11 hourly files ≈ 120 KB each (unbounded count); `/kafka/data` empty |
| S1 | `t6probe-simtest`: section 1 design | 53 existing tests OK, 3.1 s incl. DB start; seed load via `load_plan`/`ensure_table` 60/40/120 rows; `to_regclass` null before; 0 leftovers |
| K1/L1 | live stack, read-only status reads | Kafka watermarks + heartbeat: 0.06 s. One minio-image container: offsets/commits of 3 queries + gold `_last_checkpoint` (110) + prefix listing (`…0001` → versions 116–118) in **1.0 s**; `commitInfo` `timestamp`/`operation` (`WRITE`) extracted alone. `compose ps --format json` is NDJSON with `Service/State/Health/ExitCode` on Compose v5.8.0 |
| M1 | live stack memory | section 7 |
| U1 | `0600` vs `0644` CSV, bind `ro,z`, uid 10001 | `PermissionError` vs readable (R7 confirmed) |
| C1 | `docker compose --env-file .env.example config --format json` | build-only services have **no `image` key**; `mem_limit` is a byte string; `bind.selinux` = `z`; `x-*` keys are present at the top level (ignored by the check) |

## 14. Notes for other roles (non-blocking)

| # | For | Note |
|---|---|---|
| N-A1 | analyst | The simulator suite has **53** tests today (spec AC15/AC19 say 46). AC19 expects 53 + ≥ 7 |
| N-A2 | analyst | `<watchdog>` = **`cdc-watchdog`** (new service) → AC1 `services=12`. AC8 mechanism = section 2. AC19's "simulator suite alone" = `make simulator-test` |
| N-A3 | analyst | AC2: the image `VOLUME`s are more than the spec lists (kafka ×3, SR ×1, connect ×3, postgres). The AC2 command is already generic; only the expectation text should not name Connect alone |
| N-A4 | analyst | AC11: measure volumes with `du -s` inside the container (Kafka, Postgres) and `MC du` (MinIO), not `docker system df -v` (sparse Kafka index files, section 11) |
| N-A5 | analyst | AC4/F1 if B1 is accepted: 5 generated keys; `MINIO_ROOT_USER`/`SPARK_S3_ACCESS_KEY` length 20 |
| N-A6 | analyst / devops-engineer (re-check) | `minio-init.sh` logs the Spark access key (`user <key> created/updated`, `ok … spark_user=<key>`), and AC4 relies on that line. This is accepted: anyone who can read Docker logs is in the `docker` group and can read the container env anyway, and `infra/minio/*` stays untouched (F13). So "never printed" (block 3) means the `make env` output and the new outputs (AC18), and AC18's secret scan covers the 3 secrets, not the access keys. No change needed |
| N-M1 | data-modeler | D2.2's connector line is read with Python `urllib` in the Kafka probe container instead of curl (one container start fewer); same fields, `trace` never read. Exit code `2` kept. I8 confirmed (I8-a, I8-b): the threshold stays 60 s |
| N-D1 | data-engineer | `lake_probe.sh` must print only the extracted fields (privacy rule, section 3). `kafka_probe.py` must not create a consumer group (check `make groups`). Use the existing `cdc-ctl.sh` helpers (`http`, `log`, `check_running`) in `watch` |
| N-D2 | devops-engineer | AC3 (after B2): the host still has `mini-data-platform-*:latest` images from Tasks 1–4 (≈ 4.5 GB); they are not referenced after F2 and can be removed together with the project images. The 17 pre-existing dangling volumes are the Head of Data's to prune (they may belong to other work) – record `N0` in AC2 |
| N-D3 | devops-engineer | `make status` and `make simulator-test` start one-off containers. The convention check reads `docker compose config`, so one-offs never count. `make status` filters label `com.docker.compose.oneoff=True` |
| N-O1 | orchestrator | B0 capture = step 0 of Build (section 12). It needs `infra/fingerprint.sh` first, so the data-engineer starts alone, then both work in parallel |

## Consequences

**Easier:**
- One command per operator need: `make env`, `docker compose up -d`/`make up`, `make status`, `make test`,
  `make unit-test`, `make check`, `make help`.
- The only known failure that needed a human (Postgres stopped → task `FAILED`) now heals in ≤ 20 s after Postgres is
  back, including after a daemon restart, without hiding a real non-retriable error.
- Every container log is bounded, Connect writes one log copy instead of two, and `down` + `up` leaves no anonymous
  volume.
- The `advance_status` SQL path is tested against real PostgreSQL 16 in about 3 s, locally and in CI, with no change to
  the simulator image.
- PR checks run without any repository secret.

**Harder / watch out:**
- One more long-running service (12). `cdc-ctl.sh` grows a stateful loop: its log lines are an interface (AC8, runbook).
- The watchdog gives up after 6 attempts with the database reachable. That is intended, and the runbook must say what
  to do (`make cdc-status` → fix → `make cdc-restart`).
- `make status` depends on the D2 file layouts (Spark checkpoint `offsets/<n>` format, Delta `_last_checkpoint`,
  zero-padded commit names). A Spark/Delta upgrade must re-check `lake_probe.sh`.
- `make check`/`make status`/`make env` need host `python3` ≥ 3.9 (already a `make test` prerequisite).
- The spark image tag changes (`task5` → `1.0.0`), so the deploy recreates spark/gold (same image ID). The connect image
  changes (log4j), so connect is recreated: the deploy is a normal rolling `up -d`, and B0 must be captured before it.
- MinIO keeps known, unpatched CVEs. B1's random access keys remove their precondition, but not the archived status.
- The Spark CI job pulls ≈ 2 GB per run (no cache). Fallback to local-only is pre-approved (O10).

**Builders must follow:** sections 1–12 exactly: the simtest compose design and test variables, the watchdog block,
gate, backoff and log lines, the status mechanism and its privacy rule, the logging anchor, the limits, the `1.0.0`
tags, the tmpfs list and the log4j change, the F3 `depends_on`, `make env` via `O_EXCL`/`0600`, the `check` contents,
the CI workflow with the pinned checkout SHA and no secrets, the prerequisites table, and the ownership split with B0
first.

**Rollback:** `git revert` of the Task 6 branch; the Task 5 images `mini-data-platform-spark:task5` and
`mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` are reused if still on the host, otherwise (README "Upgrading" lets
the owner remove `spark:task5`) they rebuild from the reverted tree like the others; `docker compose up -d --build`
recreates the services. No data migration is involved (F13): volumes, topics, subjects and Delta tables are untouched.
