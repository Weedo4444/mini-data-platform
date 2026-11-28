# Task 6 review – Automation & reliability

## Round 1

**Verdict: APPROVE**: 0 blocking issues and 7 nits, plus 2 items the orchestrator asked about. Saved by the orchestrator because the reviewer is read-only.

**Scope:** `git diff main...HEAD` (30 files), checked against spec `docs/specs/task-6.md` (F1–F14, AC1–AC19, D2, D4) and ADR 0006 (including the Re-check, Build addendum A1–A3 and N-A6).

**What the reviewer ran (all read-only):**
- `make check`: ALL OK, `services=12 bad=0`.
- `make status`: `status=OK`, rc 0, 2.3 s.
- `make simulator-test`: 60 tests OK, including the 7 F14 tests; 0 `mdp-simtest` containers left afterwards.
- `python3 -m unittest simulator.tests.test_advance_status_db` on the bare host: `OK (skipped=1)`.
- Each image's `Config.Volumes` compared with the compose tmpfs and volume mounts.
- The E0 scope-guard diffs.
- The devops-engineer's integration logs.

### Blocking
None.

### Items the orchestrator asked about
1. **README "Upgrading" removes `spark:task5`, but the ADR rollback assumes the tag still exists: nit (documentation only).**
   - `README.md` tells the owner to remove the image.
   - ADR §Rollback says the image is "still on the host".
   - Rollback still works, because the Task 5 compose has `build:` and recreates a missing image.
   - **Fixed:** the README and ADR now say `docker compose up -d --build`, which rebuilds the image if it was removed.
2. **`minio-init` logs the Spark access key (`ok … spark_user=…`): nit, accepted risk (ADR N-A6).**
   - Anyone who can read the logs can also read the container env. F13 freezes `infra/minio/*`.
   - **Fixed:** README "Known limitations" now names the `minio-init` log in the residual-risk sentence.
   - **Release:** AC4 checks this line with a count or prefix check only. The value is never pasted into the report.
   - **Backlog:** mask the value in the log line.

### Nits
| # | Where | Finding | Disposition |
|---|---|---|---|
| N1 | `connect/cdc-ctl.sh` `http()` + compose `stop_grace_period: 10s` | In watch mode, SIGTERM during a hung `curl` (`--max-time 60`) waits for curl, so the stop may end in SIGKILL | **Fixed:** watch mode sets `HTTP_MAX_TIME=8`; `connect-init` keeps 60 s. The watchdog was recreated, is healthy and stops in 0.3 s with exit 0 |
| N2 | spec AC8 | The text says "no line while RUNNING", but the code logs one `watch: state` line at start and on each state change | **Fixed:** AC8 now says "no periodic line" |
| N3 | AC8 evidence | The `re-armed` line was not observed, because the one-off was stopped before it could appear | **Release:** let a given-up watchdog see `make cdc-restart` and capture the `re-armed` line |
| N4 | `infra/status/status.py` | When `PROBE_TIMEOUT` kills the client, a `*-run-*` one-off container can be left behind | Backlog. Rare; to be noted in the runbook |
| N5 | `infra/status/lake_probe.sh` | The read-only probe uses the MinIO root credentials. The ADR approves this (§3) | Backlog: use a bucket-scoped key (least privilege) |
| N6 | `infra/smoke_test.sh` B3 helpers | Non-reclaimable memory is read after the run, not at the peak, so it is a lower bound | **Release report:** state this in one sentence |
| N7 | live dev stack | The integration evidence ran with the public placeholder access keys. The random-key path is unproven | **Release:** AC3/AC4 on a fresh clone. The owner rotates the access keys in their `.env` first (B1) |

### Acceptance criteria after round 1
| AC | Result | Evidence |
|---|---|---|
| AC1 | PASS | `make check` 12 × OK, `services=12 bad=0`; all images tagged (`:1.0.0`, minio release tag) |
| AC2 | PASS (static) | Every image VOLUME is covered by a named volume or tmpfs. The `down`/`up` cycle check is Release (N0 = 22) |
| AC3 | NOT TESTED | Release |
| AC4 | NOT TESTED | Release; the `make_env.py` code review is OK |
| AC5 | PASS | `make down` took 5 s; Postgres `database system is shut down`; the next start was clean |
| AC6 | NOT TESTED | Release (the Head of Data runs the daemon restart) |
| AC7 | PASS | Build evidence: the watchdog recovered within 1 attempt after Postgres came back |
| AC8 | PASS (gap N3) | Give-up after 3 attempts; 0 POSTs after the give-up |
| AC9 | PASS | (a) rc 0 in 2.3 s; (b), (c) and (d) as the spec expects |
| AC10 | PASS | minio: 96.7 % in docker stats, 46.8 % non-reclaimable, oom_kill 0 |
| AC11 | NOT TESTED | Release (≥ 1 h) |
| AC12 | NOT TESTED | Release (verbatim run) |
| AC13 | PASS | README service table matches compose |
| AC14 | PASS (read) | Operations and Known limitations cover F11 |
| AC15 | PARTIAL | E0 diffs OK; B1 fingerprint diff is Release |
| AC16 | NOT TESTED | CI runs on the PR. Static check OK: checkout pinned by SHA, `contents: read`, no secrets |
| AC17 | PASS | `help` is the default goal; `unit-test` keeps each suite's rc |
| AC18 | PARTIAL | Only key names are printed, by design; the full scan is Release |
| AC19 | PASS (partly) | 60 tests OK, F14 tests ran and were not skipped; the run with the stack stopped is Release |

### Release must-do
- AC3, AC4 (random keys, count-only evidence), AC6, AC11, AC12, AC16 green.
- B1 fingerprint and the AC15 diff.
- N3: capture the `re-armed` line.
- N6: one sentence in the release report.

## Round 2 (release fix delta) – `git diff bf8b21c..dbd8dec` (af8dbc9 fix + dbd8dec closure)

Reviewer: `code-reviewer`, 2026-11-28. Scope: ADR 0006 release addendum R3/R4 only. Read-only checks: diff read in
full, `docker compose --env-file .env.example config --format json | python3 infra/compose_check.py` (12 × OK,
`bad=0`, rc 0), synthetic JSON edge cases piped into the check, `docker inspect` of the live containers, greps of the
`ac6/rerun-*` evidence.

### Blocking
None.

### Nits
| # | Where | Finding |
|---|---|---|
| R2-N1 | `infra/compose_check.py:74-76` | An unparseable value (`"35"`, `"35 s"`, `"1.5m"`, `"  "`) fails closed (good) but the message says `> 35s`, which misleads. Also the message contains a comma, so it reads as two items in the comma-joined `MISSING` list (already noted in the agent log). Suggest e.g. `stop_grace_period>35s|unparseable (ADR 0006 R3)` in a later task |
| R2-N2 | ADR 0006 R3 item 1 (text from bf8b21c) | "No other value changes (postgres/connect/kafka/schema-registry 30 s …)": schema-registry and simulator are actually unset (10 s) and minio is 30 s. No effect on the rule; wording only |
| R2-N3 | `task-6-release.md:25` | Phase-2 "Changes" bullet still says README "describe[s] the AC6 gap and its workaround"; true historically, but add "(replaced in dbd8dec)" to avoid confusion |
| R2-N4 | `task-6-release.md` §8a | Container ids are not mapped to services in the evidence. I verified live (`docker inspect`): `c94058140763` = spark (StopTimeout 35), `858107bd51c2` = consumer (15), `954a4e24fdee` = connect (30), `091d3adad5d0` = postgres (30). Name them in the table |
| R2-N5 | observation, accepted R-Q2 | R-A shows that even a near-steady daemon restart leaves the drain hanging (Kafka stops in parallel), so a daemon restart will usually SIGKILL spark at 35 s. Data-safe (T5-AC7/AC9 exact after R-B); consumer is SIGKILLed at 15 s in both runs too (pre-existing, outside this delta). Backlog candidate, not a blocker |

### R3/R4 checklist
| Item | Result | Evidence |
|---|---|---|
| spark `stop_grace_period: 35s`, comment per R3 | PASS | `docker-compose.yml:504-509`; live StopTimeout 35 |
| gold `stop_grace_period: 30s`, comment per R3 | PASS | `docker-compose.yml:548-550`; live StopTimeout 30 |
| No other compose value changed | PASS | diff touches only those two blocks; live: connect/kafka/minio/postgres 30, consumer 15, watchdog 10, SR/simulator unset (10) |
| Check rule ≤ 35 s, default 10 s if unset, on-failure exempt | PASS | `35s`, `35.0s`, `34s999ms`, `35000ms`, `500ms`, `0.5m`, `10us`, `0s`, unset, `""` → OK; `35.001s`, `35s1ns`, `36s`, `1m0s`, `1m30s`, `1h`, `-1s`, `1m-5s`, `abc`, `35S`, `1e3s` → flagged, rc 1. on-failure exemption cannot hide a long-runner: a non-oneshot with `on-failure` still gets `restart`; `connect-init` with `2m0s` → OK as intended |
| Test case for the rule | N/A | the check has no test suite (R3 item 2 "if the check has tests") |
| README: cause, recovery `docker compose up -d`, optional drop-in (3 commands, "not required"), no "open"/workaround | PASS | README L758, L848-866, L455; grep for `Known gap`/`pending an ADR`/`start spark` (F5) empty |
| No change under `spark/app`, `spark/conf`, `spark/tests` | PASS | `git diff --stat bf8b21c..dbd8dec -- spark/` empty; stale comments tracked as F7 backlog |
| R4 numbers match evidence | PASS | R-A journal 21:29:03.43 → 21:29:39.20 local (+01:00) = 35.8 s ≈ 36 s, spark forced at 35 s; R-B 21:37:25.18 → 21:37:55.52 = 30.3 s; no `Aborting`; no `stopping restart-manager` between `Restoring containers: start.` and `Loading containers: done.` (PIDs 70849, 98291); `rerun-make-test.txt` `SMOKE TEST: ALL PASS`, T5-AC7/AC9 exact |
| ADR / release report / README consistent | PASS | 36 s / 30.3 s, spark 35 / gold 30, F5 closed, AC6 PASS (re-run) in all three |
| No secrets in evidence | PASS | `spark-[A-Za-z0-9]{14}` / `admin-[A-Za-z0-9]{14}` = 0 in all 3 files; no password/secret values; T5-AC22 secret counts = 0 |
| R4 precondition "≥ 5 min healthy" | DEVIATION (accepted) | spark/gold ≈ 1.5 min old at R-A; recorded in §8a; it produced the worst case, which passed |

AC6: **PASS** (re-run). AC16 stays PENDING until the PR exists.

### Verdict (round 2): **APPROVE**
No point was requested twice; nothing to escalate. Merge still needs the Head of Data's approval and green CI (AC16).
