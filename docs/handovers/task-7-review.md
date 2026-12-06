# Task 7 review – Dashboard (Streamlit on gold)

## Round 1

**Verdict: APPROVE.** 0 blocking issues, 10 nits. All 3 deviations are accepted. The T4-AC8 failure does not block this merge; it belongs to the release clean start.

**Scope:** `git diff main..task-7-dashboard` (36 files; code commits 3135359, 528ff8b, 72dbbb0). Checked against spec `docs/specs/task-7.md` (F1–F14, V1–V9, Q1–Q9), ADR 0007 (binding) and `docs/handovers/task-7-build-integration.md`. `.env` was not read.

**What the reviewer ran (all read-only):**
- `make check`: `services=13 bad=0`, ALL OK.
- `make dashboard-test`: 59 tests OK.
- E0 diff of simulator/consumer/spark/connect/data/fingerprint/status/compose_check/lake-rw policy against `main`: empty.
- `make dashboard-probe` on the live lake: rc 0, `status=ok`, 6 tables `ok`, S1/S2 `OK`, S3 `LIVE`, 1058 ms.
- `infra/make_env.py --dir <tmp>` on a Task 6-style `.env` (no trailing newline): it printed `appended: DASHBOARD_S3_ACCESS_KEY DASHBOARD_S3_SECRET_KEY`, the old bytes are an exact prefix (sha256), the mode stays 600, and a second run printed `kept unchanged`.
- `docker compose ps`: 11 running and healthy, including `dashboard`.

### Blocking
None.

### Deviations declared by the data-engineer
1. **`STREAMING UPDATE` counts as a data commit (`dashboard/dashboard/lake.py:70`): accepted.** The change only affects `tables.agg_order_flow_1m.last_write_ts`. S3 and S4 come from the data columns `window_end` / `ingest_ts`, as V5 defines them. S1/S2 tables have only `WRITE` commits, and V7's S1 row is unchanged. Under a strict WRITE-only rule the streaming table would always show `UNKNOWN`. This matches the "data commit" rule in `infra/status/lake_probe.sh` (it excludes only OPTIMIZE/VACUUM). Record it in V5 (nit 1).
2. **Extra probe fields `duration_ms`, `error`, `last_success_ts` (plus `tables.*.problem`), `model.py:196-198`: accepted.** ADR §9 already requires `duration_ms`. The other fields are additive, contain no PII and no secret, and every V6 field name is present. Record them in V6 (nit 2).
3. **7 counters instead of "8 counters" in V6: accepted. The spec is wrong, the code is right.** `agg_order_flow_1m` has 7 `*_cnt` columns (V1). The 8th value is `new_orders_amount`, which is typed separately in V6. Fix the spec wording (nit 2).

### Nits (optional; owner in brackets)
1. [data-modeler/analyst] Spec V5: add "data commit = `WRITE` or `STREAMING UPDATE`". README:737 says "(`WRITE` commit)" for every table; that text is owned by the devops-engineer.
2. [data-modeler] Spec V6: list the extra probe fields and change "8 counters" to "7 counters + `new_orders_amount`".
3. [data-engineer] `app.py:229` and `metrics.py:321`: when `fact_orders` is a contract mismatch, the caption and S5 say "no orders yet" / `WAITING`. They should say "contract mismatch", because the current text is misleading.
4. [data-engineer] `lake.py:205-206`: the cache is keyed on the version number only. Suppose a table is re-created (for example by `make spark-reset`) while no page is open, and the new table reaches the same version as the cached one. The page would then show the cached, stale data. This is unlikely; a cheap fix is to also key on the commit timestamp.
5. [data-engineer] `metrics.py:191`: `lookup.get(key) or 'Unknown'` also turns an empty-string attribute into `Unknown`, while Spark's `coalesce` keeps `''`. This only matters if the contract is broken.
6. [devops-engineer] Smoke T7-AC11 passes when the one-shots were never sampled (0 MiB). It also does not check N2's "10 refreshes, refresh ≤ 5 s". The release report must measure both; the integration report already measured AppTest at 257 MiB.
7. [devops-engineer] Smoke T7-AC2 does not check the base-image digest. It is pinned in the Dockerfile (verified statically), so an optional `grep '@sha256:' dashboard/Dockerfile` would be enough.
8. [devops-engineer] README fixes:
   - README:186 says the T7 section adds "about a minute"; the measured time is about 17–20 s.
   - README:775-776 list two different banners, but the page shows one combined banner, "Lake not reachable / access denied (<class>)".
9. [devops-engineer] `infra/make_env.py` `split_key`: an `export KEY=…` line is not recognised as present, so the key would be appended a second time. This is an edge case.
10. [devops-engineer] `docker-compose.yml:420`: the comment line is 189 characters long and should be re-wrapped.

### Integration FAIL T4-AC8: not a Task 7 blocker
The failure comes from a bronze event dated 2026-11-30 11:38 UTC: seed order 1002 was updated DELIVERED→CANCELLED by something other than the simulator, a week before Task 7 started. Task 7 did not change `spark/`, `simulator/` or the T4 check (E0 diff is empty). Bronze is append-only, so the event will stay on this stack. It belongs to the **release clean start**: T7-AC1 and T7-AC15 require `make clean-start` + `make test` ALL PASS anyway. If T4-AC8 fails after a clean start, it is a real regression and the release must block. Separately, the human should find out who issued that UPDATE: no agent-log entry records it.

### Acceptance criteria
| AC | Result | Evidence |
|---|---|---|
| T7-AC1 healthy + `ok` | PASS (live). The release must repeat it from a clean start | `ps` healthy; smoke PASS |
| T7-AC2 loopback, pinned | PASS | `127.0.0.1:8501`; tag 1.1.0; 38/38 `==` + hashes; base pinned by digest; telemetry off; `serverAddress=localhost`; External URL = 0 |
| T7-AC3 conventions | PASS | `make check` 13/0 |
| T7-AC4 read-only, gold-only | PASS | smoke: 3 allowed, 8 denied, root shows no write |
| T7-AC5 only the dashboard key | PASS | smoke; compose env has no root/Spark vars |
| T7-AC6 minio-init idempotent | PASS (single run in smoke). The second-run case is NOT TESTED live (devops tested it on a throwaway MinIO) | integration log |
| T7-AC7 numbers reconcile | PASS | smoke: M1–M11 against pinned SQL; T5-AC12 = PG |
| T7-AC8 panels | PASS | AppTest live: 4 tiles, 6 titles, funnel = 0 |
| T7-AC9 empty/missing gold | PARTIAL: (a) unit tests + AppTest fixture PASS; (b)/(c) NOT TESTED | release |
| T7-AC10 auto-refresh | NOT TESTED | needs a browser in the release (N-A4) |
| T7-AC11 load time, memory | PARTIAL: probe 735–1058 ms; server peak 179 MiB of 512 MiB | 10-refresh timing left for the release |
| T7-AC12 no secret/PII | PASS | smoke: 0 hits; `git_files=0` |
| T7-AC13 unit + CI | PASS locally (59 tests, `dashboard=0`); CI NOT TESTED | the PR CI run is still to come |
| T7-AC14 no contract change | PASS static (E0 empty); fingerprints NOT TESTED | release |
| T7-AC15 no regression | FAIL on this stack (T4-AC8, pre-existing data) | release clean start |
| T7-AC16 smoke section | PASS | 9 T7 lines, ≈ 17–20 s |
| T7-AC17 reliability, T7-AC19 README walkthrough, T7-AC20 UAT | NOT TESTED | release |
| T7-AC18 `.env` upgrade | PASS | reviewer temp-dir run + integration run on the real `.env` |

### Other things the reviewer checked
- **Metrics:** M1–M4 use exact Decimal with precision 38, `q()` HALF_UP, and null when a denominator is 0. M5 axis comes from `dim_date`, with a fallback. M6/M7 are left joins, `-1` or a missing key map to `Unknown` (shown last), and duplicate keys are guarded. M9 fills gaps only up to `flow_to`. M10 lists the 5 statuses in fixed order and adds an extra bar for unexpected values. M11 has microsecond precision. S1–S6 thresholds match V5.
- **Read path:** QueryBuilder only, V1 column projection, schema check + cast. There are no writer APIs (a unit test greps for them), one shared lock-protected cache per version, and errors are reported by class name only.
- **Security:** a two-statement policy; minio-init checks the dashboard key against the root key and the Spark key; `read_only` + tmpfs, non-root user, `stop_grace_period` 10 s, `mem_limit` 512m.
