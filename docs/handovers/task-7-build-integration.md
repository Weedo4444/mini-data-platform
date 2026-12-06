# Task 7 – build integration on the live stack (devops-engineer)

- Date: 2026-12-06 (UTC). Branch `task-7-dashboard`, commits 3135359 (data-engineer: app + tests) and 528ff8b (devops: platform).
- Scope: the orchestrator's integration request after Build. This is **not** the release: no clean start was run, and
  release items T7-AC10/AC17/AC18 (on a copied Task 6 `.env`)/AC20 are still open.
- Rules kept: `.env` was never read or printed (changed only by `make env`, checked with `docker compose config -q`). No
  value of a secret or access key is shown below: key IDs are masked as `<masked>`.

## Results

| Step | Command | Result |
|---|---|---|
| 1 | `make env` | `make env: .env exists, appended: DASHBOARD_S3_ACCESS_KEY DASHBOARD_S3_SECRET_KEY` – **PASS** |
| 1 | `docker compose config -q` | `compose config OK` – **PASS** |
| 1 | `make env` (second run) | `make env: .env exists, kept unchanged` (idempotent) – **PASS** |
| 2 | `docker compose up -d --build` | rc 0 in 26 s. Recreated: minio, minio-init (image rebuilt: script + policy), spark and gold (they depend on minio); dashboard created. Others untouched – **PASS** |
| 2 | `docker compose ps -a` (+40 s) | all 11 long-running services `running healthy` incl. `dashboard`; `connect-init`, `minio-init` `exited 0` – **PASS** |
| 2 | `docker compose logs minio-init` | `policy lake-gold-ro created/updated (gold/ of bucket lake read-only)`, `user <masked> created/updated`, `policy lake-gold-ro attached to <masked>`, last line `minio-init ok bucket=lake spark_user=<masked> policy=lake-rw dashboard_user=<masked> dashboard_policy=lake-gold-ro` – **PASS** |
| 2 | dashboard log / health | `INFO dashboard start lake=s3://lake/gold refresh_sec=30 flow_minutes=60 gold_interval_sec=300`; `curl -fsS http://127.0.0.1:8501/_stcore/health` → `ok`; `docker compose port dashboard 8501` → `127.0.0.1:8501` – **PASS** |
| 3 | `make dashboard-test` | 4 s, `Ran 59 tests … OK`, `dashboard tests: run=59 failures=0 errors=0 skipped=0 result=OK` – **PASS** |
| 3 | `make unit-test` | 150 s, `unit-test: simulator=0 consumer=0 spark=0 dashboard=0` (60 / 48 / 83 / 59 tests) – **PASS** |
| 3 | `make check` | `services=13 bad=0`, `check: ALL OK` (also re-run after the fix below) – **PASS** |
| 3 | `make test` | rc 2 in 769 s (12 m 49 s): **46 PASS / 1 FAIL**. All nine `T7-` checks PASS. The single FAIL is **T4-AC8**, caused by pre-existing data (below) – **FAIL, not caused by Task 7** |
| 4 | memory | server peak 179 MiB (cgroup `memory.peak`, 2 sessions + 1 refresh), probe 197 MiB, AppTest 257 MiB (max RSS) – see below |

`read_only: true` fallback: **not needed**. Server, probe, AppTest and the unit tests all run with a read-only root and
the 16 MiB `/tmp` tmpfs.

## `make test` – T7 lines (verbatim, key IDs already masked by the script)

```
PASS T7-AC1 dashboard running/healthy | GET http://127.0.0.1:8501/_stcore/health = ok
PASS T7-AC2 port 127.0.0.1:8501 (loopback) | image mini-data-platform-dashboard:1.1.0 | 38/38 requirements pinned == with hashes | 'External URL' in log=0 | gatherUsageStats serverAddress = False localhost
PASS T7-AC4 dashboard key: ls_gold=allowed ls_gold_log=allowed cat_gold=allowed write_gold=denied delete_gold=denied ls_root=denied ls_silver=denied ls_bronze=denied cat_silver=denied make_bucket=denied admin=denied | root: gold/t7-write-test absent, gold commit kept
PASS T7-AC5 no MINIO_ROOT_*/SPARK_S3_* in the container | AWS_ACCESS_KEY_ID = DASHBOARD_S3_ACCESS_KEY (by hash) | its MinIO policy: lake-gold-ro
PASS T7-AC6 minio-init: policy lake-gold-ro created/updated, user created/updated, attached | last line: minio-init ok bucket=lake spark_user=<masked> policy=lake-rw dashboard_user=<masked> dashboard_policy=lake-gold-ro
PASS T7-AC7 probe = gold SQL on the quiet stack (probe rc=0, 1719 ms): M1=418384.22 M2=5855 M3=90.64 M4=0.2116 | days=432 (axis) M6 groups=7 M7 groups=7 M10 sum=5855 | M11 2025-10-01T08:14:22.000000Z..2026-12-06T19:34:26.174891Z data_time=2026-12-06T19:34:26.174891Z | M9 56 minutes (56 real) | unknown=0/0 cross_check=0 | versions fact_orders:96,dim_product:96,dim_customer:96,dim_date:96,agg_daily_sales:96,agg_order_flow_1m:398
PASS T7-AC8 AppTest render: apptest ok status=ok fact_orders=ok tiles=4 panels=6 funnel=0 elapsed_ms=1059
PASS T7-AC11 probe refresh 735 ms (<= 10000) | server peak 60MiB = 11.7% of 512MiB | one-shot (probe/AppTest) peak 0MiB (< 90%)
PASS T7-AC12  dash_secret: logs=0 git_files=0; root_secret: logs=0; spark_secret: logs=0; @example.com=0 | surnames: Bakker=0 Becker=0 Bernard=0 Bianchi=0 Cerny=0 (dashboard + minio-init logs, probe JSON, AppTest output)
```

- **Delete-denied proof (T7-AC4):** in one container, the dashboard key's `mc rm` of
  `gold/fact_orders/_delta_log/00000000000000000000.json` failed with a 403 (`delete_gold=denied`). Afterwards the root
  alias still finds that commit (`gold commit kept`), and the write test left no `gold/t7-write-test` object.
- **T7-AC7** matches the Task 5 reconciliation of the same quiet window. `T5-AC12` reports `revenue=418384.22 = PG
  non-cancelled sum` and `orders=5855`, so the dashboard numbers equal PostgreSQL through gold.
- Other new lines: **T5-AC1** passes with the extended `minio-init` line masked (`dashboard_user=<masked>`, ADR N-D1).
  **T4-AC17** counts the dashboard among the long-running services (stack peak 4904 MiB ≤ 6144). **T5-AC21** stack
  simultaneous max is 4564 MiB.

### Fix made during integration (my file)
The T7-AC11 line printed `one-shot (probe/AppTest) peak 0MiB`. The probe (≈ 2 s) and the AppTest check (≈ 2.4 s) usually
finish inside one 2-s interval of the `docker stats` sampler, so they are never sampled. 0 MiB was a missing sample, not
a measurement. `infra/smoke_test.sh` now prints `not sampled (shorter than the 2 s sampler)` in that case; the pass
rule is unchanged. The real one-shot peaks are measured directly below. `bash -n` and `make check` pass after the edit.

## The one FAIL: T4-AC8 (pre-existing bronze data, not Task 7)

```
FAIL T4-AC8 transitions: [DELIVERED->CANCELLED=1(min 36543472.590479) NEW->CANCELLED=825 … ] unexpected/negative: 1 | is_amount_ok=false: 0 | purge not CANCELLED: 0
```
Read-only diagnosis (`make spark-sql` on `bronze/orders`):
```
1002  r  DELIVERED  NULL                  NULL             2026-11-28 16:46:46.665  offset 1
1002  u  CANCELLED  DELIVERED->CANCELLED  36543472.590479  2026-11-30 11:38:43.696  offset 8443
1002  d  CANCELLED  NULL                  NULL             2026-11-30 13:47:08.772  offset 13168
```
Seed order 1002 was moved DELIVERED → CANCELLED in PostgreSQL on **2026-11-30 11:38 UTC**, a week before any Task 7
work. The simulator never makes that transition, so this was an UPDATE from outside the simulator; no doc or agent-log
entry records it. Bronze is append-only and keeps that event forever, so T4-AC8 fails on this stack until a clean start
(`make clean-start`). Task 7 changed nothing in `simulator/`, `spark/` or the T4 check (E0 scope). Expected to pass
on the release's clean-start run. Recommendation: decide whether the release runs from a clean start (it should, per
the release procedure) or records this as a known data artefact.

## Duration of `make test`

- This run: **769 s (12 m 49 s)**. Task 6 release baseline: 511 s and 532 s (8 m 31 s / 8 m 52 s).
- Measured cost of the T7 section, by component (timed one by one on the same stack, same commands):

| Part | Time |
|---|---|
| probe inside the quiet window (`compose run … dashboard.probe`) | ≈ 2.1 s |
| 11 V7 queries in the shared spark-sql JVM (`SELECT count(*)` alone 15 s → with the T7 set 23 s) | ≈ 8 s |
| AppTest (`compose run … dashboard.apptest_check`) | ≈ 2.4 s |
| T7-AC2 config check (`compose run … python -c`) | ≈ 1.1 s |
| T7-AC4 RO container + 2 root `mc` containers (AC4 after-check, AC5) | ≈ 2.1 s |
| `exec env/printenv`, `ps`, `port`, `config --images`, logs, PSQL, Python comparisons | < 1 s |
| **Total T7 section** | **≈ 17–20 s (≤ 90 s: PASS)** |

- The rest of the longer run is outside the T7 code; the smoke log has no timestamps to split it exactly. Two
  differences from the Task 6 baseline:
  - the stack holds far more data now (21.8 k orders events, which the T3/T4 checks re-read from offset 0);
  - spark/gold/minio were recreated about 2 min before the run by `up -d --build`.
- The release should time `make test` on its clean-start stack for a like-for-like number.

## Memory (input for the `mem_limit` decision, ADR 0007 §8)

| What | How measured | Peak |
|---|---|---|
| dashboard server, idle | `docker stats` | 45 MiB |
| server, 2 scripted Streamlit sessions (websocket `rerun_script`, in-network throwaway container of the dashboard image) → **1** shared refresh, `reloaded=` all 6 tables, `duration_ms=792` | `docker stats` every ~1 s / cgroup `memory.peak` since start | 165 MiB / **179 MiB** |
| server after the sessions | `docker stats` | 151 MiB |
| `python -m dashboard.probe` (one-shot, rc 0) | `getrusage(RUSAGE_CHILDREN).ru_maxrss` | **197 MiB** |
| `python -m dashboard.apptest_check` (one-shot, rc 0) | same | **257 MiB** |

Assessment:
- The ADR pre-approves lowering the server to `384m` if its measured peak is < 200 MiB; the server peak is **179 MiB**.
- But `compose run` one-shots inherit the service's `mem_limit`. AppTest at 257 MiB would sit at 67 % of 384 MiB (< 90 %),
  the probe at 51 %. Both stay under the B3 limit either way.
- Recommendation: keep **512m** until the release re-measures with a real browser tab (T7-AC10), then decide. 384m fits
  the numbers above, but with less margin for the one-shots.

The two-session check also shows R2 working: two parallel sessions caused exactly **one** `dashboard refresh` log line.

## State after integration
All 13 services as before (11 healthy, 2 one-shots exit 0). The simulator and gold were started again by the smoke test.
Temp files under `/tmp/t7int-*` are mine and are removed after this report. Nothing is committed.
