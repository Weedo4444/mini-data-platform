# Task 7 – Release report (stage 5 Release / 6 Operate)

| | |
|---|---|
| Author | `devops-engineer`, 2026-12-07 |
| Branch | `task-7-dashboard` at f95d512 plus the uncommitted release changes listed under "Changes" |
| Review | round 1 **APPROVE**, 0 blocking, 10 nits (`docs/handovers/task-7-review.md`) |
| Verdict | **RELEASE PASS – all ACs closed (2026-12-07).** The clean start and `make test` were ALL PASS 47/47 twice, and T4-AC8 passes after the clean start: the Build-time FAIL was the pre-existing bronze row of 2026-11-30, not a regression. B1 = Task 6 fingerprints (C1–C8 identical). Every automatable release AC passed. Closed after the merge of PR #7: T7-AC10 (Head of Data browser), T7-AC17 daemon restart, T7-AC20 (UAT accepted), T7-AC13 CI part – see "Post-merge closure" |
| Stack state at handover | RUNNING: 11 long-running services healthy, `connect-init` and `minio-init` `Exited (0)`, all `RestartCount` 0, `OOMKilled` false, `make status` rc 0 (06:12:29Z) |

## Environment
| Item | Value |
|---|---|
| Host | Fedora Linux 45, kernel 7.3.6-300.fc45.x86_64, 31 GiB RAM, user in the `docker` group (no `sudo`) |
| Docker | Engine 29.10.1, Compose v5.8.0 (unchanged since Task 6) |
| New image | `mini-data-platform-dashboard:1.1.0`, base `python:3.11.18-slim-trixie@sha256:7032841967d0…` (digest-pinned) |
| `.env` | Not read by the agent. The two dashboard keys were appended by `make env` during Build (integration report). Secrets are checked only by count or by hash inside the smoke test |
| Browser used by the agent | headless Firefox (host package) with a throwaway profile under `/tmp`, kept on `http://localhost:8501/` from 05:41 to 06:12Z so the page's own browser timer drove the refreshes. This is **supporting** evidence only; T7-AC10 still needs your own browser session |

Times are UTC. Evidence in git: `docs/handovers/task-7-evidence/` (fingerprint `b1/`, both `make test` outputs, the
dashboard refresh log lines, the AC9 outputs). No file there contains a key or secret: a count of the access-key patterns
gives 0, and the only `@example.com` matches are the check labels `@example.com=0`.

## Changes made in this release (devops-owned files and docs)
- `README.md`, review nit 8:
  - the `T7-` section adds "about 17–20 s (limit 90 s)", not "about a minute";
  - there is now one combined banner, "Lake not reachable / access denied (`<class>`)", in the "On an empty lake" text, the troubleshooting table (the two rows are merged) and the upgrade note;
  - the freshness row says that the gold batch tables count `WRITE` commits, the streaming order-flow table also counts `STREAMING UPDATE`, and maintenance commits never count (review nit 1, README part).
- `README.md`, release facts:
  - the Task 7 clean-start timings are under "Expected timings";
  - the `make test` duration paragraph has the Task 7 numbers;
  - a `docker compose restart dashboard` line was added to the dashboard commands;
  - the Status line for Task 7 is ticked, and it names the pending human and CI items.
- `docker-compose.yml`: the 189-character `minio-init` comment line is wrapped (review nit 10). This is a comment only; `docker compose config -q` and `make check` pass.
- `Makefile` `dashboard-probe`: the recipe now has `@`. **Finding R1 (below):** make echoed the command line to stdout, so the documented `make dashboard-probe > /tmp/t7-probe.json` wrote invalid JSON. Re-verified: rc 0, the file parses, `make check` ALL OK. Neither the smoke test nor CI calls this target.
- New evidence directory `docs/handovers/task-7-evidence/`.
- No change in `dashboard/`, `spark/`, `simulator/`, `consumer/`, `connect/`, `data/` or `infra/`.

## 1. Clean start (T7-AC1, N3)
```
$ make clean-start            # = make reset (docker compose down -v) + make up (docker compose up -d --build)
T0 = 2026-12-07T05:40:24Z, rc 0, returned after 39 s
```
| Event | Time | From T0 |
|---|---|---|
| `minio-init` exited 0 | 05:40:46.4Z | +22 s |
| `dashboard` start line `dashboard start lake=s3://lake/gold refresh_sec=30 flow_minutes=60 gold_interval_sec=300` | 05:40:47.1Z | +23 s |
| `dashboard` first healthcheck exit 0 | 05:40:48.98Z | **2.6 s after minio-init** (N3: ≤ 60 s) |
| all 11 long-running `(healthy)`, both inits `Exited (0)` | 05:41:10Z | +46 s |
| `curl -fsS http://127.0.0.1:8501/_stcore/health` | – | `ok` |
| first `gold run status=ok … fact_orders:128` | 05:42:06Z | +102 s |
| numbers on the open page (refresh `reloaded=fact_orders,dim_product,agg_daily_sales`) | 05:42:33Z | +129 s |

## 2. `make test` – T7-AC15 (no regression), T7-AC16 (smoke section)
| Run | Start | Result | Duration |
|---|---|---|---|
| 1 (right after the clean start) | 05:43Z | rc 0, **47 PASS / 0 FAIL**, `SMOKE TEST: ALL PASS` | 683 s = 11 m 23 s, **including a 126 s wait** (`streaming for 174s only; waiting 126s more`): 557 s of test |
| 2 (stack streaming for 875 s, timestamped lines) | 05:54:57Z | rc 0, **47 PASS / 0 FAIL**, `SMOKE TEST: ALL PASS` | **523 s = 8 m 43 s** |

Comparison with Task 6 (8 m 31 s / 8 m 52 s = 511 / 532 s, 38 checks): run 2 is inside that range. The T7 section
was bracketed with the run 2 timestamps:
- the section 7 block took 6 s (`---- Task 7 checks` 06:03:34 → `SMOKE TEST: ALL PASS` 06:03:40);
- the probe in the quiet window took 1.3 s (`probe rc=0, 1342 ms`);
- the T7 queries in the shared spark-sql JVM took ≈ 8 s (inside the 32 s `---- Task 7: dashboard probe` block, as measured during integration).

**T7 section ≈ 16–20 s, ≤ 90 s: PASS.** The 12 m 49 s of the Build integration run came from the large stack (21.8 k
events re-read by T3/T4), not from Task 7.

Key lines (run 1; run 2 is the same pattern):
```
PASS T4-AC8 transitions: NEW->CANCELLED=20(min 3.000344) NEW->PAID=129(min 1.000103) PAID->CANCELLED=10(min 1.000084) PAID->SHIPPED=123(min 0.999998) SHIPPED->DELIVERED=125(min 1.000056) | is_amount_ok=false: 0 | purge not CANCELLED: 0
PASS T5-AC12 agg = fact: orders=268 cancelled=37 revenue=18000.44 = PG non-cancelled sum | not purged=252 = PG orders, purged=16 | …
PASS T4-AC17 spark peak 1507MiB = 73.6% of mem_limit 2048MiB (< 90%) | stack peak 4628MiB over 11 services (<= 6144) | OOMKilled=0
PASS T5-AC21 spark 1507MiB=73.6% | minio 493MiB=64.2% | gold 891MiB=58.0% (< 90% each) | stack simultaneous max 4364MiB, with a gold run active 4364MiB (<= 6144) … | OOMKilled=0
PASS T7-AC1 dashboard running/healthy | GET http://127.0.0.1:8501/_stcore/health = ok
PASS T7-AC2 port 127.0.0.1:8501 (loopback) | image mini-data-platform-dashboard:1.1.0 | 38/38 requirements pinned == with hashes | 'External URL' in log=0 | gatherUsageStats serverAddress = False localhost
PASS T7-AC4 dashboard key: ls_gold=allowed ls_gold_log=allowed cat_gold=allowed write_gold=denied delete_gold=denied ls_root=denied ls_silver=denied ls_bronze=denied cat_silver=denied make_bucket=denied admin=denied | root: gold/t7-write-test absent, gold commit kept
PASS T7-AC5 no MINIO_ROOT_*/SPARK_S3_* in the container | AWS_ACCESS_KEY_ID = DASHBOARD_S3_ACCESS_KEY (by hash) | its MinIO policy: lake-gold-ro
PASS T7-AC6 minio-init: policy lake-gold-ro created/updated, user created/updated, attached | last line: minio-init ok bucket=lake spark_user=<masked> policy=lake-rw dashboard_user=<masked> dashboard_policy=lake-gold-ro
PASS T7-AC7 probe = gold SQL on the quiet stack (probe rc=0, 1240 ms): M1=18000.44 M2=268 M3=77.92 M4=0.1381 | days=433 (axis) M6 groups=7 M7 groups=7 M10 sum=268 | M11 2025-10-01T08:14:22.000000Z..2026-12-07T05:52:12.792078Z data_time=2026-12-07T05:52:18.792271Z | M9 57 minutes (9 real) | unknown=0/0 cross_check=0 | versions fact_orders:3,…,agg_order_flow_1m:8
PASS T7-AC8 AppTest render: apptest ok status=ok fact_orders=ok tiles=4 panels=6 funnel=0 elapsed_ms=460
PASS T7-AC11 probe refresh 273 ms (<= 10000) | server peak 146MiB = 28.6% of 512MiB | one-shot (probe/AppTest) peak not sampled (shorter than the 2 s sampler)
PASS T7-AC12  dash_secret: logs=0 git_files=0; root_secret: logs=0; spark_secret: logs=0; @example.com=0 | surnames: Bakker=0 Becker=0 Bernard=0 Bianchi=0 Cerny=0 (…)
SMOKE TEST: ALL PASS
```
T7-AC7 reconciles the dashboard with PostgreSQL through T5-AC12: in both, revenue = 18000.44 and orders = 268.

## 3. T7-AC9 – empty and missing gold
**(a)** Unit tests: `make dashboard-test` → `dashboard tests: run=59 failures=0 errors=0 skipped=0 result=OK`.

**(b) Clean start, before the first gold run** (05:41:16Z, gold logged `status=skipped reason=missing_source`):
- `APPTEST` → `apptest ok status=waiting fact_orders=missing tiles=0 panels=6 funnel=0 elapsed_ms=801`. The check
  asserts the "Waiting for the first gold run – …" info text and "no orders yet"; there was no exception element and no
  traceback.
- `PROBE` → rc 0, `status=waiting`, all 6 tables `missing`, `kpis`/`date_range` null.
- Server log with the browser open: exactly 6 `dashboard table missing` WARNINGs per refresh (1 per table).
- At 05:42:03Z the refresh hit the dims-before-fact read race (`dim_customer:0,dim_date:0`, fact missing) and stayed
  `waiting`; at 05:42:33Z the numbers appeared **without a restart**. The service was `(healthy)` throughout.

**(c) `make spark-reset` with the page open** (06:09:2xZ):
- `spark-reset: bronze/ silver/ gold/ _checkpoints/ deleted in lake`, rc 0.
- APPTEST → `status=waiting fact_orders=missing tiles=0 panels=6 funnel=0`; PROBE → `waiting`, 6× `missing`.
- Server log (`task-7-evidence/ac9c-spark-reset-dashboard-log.txt`): refreshes at 06:09:33 / 06:10:03 / 06:10:33 were
  `status=waiting`. At most 1 WARNING per table per refresh, 0 tracebacks, 0 ERROR lines.
- 06:11:03Z: `status=ok reloaded=fact_orders,dim_product,dim_customer,dim_date,agg_daily_sales`. The numbers came back
  ≈ 94 s after the reset, with no restart.
- `RestartCount` 0, `healthy`.

**PASS.**

## 4. T7-AC11 – load time and memory, `mem_limit` decision (ADR 0007 §8)
**Load time (N2).** The refreshes were driven by the open browser tab: 45 `dashboard refresh` lines from 05:41:33 to
06:12Z, interval 29.96–30.04 s.

| Measure | n | Max | Limit |
|---|---|---|---|
| refresh, versions unchanged (`reloaded=none`) | 18 | 116 ms | 2 s |
| refresh after a new gold run / new order-flow window | 21 | 111 ms (165 ms during `lake-optimize`) | 5 s |
| first full read = `PROBE` cold, **10 consecutive runs** | 10 | `duration_ms` 293–452, wall 1.22–1.58 s incl. container start | 10 s |
| AppTest full render (smoke) | 2 | 485 ms | 10 s |

**Memory.**
| What | Method | Peak |
|---|---|---|
| server, ≈ 31 min, 1 browser tab, 2 × `make test`, `lake-optimize`, `spark-reset` | cgroup `memory.peak` | **167 MiB** (now 151 MiB, all anon) = 32.6 % of 512 MiB |
| server during `make test` | smoke sampler | 146 / 161 MiB |
| `python -m dashboard.probe` one-shot | `ru_maxrss` of the child / container cgroup peak | 179 MiB / 90 MiB |
| `python -m dashboard.apptest_check` one-shot | same | 238 MiB / 146 MiB |
| Build integration (big lake, 5 855 orders) for comparison | – | server 179 MiB, AppTest 257 MiB |
| stack | T4-AC17 / T5-AC21 | peak 4 628 MiB, simultaneous max 4 364–4 488 MiB (≤ 6 144) |

**Decision: keep `mem_limit: 512m`.** The ADR pre-approves `384m` when the server peak is < 200 MiB, and 167 MiB
technically qualifies. I keep 512m for three reasons:
1. The one-shots inherit the same limit. AppTest already reached 257 MiB on the bigger Build lake (67 % of 384m), and
   memory grows with `fact_orders` (measured ≈ +670 orders per hour: 128 → 463 between 05:42Z and 06:12Z).
2. This release measured only one tab over 31 minutes.
3. Changing the limit now would invalidate the clean-start test that was just run.

The stack has 1.6 GiB of headroom under 6 144 MiB, so the extra 128 MiB of ceiling costs nothing real. Revisit with a
multi-day measurement if headroom gets tight. **PASS** (peak < 90 % of the limit in every measurement).

## 5. T7-AC14 – no data-contract change
- E0: `git diff --stat main -- simulator consumer spark/app spark/conf spark/jars.lock connect/shop-postgres-cdc.json data`
  → empty.
- Fingerprint before (Task 7 Build stack, 05:39Z) and after (release stack, 06:05Z, after the clean start and two
  `make test` runs): `infra/fingerprint.sh /tmp/…/b1` rc 0.
- `diff -r docs/handovers/task-6-evidence/b1 <release b1>` → **empty**; `diff -r docs/handovers/task-6-evidence/b0 <release b1>` → **empty**.
- The release fingerprint is kept in `docs/handovers/task-7-evidence/b1/`.

**PASS.**

## 6. T7-AC6 – `minio-init` idempotent (second run, live)
`docker compose up -d minio-init` was run twice on the release stack. Both runs exited 0, and each logged:
```
minio-init policy lake-gold-ro created/updated (gold/ of bucket lake read-only)
minio-init user <masked> created/updated
minio-init policy lake-gold-ro attached to <masked>
minio-init ok bucket=lake spark_user=<masked> policy=lake-rw dashboard_user=<masked> dashboard_policy=lake-gold-ro
```
No secret appears in the log. **PASS** (this closes the review's "second run NOT TESTED live").

## 7. T7-AC17 – reliability (agent part)
| Step | Result |
|---|---|
| `docker compose restart minio` (06:05:01Z, page open) | MinIO healthy after ≈ 2 s, the next refresh (06:05:03Z) `status=ok`; dashboard `RestartCount` 0, healthy; spark and gold healthy |
| Access-error path (stands in for "MinIO down / key rejected" without stopping MinIO, which Task 6 did not cover) | one-shot probe with a wrong secret: rc 1, `status=error error=OSError`, `kpis` null, log `ERROR dashboard refresh status=failed error=OSError`; the secret is not echoed (0 hits). The page banner itself is covered by the unit tests |
| `make lake-optimize` (06:05:37Z, 182 s, rc 0, page open) | 7 refreshes during and after it, all `status=ok` (70–165 ms); `RestartCount` 0 for dashboard, spark and gold; afterwards the probe shows S1 `OK`, `fact_orders` v8 `last_write_ts` = the gold run that followed |
| Docker daemon restart | **PASS** (2026-12-07, run by the Head of Data) – see "Post-merge closure" |

## 8. T7-AC19 – README walkthrough (Dashboard section, verbatim)
| Command | Output |
|---|---|
| `docker compose ps dashboard` | `Up 30 minutes (healthy)` |
| `curl -s http://127.0.0.1:8501/_stcore/health; echo` | `ok` |
| `make dashboard-logs` | `dashboard start lake=s3://lake/gold refresh_sec=30 …`, then `dashboard refresh …` lines |
| `make dashboard-probe` | rc 0, JSON `status=ok` (after the R1 fix the redirect gives valid JSON) |
| `make dashboard-test` | `run=59 failures=0 errors=0 skipped=0 result=OK` |
| `docker compose port dashboard 8501` | `127.0.0.1:8501` |
| Deploy from scratch block (`make clean-start` path) | as in §1; the "~2 min" until numbers matches the measured +129 s |

The panel table states M1–M11, and "all time = since the last clean start" appears at README L722/L727. Not re-run in
the release: key rotation (it means editing `.env`, which agents do not touch) and the Task 6 → 7 upgrade
(T7-AC18, already PASS in review and integration on the real `.env`). **PASS** for what was run.

## Acceptance criteria
| AC | Result | Evidence |
|---|---|---|
| T7-AC1 | **PASS** | §1: healthy 2.6 s after minio-init, `ok` |
| T7-AC2 | **PASS** | smoke; base `FROM python:3.11.18-slim-trixie@sha256:…` (review nit 7 checked by hand) |
| T7-AC3 | **PASS** | `make check` `services=13 bad=0`, ALL OK (also after the release edits) |
| T7-AC4 | **PASS** | smoke (3 allowed, 8 denied, write test absent, gold commit kept) |
| T7-AC5 | **PASS** | smoke |
| T7-AC6 | **PASS** | smoke + §6 (second run live) |
| T7-AC7 | **PASS** | smoke runs 1 and 2; = PG via T5-AC12 |
| T7-AC8 | **PASS** | smoke AppTest `tiles=4 panels=6 funnel=0` |
| T7-AC9 | **PASS** (a, b, c) | §3 |
| T7-AC10 | **PASS** (Head of Data browser, 2026-12-07; "Post-merge closure") | Earlier supporting evidence: headless Firefox for 31 min gave 45 refreshes every 30 s with no click, and the versions moved with every gold run (`dashboard-refresh-lines.txt`). The spec requires your own browser: steps below |
| T7-AC11 | **PASS** | §4: 10 cold reads ≤ 452 ms, refresh ≤ 116 ms, server 167 MiB / one-shots ≤ 238 MiB of 512 MiB; T4-AC17/T5-AC21 PASS; `mem_limit` kept at 512m |
| T7-AC12 | **PASS** | smoke `logs=0 git_files=0`, `@example.com=0`, surnames 0; evidence files 0 key patterns |
| T7-AC13 | **PASS** (CI on PR #7: check, unit-python, unit-spark pass) | `make dashboard-test` 59 OK (`make unit-test` 0/0/0/0 in Build integration, no code change since); the CI run comes with the PR |
| T7-AC14 | **PASS** | §5 E0 empty, fingerprint diff empty |
| T7-AC15 | **PASS** | §2 47/47 twice incl. T4-AC8 |
| T7-AC16 | **PASS** | §2 9 `T7-` lines, section ≈ 16–20 s |
| T7-AC17 | **PASS** | §7 + "Post-merge closure" |
| T7-AC18 | PASS (review + integration) | not re-run (the agent does not touch `.env`) |
| T7-AC19 | **PASS** | §8 |
| T7-AC20 | **PASS** – Head of Data: "akceptuję dashboard" (2026-12-07) | steps below |

## Manual steps for the Head of Data (done 2026-12-07, see "Post-merge closure")
Run them on the running stack, in this order, and send the noted values back to the orchestrator for this report.

**T7-AC10 – auto-refresh in a real browser (≈ 5 min)**
1. Open `http://localhost:8501` in your normal browser. Scroll down to "Data freshness" and note the `fact_orders`
   **version** and the "page refreshed `<ts>` UTC" line.
2. In a terminal: `T=$(date -u +%FT%TZ); make gold` (one gold run now, ≈ 1 min).
3. **Do not click anything.** Within 35 s after `make gold` finishes, the `fact_orders` version on the page must
   increase by 1 and "page refreshed" must move; the scroll position stays where it was.
4. `docker compose logs --since "$T" dashboard | grep 'dashboard refresh'`: expect about one line per 30 s while the tab
   is open, the last one with `reloaded=fact_orders,…`.
5. Optional: open a second tab; the log still shows one line per 30 s (shared cache), not two.
6. Optional: a screenshot of the page for this report (no secrets are on the page).

**T7-AC20 – UAT sign-off (lecture 2 Flow B gate)**
Check, on the same page:
- the caption "Data from … to … UTC (since the last clean start)" is above the tiles;
- the 4 tiles: Revenue (subtitle "non-cancelled orders, incl. unpaid NEW"), Orders, Avg order value, Cancellation rate;
- "Revenue over time", "Revenue by product category", "Revenue by customer country", "Live order flow per minute",
  "Status distribution" (not "funnel"), "Data freshness";
- English labels, 2-dp amounts without a currency symbol, UTC times.

Reply "accepted" or list the changes. The orchestrator records the sign-off here.

**T7-AC17 – Docker daemon restart (same procedure as Task 6 AC6)**
1. `date -u +%FT%TZ; sudo systemctl restart docker` (once, from a steady state).
2. The agent or orchestrator then polls read-only. Pass: within ≤ 2 min, `dashboard` is `(healthy)` again with no
   command typed; `curl -s http://127.0.0.1:8501/_stcore/health` → `ok`; `docker inspect -f '{{.RestartCount}}'` stays
   stable; `make status` rc 0 after ≈ 5 min.

## Findings and dispositions
| # | Finding | Disposition |
|---|---|---|
| R1 | `make dashboard-probe > file` wrote make's echoed command line before the JSON, so the documented redirect (Makefile comment) produced invalid JSON | **Fixed** in this release (`@` on the recipe, devops-owned Makefile); re-verified |
| R2 | The smoke T7-AC11 line still prints `one-shot … not sampled` (review nit 6) | Release measured the one-shots directly (§4: 179 / 238 MiB). Backlog: measure `ru_maxrss` inside the one-shot in the smoke test |
| R3 | The Build-time T4-AC8 FAIL (seed order 1002 DELIVERED→CANCELLED on 2026-11-30) | Gone after the clean start (T4-AC8 PASS twice). **Closed (2026-12-07):** the Head of Data made that UPDATE by hand for a presentation; not a defect |

**Backlog (review nits not fixed here, owners per the review):**
- nit 1 spec V5 and nit 2 spec V6 wording (data-modeler);
- nit 3 "contract mismatch" caption, nit 4 cache key incl. commit timestamp, nit 5 empty-string attribute → `Unknown` (data-engineer);
- nit 6 one-shot memory in the smoke test (R2), nit 7 a smoke-test digest grep (checked by hand here), nit 9 `export KEY=` in `make_env.py` `split_key` (devops-engineer).

Two more lines in `docker-compose.yml` are over 150 characters (L270: 151, L599: 169). They are pre-existing comment
lines, left as they are.

## Not proven
- Nothing open: T7-AC10 / AC20 / the AC17 daemon restart and CI were closed after the merge (see "Post-merge closure").
- A MinIO **outage** longer than one refresh. The restart lasted ≈ 2 s, so no refresh landed in it. The failure path
  was exercised with a wrong key (one-shot probe) instead. A longer MinIO stop is not in the Task 6 failure matrix
  and was not run, to avoid side effects on Spark.
- Memory over days of growth. This release measured 31 minutes; Build measured a 5 855-order lake (server 179 MiB).
- A fresh clone without project images (Task 6 AC3 method) was not repeated. The warm `make clean-start` rebuilt
  the dashboard image from cache.

## Runbook (dashboard additions)
- **Deploy / upgrade order (Task 6 → 7):** `git pull` → `make env` (appends the 2 dashboard keys, names only) →
  `docker compose up -d --build` (rebuilds the MinIO image so `minio-init` creates the read-only user; builds the
  dashboard) → `docker compose logs minio-init | tail -1` ends with `dashboard_policy=lake-gold-ro` → open
  `http://localhost:8501`.
- **Restart:** `docker compose restart dashboard` (stateless, safe any time). After `make spark-reset` or a clean start,
  the page waits for the first gold run (≈ 1.5–2 min) and recovers by itself.
- **Logs:** `make dashboard-logs`: one `dashboard refresh` line per 30 s **only while a page is open**; WARNING per missing
  table; ERROR `status=failed error=<class>` on lake or key problems. Numbers without a browser: `make dashboard-probe`.
- **Common failures:**
  - Banner "Lake not reachable / access denied": first `docker compose ps minio`, then the `minio-init` last line.
  - Freshness `STALE`: `make status` / `make gold-logs`.
  - Order flow `QUIET`: the simulator is stopped or at `SIM_MAX_EVENTS`; this is not a fault.
- **Memory:** `mem_limit` 512m; measured server ≤ 179 MiB, one-shots ≤ 257 MiB.

## Rollback
Check out `main` (Task 6 release) and `docker compose up -d --build --remove-orphans`. The two appended `.env` lines are
then ignored. The read-only MinIO user and policy stay (harmless); remove them per README "Upgrading". No data migration.

## Post-merge closure (2026-12-07, orchestrator, PR #7 merged at 06:38:52Z as 7090302)
- **T7-AC13 CI:** PR #7 checks `check` pass (6 s), `unit-python` pass (53 s, includes the dashboard suite), `unit-spark` pass (2 m 57 s).
- **T7-AC17 Docker daemon restart:** the Head of Data ran `sudo systemctl restart docker` at 11:54:48Z. journald: stop
  11:54:51Z → stopped 11:55:23Z (32 s), `Loading containers: done` 11:55:25Z, started 11:55:26Z. With no command typed,
  `dashboard` started 11:55:24Z and was `(healthy)` by 11:56:23Z (≤ 1 min, limit 2 min), `/_stcore/health` → `ok`,
  `RestartCount` 0 before and after; all 11 services `(healthy)`. `make status` at 12:00:45Z: `status=OK not_ok=`, rc 0.
- **T7-AC10 auto-refresh (Head of Data browser, tab in the foreground, no click):** the first attempt right after the
  daemon restart left only 2 refresh lines (11:57:05Z, 11:57:50Z), so it was repeated. Repeat: the page was reloaded,
  then `make gold` (gold run `status=ok` at 12:04:41Z, `fact_orders` version 25). `dashboard refresh` lines:
  12:01:20 (fact_orders 24, `reloaded=fact_orders,agg_daily_sales` after the scheduled gold run), 12:01:50, 12:02:20,
  12:02:50, 12:03:20, 12:04:16, 12:04:46 (fact_orders **25**, `reloaded=fact_orders,dim_product,dim_customer,dim_date,
  agg_daily_sales,…`). The new version reached the page 5 s after the gold run ended (limit 35 s). One gap of 56 s
  (12:03:20 → 12:04:16) instead of 30 s while `make gold` stopped the gold service; not investigated further (likely
  browser timer throttling), recorded as backlog. Head of Data confirmed the version rose without a click.
- **T7-AC20 UAT:** accepted by the Head of Data ("akceptuję dashboard").

