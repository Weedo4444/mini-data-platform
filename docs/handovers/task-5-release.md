# Task 5 – Release report (stage 5 Release / 6 Operate)

| | |
|---|---|
| Author | `devops-engineer`, 2026-11-28 |
| Branch | `task-5-delta-lake` at 3f256b6 (review round 2 = **APPROVE**, 0 blocking, `docs/handovers/task-5-review.md`) + the uncommitted release changes listed below |
| Scope | `minio` (built from pinned source) + one-shot `minio-init`, Delta Lake on `s3a://lake` (bronze / silver / gold), the streaming job on Delta, the `gold` batch service, Makefile targets `gold`/`gold-logs`/`lake-ls`/`lake-optimize`/`spark-reset`/`test-ac13`, the `T5-` section of `make test`; all Task 1–4 services in the same stack |
| Verdict | **PASS**. The clean start of README "Deploy from scratch" needs no manual step. `make test` was ALL PASS three times (38/38 each): on the clean stack, with the new T5-AC21 restart loop forced to run 3 times, and after `make spark-reset`. `make spark-test` ran 83 tests OK and `make test-ac13` passed. AC1–AC26 pass. AC15 (hard kill of the streaming job) was not re-run; its evidence comes from the build run (see the AC table) |
| Stack state at handover | **RUNNING in normal mode**. 9 long-running services are healthy, `minio-init` and `connect-init` show Exited (0), and the connector + task are `RUNNING`. The lake was rebuilt from `earliest` by the AC18 reset at 01:19:57Z. Every container has RestartCount 0 and OOMKilled=false. One key generation (no `RESET_DATA` in this release) |

## Environment
| Item | Value |
|---|---|
| Host | Fedora Linux 45, kernel 7.3.6-300.fc45.x86_64, SELinux enforcing, 31 GiB RAM |
| Docker | Engine 29.10.1, Compose v5.8.0; user in the `docker` group (no `sudo`) |
| Images | `postgres:16.16-trixie`, `apache/kafka:3.7.2`, `confluentinc/cp-schema-registry:7.7.13`, `curlimages/curl:8.23.0`; local builds `mini-data-platform-{connect,simulator,consumer}`, `mini-data-platform-spark:task5` (used by `spark` and `gold`, one image id `840faf647b94`), `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` (used by `minio` and `minio-init`) |
| Config | the owner's repo `.env`, loaded only by compose. The agent did not read or print it. Secrets for the AC22/console checks were read into shell variables from the container env (`printenv`), the way spec AC22 does it, and never printed |

Helpers: the spec's `PSQL` (task-2), `KCLI`, `CONSUME`, `JSTAT` (task-3), `SQL`, `JFLOW` (task-4) and `D`, `MC` (task-5),
copied verbatim from the specs into a scratch file and sourced. Times are UTC. A `docker stats` sampler ran every 5 s for
the whole release (00:29:48–01:31:13, 556 samples).

## Changes made in this release (devops-owned files only)
| File | Change | Why |
|---|---|---|
| `infra/smoke_test.sh` | R2-1: `SMOKE_GOLD_WAIT_SEC` now defaults to `GOLD_RUN_TIMEOUT_SEC` (env, else the `.env` line, else 240) + 15 s scheduler grace + 15 s margin = **270 s**. A new `env_key KEY` helper reads only that one `.env` line (`env_bucket` uses it now). If the wait for the gold boot run after the quiet window times out, the restart loop is **skipped**, so gold is never restarted mid-run. T5-AC21 then FAILs with the reason `gold boot run after the quiet window not finished in 270s, extra runs skipped (no restart mid-run)` | review round 2 nit R2-1 |
| `infra/t4_ac13.sh` | R2-2: when the script runs on its own, `BUCKET` resolves like the smoke test and compose do: `BUCKET` → `S3_BUCKET` env → the `S3_BUCKET=` line of `.env` → `lake`. `make test-ac13` still passes `BUCKET` explicitly | review round 2 nit R2-2 |
| `README.md` | Task 5 ticked with a link to this report. Measured Task 5 clean-start times (Deploy from scratch + Known limitations). The R2-1 behaviour is documented in the `make test` paragraph. Smoke duration updated to the measured ~9–12 min. Fixed the `make lake-ls` comment, which said "2 levels" but the tree shows layers, tables and one level below them | measured in §1/§2; AC20 found the comment wrong |
| `.gitignore` | `.venv-lake/` added | README step 5 (optional `deltalake`) creates this venv in the repo root; it should not show up as untracked |

No compose, Dockerfile, Makefile, `spark/app` or `spark/tests` change.

`bash -n infra/smoke_test.sh` and `bash -n infra/t4_ac13.sh` → OK. Helper checks: the bucket resolved to `lake` and
`SMOKE_GOLD_WAIT_SEC` to 270 with no override. With `GOLD_RUN_TIMEOUT_SEC=100` it was 130. A mock of the loop with
`wait_gold_run` returning 1 printed the "extra gold runs skipped" line, made 0 restarts and set `gold_boot_timeout=1`.
With `wait_gold_run` succeeding, it restarted once and stopped at 3 runs.

## Commands run and key output (trimmed)

### 1. Clean start, exactly README "Deploy from scratch" (AC17, AC1, AC4, AC5)
```
$ docker compose down -v            # 00:36:21 → 00:36:27, rc 0; volumes minio_data, pg_data, kafka_data removed
$ docker compose up -d --build      # 00:36:27 → 00:37:02, rc 0 (spark image rebuilt: created 00:36:30Z)
(per-second poll of docker compose ps -a, scratch poll.log)
```
| Event (T0 = 00:36:27, `down -v` returned / `up` started) | Time | + s |
|---|---|---|
| `minio-init` Exited (0): `ok bucket=lake spark_user=spark-lake policy=lake-rw` | 00:36:45 | +18 |
| first gold run `WARNING gold run status=skipped … reason=missing_source table=silver/customers` (service stays healthy) | 00:36:49 | +22 |
| spark start line `lake_root=s3a://lake checkpoint_root=s3a://lake/_checkpoints format=delta`, then `WARNING waiting for schema registry subject …` (expected once) | 00:36:56 | +29 |
| `up -d --build` returned | 00:37:02 | +35 |
| `connect-init`: `registered shop-postgres-cdc: HTTP 201 (created)` … `are RUNNING`, Exited (0) | 00:37:03 | +36 |
| all 9 long-running services `(healthy)`, both inits Exited (0) | 00:37:04 | +37 |
| 6 bronze/silver Delta tables created, `queries started: changes_customers,…,order_flow_1m_console` | 00:37:14–17 | +47–50 |
| **first bronze + silver rows**: `silver query=changes_orders batch=0 source_rows=126 inserted=126 … version=1`, `progress query=changes_orders batch=0 input=137 written=137` | 00:37:25 | **+58** |
| **first gold `status=ok` with facts**: `tables=5 rows=dim_customer:61,dim_product:41,dim_date:1461,fact_orders:130,agg_daily_sales:52 … duration_ms=16107` | 00:38:05 | **+99** |

Nothing was typed by hand between `up` and the first gold facts. Spark started before the SR subjects existed and before
any silver table existed, and the gold service started before silver too. Both continued without a restart (RestartCount 0).
`down -v` took 6 s (no `stop connect` first, which the owner's earlier manual run used). The spec limits (bronze ≤ 5 min,
silver ≤ 7 min, gold ≤ 12 min) were met with a wide margin.
```
image = repo: sha256 of the 27 spark/app + spark/tests *.py files inside the image = HEAD (sorted diff empty)
docker compose config --images | grep -ciE ':latest|bitnami' → 0 ; volumes: pg_data kafka_data minio_data ; spark_data volumes → 0
docker compose port minio 9000/9001 → 127.0.0.1:9000 / 127.0.0.1:9001 ; health/live 200, console 200, SR /subjects 200
make spark-sql Q='DESCRIBE DETAIL delta.`s3a://lake/bronze/orders`'
  → delta … s3a://lake/bronze/orders … ["ingest_date"] … {"delta.appendOnly":"true"} … ["appendOnly","invariants"]
```

### 2. `make spark-test` on the rebuilt image (AC23)
```
$ make spark-test        # 2 min 25 s, rc 0
Ran 83 tests in 143.688s
OK
```

### 3. `make test` #1 on the clean stack (AC25; contains T5-AC1/4/7/9/11/12/21/22)
```
$ make test              # 00:40:56 – 00:50:35, rc 0
PASS AC2 … AC10, AC22 ×3, AC11 latency_p95_ms=476, LIVE                         (Task 2 lines)
PASS T3-AC2 … T3-AC8, T3-AC11 latency_p95_ms=584, T3-AC20 SR 379MiB = 49.3%      (Task 3 lines)
PASS T4-AC3/4/5/6/8, T4-AC10 p95 10180 ms over 373 events, T4-AC17 spark 1495MiB = 73.0%
PASS T5-AC1 minio-init=exited//0 minio=running/healthy/0 | minio RELEASE.2025-10-15T17-29-55Z (commit-id=9e49d5e7…) | mc RELEASE.2025-08-13T08-35-41Z (commit-id=7394ce0d…)
PASS T5-AC4 top: _checkpoints/ bronze/ gold/ silver/ | 12 Delta tables with _delta_log | 5 checkpoints
PASS T5-AC7 bronze = Kafka exactly: customers n=103 0..102 end=103 | products n=90 0..89 end=90 | orders n=717 0..716 end=717 | quarantine 0
PASS T5-AC9 silver = PG | o: 256 256 291770 19677.13 456695366447424143 | CANCELLED=27 DELIVERED=225 NEW=2 PAID=2 | c: 60 60 1830 2 | p: 40 40 820 | purged left 0
PASS T5-AC11 gold one-shot rc=0 in 18s | dim_customer=61 (60+1) dim_product=41 (40+1) | dim_date 1461 20240101 20271231 | orphans=0 unknown-member facts=0 | fact=273 = created
PASS T5-AC12 agg = fact: orders=273 cancelled=44 revenue=17134.62 = PG | not purged=256 = PG, purged=17 | rate decimal(5,4) | newest day 20261128 153 35 0.2288 10918.02
PASS T5-AC21 spark 1495MiB=73.0% | minio 425MiB=55.4% | gold 849MiB=55.3% | simultaneous max 4251MiB (gold run active 4251) | 18 gold-active of 143 samples = 4 distinct gold runs (>= 3) | OOMKilled=0
PASS T5-AC22 root_secret: logs=0 git_files=0; spark_secret: logs=0 git_files=0; @example.com=0 | surnames 0 ×5
SMOKE TEST: ALL PASS     (38 PASS, 0 FAIL)
```
The owner's own `MINIO_ROOT_PASSWORD` is in effect: T5-AC22 `git_files=0`. The build run had FAILed on the placeholder.
This first live run of the new T5-AC21 counter already saw 4 runs: the boot retry, the one-shot, the boot run after the
quiet window, and one scheduled run. So the restart loop did not need to run. §4 forces it.

### 4. `SMOKE_GOLD_RUNS=6 make test` – the T5-AC21 restart loop live (R2-1)
```
$ SMOKE_GOLD_RUNS=6 make test      # 00:53:10 – 01:03:14, rc 0, 38/38 PASS
---- T5-AC21: 3 gold run(s) sampled so far, restarting the idle gold service for one more run
---- T5-AC21: 4 gold run(s) sampled so far, restarting the idle gold service for one more run
---- T5-AC21: 5 gold run(s) sampled so far, restarting the idle gold service for one more run
PASS T5-AC21 spark 1501MiB=73.3% | minio 456MiB=59.3% | gold 900MiB=58.6% | simultaneous max 4373MiB | 27 gold-active of 148 samples = 6 distinct gold runs (>= 6) | OOMKilled=0
gold service log: every `stop requested (SIGTERM)` came AFTER the previous `gold run status=ok` (01:01:55 → 01:02:00,
01:02:25 → 01:02:26, 01:02:46 → 01:02:47); 0 `status=failed` lines from the loop
```
T5-AC7 orders n=1207 0..1206 = end 1207; T5-AC9 375 orders exact; T5-AC11 fact=405; T5-AC12 revenue 26791.65 = PG.

### 5. AC24 – `make test-ac13`, and idempotent re-run of `docker compose up -d`
```
$ make test-ac13          # rc 0
INFO schemas topic=t4test.public.orders … known_ids=6,9 target_version=2 target_id=9
WARNING unmapped column orders.note kept as string          (once)
WARNING quarantine query=changes_orders batch=0 count=1 reasons=magic_byte=1 ; WARNING tombstones … count=1
-- changes:    0 1 NULL string 6 c true | 1 2 NULL string 6 c true | 2 3 x string 9 c true
-- quarantine: 3 magic_byte magic byte 110 != 0
PASS AC13 A=6 B=9
cleanup: t4test topics left=0, t4test subjects left=0, objects left under lake/t5test/=0

$ docker compose up -d    # 00:52:04, rc 0 (second run on existing volumes)
minio-init   exit=0  "bucket lake already exists" … "ok bucket=lake spark_user=spark-lake policy=lake-rw"
connect-init exit=0  "config of shop-postgres-cdc unchanged (GET HTTP 200 …): PUT skipped" … "are RUNNING"
long-running containers: not recreated (StartedAt unchanged), RestartCount 0
```

### 6. Round-1 fix spot checks
```
# interrupted gold run (nit 2 + 3): restart gold → boot run starts → make gold stops the service mid-run
00:52:21.204Z INFO  gold run start started=2026-11-28T00:52:14.216Z sources=silver/customers@35,…
00:52:23.786Z INFO  gold service stop requested (SIGTERM)                       ← `make gold`
00:52:24.040Z ERROR gold run status=failed started=2026-11-28T00:52:14.216Z error=Terminated duration_ms=9824
00:52:24.100Z INFO  gold service stopped
  grep -ciE 'traceback|py4j|exception' (service log since 00:52:13) → 0      ← exactly one failed line, no traceback
one-shot: 00:52:43 gold run status=ok … fact_orders:304 … version=…:5 ; make gold rc 0
service restarted by make gold: 00:53:03 gold run status=ok

$ make -n spark-reset → mc-local stat "local/lake" …; rm --recursive --force local/lake/bronze/ local/lake/silver/ local/lake/gold/ local/lake/_checkpoints/
$ S3_BUCKET=otherbkt make -n spark-reset → local/otherbkt/{bronze,silver,gold,_checkpoints}/
```
Nit 4 (the fact input is cached) is covered by the 83 unit tests and the AC15b idempotence run in §10.

### 7. AC20 – README "Reading data from MinIO", every block run verbatim
```
1 console: http://localhost:9001 → 200; POST /api/v1/login with the root user/password (from `minio` container env) → 204; wrong password → 401
2 make lake-ls → tree local/lake: _checkpoints (5 queries: commits/offsets/sources|state), bronze/{customers,orders,products}/{_delta_log,ingest_date=2026-11-28},
    gold/{agg_daily_sales,agg_order_flow_1m,dim_customer,dim_date,dim_product,fact_orders}/_delta_log, silver/{customers,orders,products}/_delta_log   rc 0
  make lake-ls P=silver/orders/_delta_log → [2026-11-28 00:37:15 UTC] 2.2KiB STANDARD 00000000000000000000.json …
  MC ls local/lake/gold/ → 6 lines "0B <table>/" ; MC du --depth 2 local/lake → 540KiB 1787 objects lake/_checkpoints | 7.2MiB 572 lake/bronze | 848KiB 182 lake/gold | 4.9MiB 797 lake/silver
3 spark-sql (all rc 0): status mix CANCELLED 39 4792.37 | DELIVERED 354 28981.56 | NEW 2 66.69 | PAID 3 82.41
  agg_daily_sales: 20261128 301 66 0.2193 21747.73 | 20251120 8 1 0.1250 363.71 …
  star join: PL Electronics 3501.79 | NL Electronics 2040.10 | …
  DESCRIBE HISTORY silver/orders LIMIT 5: 146 2026-11-28 01:04:53 NULL NULL MERGE {"matchedPredicates":…} …
  VERSION AS OF 0 → 130 (= the first gold run's fact_orders:130 in §1) ; DESCRIBE DETAIL bronze/orders → delta … ["ingest_date"]
4 PySpark heredoc → agg_daily_sales top 3 (same numbers as 3) + history 150/149/148 MERGE ; rc 0
5 deltalake==1.6.6 (host Python 3.15.2) → "version 13", arro3.core.Table with Int32 / Int64 / Decimal128(20, 2), 20261128 375 26492.99 ; rc 0
```
Deviations in block 5 only: the venv was created in the scratchpad instead of `.venv-lake`. The two keys were exported
from `docker compose exec -T spark printenv AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY` instead of `sed … .env`, because
the agent must not read `.env`. The values are the same, since compose sets them from those `.env` keys. The interactive
`pyspark` and `make spark-sql` shells were not opened (they need a TTY). Their non-interactive forms above ran.
The output matches the documented examples in shape. The `make lake-ls` comment was wrong ("2 levels") and is fixed.

### 8. AC14 freshness and AC13 order flow (simulator running, T0 = 01:03:30)
```
AC14 (bronze/silver query at 01:05:50 = T0 + 2 min 20 s, i.e. 40 s earlier than the spec's "wait 3 min"; 139 events are enough for a p95):
  bronze p95(ingest_ts − cdc_source_ts) = 9823 ms over 139 events ; silver p95 = 9819 ms over 45 rows     (≤ 30 000)
  gold schedule (logs --since 20m): service runs every 300 s: 01:02:47 → 01:07:47 → 01:12:47 → 01:17:47, all status=ok, 11–16 s
  gold age right after the 01:07:47 run: DESCRIBE HISTORY gold/fact_orders LIMIT 1 → 13 2026-11-28 01:08:06 WRITE, now 01:08:21 → 15 s
  content lag: silver ⋈ fact anti-join (s.ingest_ts < run start 01:07:47.977, f missing or status differs) → 0
AC13 (01:11:52, LO=01:04:00, T1=now−240 s):
  Spark gold/agg_order_flow_1m and CONSUME | JFLOW, 3 windows:
  1795827840000 15 850.18 12 10 10 7 2 56
  1795827900000 17 921.50 12 10 10 3 3 55
  1795827960000 12 718.14 10 9 11 6 4 52
  → IDENTICAL windows=3 ; whole table: count 30 = count(DISTINCT window_start) 30 (no window twice, no DISTINCT)
```
`DESCRIBE HISTORY` cannot be used as a subquery (the README says so too). The gold age was computed from its first row in
the shell.

### 9. AC16 restarts, then AC7 in a quiet window
```
(a) 01:12:42 docker compose stop spark → 1.74 s, exit=0 oom=false ; "stop requested (SIGTERM), draining 5 queries" → "stopped cleanly" (0.8 s)
    60 s down; start 01:13:45 → (healthy) after 6 s; changes_orders batch 191 → 192 (drained at stop) → 193 input=67 (backlog) → 194; ERROR/Traceback 0
(b) 01:14:26 docker compose restart minio → healthy 01:14:33; +90 s: spark (healthy), gold (healthy), RestartCount spark 0→0, gold 0→0;
    spark WARN/ERROR lines 0, batches 197, 198, 199 continue; next gold run 01:17:47 status=ok (the outage hit no run)
(c) 01:16:11 docker compose restart kafka schema-registry → both healthy 01:16:23; +90 s: all 9 healthy, RestartCount 0 (spark, gold, connect, consumer);
    spark: 17 × WARN NetworkClient … Connection to node 1 (kafka/…:29092) could not be established, ERROR 0; batches 207 → 208 → 209 → 210; connector + task RUNNING
AC7 (simulator stopped 60 s): end offsets customers 195, orders 2117, products 177
    bronze customers 195 195 0 194 | products 177 177 0 176 | orders 2117 2117 0 2116 ; quarantine prefixes 0
```
All three recoveries came from client retries inside the running job; nothing was restarted.

### 10. AC18 reset, `make test` #3, AC15b idempotence
```
01:19:57 make spark-reset → "docker compose stop spark gold" ; "spark-reset: bronze/ silver/ gold/ _checkpoints/ deleted in lake" ; rc 0
  01:20:05 gold run status=skipped reason=missing_source (gold restarted before spark recreated silver)
  01:20:10–11 delta table created ×6 ; 01:20:12 queries started ; batch=0 (no checkpoint → earliest): products 179, customers 197, orders 2137
  01:21:23 gold run status=ok ; MC ls local/lake/_checkpoints/ → the 5 query dirs again ; MC ls local/lake/ → _checkpoints/ bronze/ gold/ silver/ (bucket kept)
$ make test #3            # 01:22:12 – 01:31:04, rc 0, 38/38 PASS (on the rebuilt lake)
PASS T5-AC7 orders n=2572 0..2571 end=2572 (customers 233, products 222), quarantine 0
PASS T5-AC9 silver = PG | o: 701 701 983839 55497.23 1255838981739846089 | CANCELLED=91 DELIVERED=608 NEW=1 PAID=1 | c 60 | p 40
PASS T5-AC11 fact=774 = created, dims 61/41, dim_date 1461, orphans 0 ; PASS T5-AC12 revenue 47567.93 = PG, not purged 701 = PG, purged 73
PASS T5-AC21 spark 1527MiB=74.6% | minio 460MiB=59.9% | gold 876MiB=57.0% | simultaneous max 4430MiB | 3 distinct gold runs | OOMKilled=0
AC15b idempotence (simulator stopped 60 s, two `make gold` in a row, 01:32:30 and 01:33:17, both status=ok, fact_orders:784):
  fact 784 48558.00 63982.82 74 -25010672394 | agg 52 784 166 48558.00 4.5280 | dims 61 41 1461   → run 1 = run 2 IDENTICAL (incl. a row hash sum)
bronze/orders: DESCRIBE → Task 4 column contract (order_id … is_amount_ok, cdc_op, cdc_is_snapshot, cdc_is_delete, cdc_source_ts, …) ; ops c 669 d 74 r 124 u 1771 ;
  DESCRIBE HISTORY operations: 1 CREATE TABLE, 62 WRITE (append only)
```

### 11. Memory and final state
```
Release-long sampler (5 s, 00:29:48–01:31:13, 556 samples) peak MiB / % of own limit:
  spark 1531 / 74.7 %   gold 896 / 58.4 %   kafka 681 / 66.5 %   connect 591 / 57.7 %   minio 467 / 60.8 %
  schema-registry 401 / 52.2 %   postgres 42   simulator 28   consumer 25 / 9.9 %
  one-shots: spark run (spark-sql / test-ac13) 1158   gold run (make gold) 829   SR producer 328
  max simultaneous 5019 MiB (incl. ad-hoc one-shots during AC20/AC14) ; inside make test ≤ 4430 MiB          (≤ 6144)
docker inspect OOMKilled → false for all 11 containers ; RestartCount 0 everywhere
docker compose ps → 9 × (healthy), minio-init / connect-init Exited (0)
```

## Acceptance criteria
| AC | Result | Evidence |
|---|---|---|
| AC1 MinIO pinned, bucket auto | PASS | §1, §3 T5-AC1: minio/mc built from the pinned release + commit ids, init log `ok bucket=lake`, 0 `latest`/bitnami |
| AC2 jars baked, versions match | PASS | image = HEAD (§1). Jar list and 9 checksummed lock lines verified in the build run and review round 1; no Dockerfile/lock change since |
| AC3 ports and console | PASS | §1: `127.0.0.1:9000/9001`, 200/200/200; §7 console login 204 |
| AC4 lake layout | PASS | §3/§4/§10 T5-AC4 (12 Delta tables, 5 checkpoints), §7 `lake-ls` tree |
| AC5 Delta on MinIO, nothing local | PASS | §1: `DESCRIBE DETAIL` delta / `s3a://lake/bronze/orders` / `[ingest_date]`, start line without credentials, `spark_data` 0 |
| AC6 bronze schema = Task 4 contract | PASS | §10 DESCRIBE column list; ops c/d/r/u; T4-AC5/AC6 PASS on the Delta paths (§3) |
| AC7 bronze completeness | PASS | §3, §4, §9, §10: `count = DISTINCT = max−min+1`, `min 0`, `max+1 = E`, quarantine 0 |
| AC8 append-only, op mix = reference | PASS | §10 history = CREATE TABLE + WRITE only (`delta.appendOnly=true`, §1); T4-AC5 op counts = consumer reference |
| AC9 silver = PG | PASS | §3, §4, §10 T5-AC9: counts, exact sum, µs checksum, status mix, null city identical |
| AC10 silver deletes | PASS | T5-AC9 `purged orders left in silver: 0`; customers 60 / products 40 = PG after the AC9 fixture (§3, §10) |
| AC11 gold star schema | PASS | §3, §4, §10: dims = silver + 1, dim_date 1461 20240101–20271231, 0 orphans, 0 unknown-member facts |
| AC12 gold KPIs | PASS | §3, §4, §10: agg = fact, revenue = PG exactly, not purged = PG count, newest day agg = fact |
| AC13 order flow = reference | PASS | §8: 3 windows IDENTICAL to JFLOW, 30 rows = 30 distinct windows (no DISTINCT) |
| AC14 freshness | PASS | §8: bronze p95 9.8 s, silver p95 9.8 s; gold every 300 s; age 15 s after a run (max ≈ 5 min + run time); content-lag anti-join 0 |
| AC15 exactly-once after hard kill | PASS (build run, not re-run) | Build run (agent log 2026-11-27 devops entry): two batches in flight, 0 duplicated txn actions, 0 duplicate offsets, 0 windows twice. Txn-skip path proven by the AC23 unit tests (83 OK, §2). This release did not change `spark/app` streaming code or the smoke test's T5 checks; all bronze dup/gap checks here are 0 |
| AC15b gold run killed midway | PASS | §6: interrupted service run → exactly one `status=failed … error=Terminated` line, no traceback, tables readable, next runs ok; §10 two runs on quiet silver identical. The SIGKILL (`docker kill`) form was proven in the build run and does not depend on the round-1 changes |
| AC16 restarts | PASS | §9 (a) exit 0 in 1.74 s, batch ids continue; (b) MinIO and (c) Kafka/SR: RestartCount 0 (client retries), healthy, then AC7 exact |
| AC17 clean start, no manual step | PASS | §1 timeline; §5 second `up -d`: both inits exit 0 |
| AC18 reset | PASS | §10: spark + gold stopped, 4 prefixes deleted, bucket kept, batch 0 from earliest, then `make test` #3 AC7/AC9/AC11 PASS |
| AC19 compose conventions | PASS | `docker compose config`: minio/gold `unless-stopped`, `platform`, healthcheck, mem_limit 768m/1536m, json-file 10m×3, no container_name, minio only `127.0.0.1:9000/9001`, gold no port, minio-init `on-failure:3` + minio healthy, spark/gold depend on minio + minio-init, no bind mounts, no `version:` |
| AC20 README reading section | PASS | §7: every block ran (deviations: block 5 key source + venv location; interactive shells not opened) |
| AC21 resources | PASS | §3/§4/§10 T5-AC21 (4 / 6 / 3 distinct gold runs), §11 release-long peaks: spark 74.7 %, gold 58.4 %, minio 60.8 %, stack ≤ 5019 MiB, 0 OOM |
| AC22 no secrets / PII in logs | PASS | §3/§4/§10 T5-AC22: root and Spark secrets 0 in logs and git, 0 e-mails, 0 surnames |
| AC23 unit tests | PASS | §2: 83 tests OK in the rebuilt image |
| AC24 schema evolution on Delta | PASS | §5: A=6 ≠ B=9, `note` NULL/NULL/x, 1 `magic_byte`, tombstones=1, 0 leftovers under `lake/t5test/` |
| AC25 `make test` covers Task 5 | PASS | §3, §4, §10: 38/38 ALL PASS three times; `git diff main -- simulator/ connect/ consumer/` → empty |
| AC26 README Known limitations | PASS | section present with the RESET_DATA, spark-reset, gold-lag and 7-day points; its clean-start procedure is the one run in §1 (measured times added) |

## Runbook
All commands run from the repo root and need the `docker` group or `sudo` (README prerequisites).

| What | Command |
|---|---|
| Start / rebuild | `make up`. On a warm cache: all healthy ~37 s, first bronze/silver rows ~58 s, first gold facts ~100 s after `down -v` |
| Full reset (also after `RESET_DATA=true`) | `make clean-start` = `docker compose down -v && docker compose up -d --build` |
| Status | `make ps`; `make gold-logs` (one `gold run status=…` line per run); `make spark-logs` (`progress …` / `silver …` lines) |
| Browse the lake | <http://localhost:9001> (root login from `.env`), `make lake-ls [P=<prefix>]`, `make spark-sql Q='…'` (read-only) |
| Gold now | `make gold` (stops the service, one-shot run, starts it again). If it interrupts a service run, that run logs one `ERROR gold run status=failed … error=Terminated` line. This is harmless: the one-shot rewrites all five tables |
| Tests | `make test` (~9–12 min, stops the simulator for 60 s), `make test-ac13` (scratch topic + `lake/t5test/`, cleans up), `make spark-test` (83 tests, offline) |
| Reset lake + checkpoints | `make spark-reset` (refuses an unknown bucket; rebuilds from `earliest` in ~10 s; loses bronze older than Kafka's 7 days) |
| Planned stop of the stream | `docker compose stop spark` drains and exits 0 in ~2 s |
| MinIO / Kafka restart | `docker compose restart minio` or `… kafka schema-registry`. The job retries; expect `WARN NetworkClient … could not be established` lines for Kafka and no restart |
| Logs | `docker compose logs <svc>` (json-file, 10 MB × 3) |

**Common failures:** `required variable SPARK_S3_ACCESS_KEY is missing` → copy the Task 5 lines of `.env.example` into
`.env`. `gold run status=skipped reason=missing_source` right after a start or reset → expected, the next run (≤ 60 s)
succeeds. T5-AC21 FAIL with `gold boot run … not finished in 270s` → gold is slow or stuck: look at `make gold-logs`, and
raise `SMOKE_GOLD_WAIT_SEC` only if runs legitimately take longer. `T5-AC22 git_files=1` → `.env` still holds a
`.env.example` placeholder secret, so set your own and clean-start. A stale lake after `RESET_DATA=true` → clean start
(README Known limitations).

**Where state lives:** named volumes `mini-data-platform_{pg_data,kafka_data,minio_data}`. All lake tables and all
streaming checkpoints are objects in the `minio_data` volume (bucket `lake`). `down` keeps them, `down -v` removes them,
`make spark-reset` empties `bronze/ silver/ gold/ _checkpoints/`.

## Known limitations / open items
- **AC15 not re-run in the release.** The hard-kill test of the streaming job comes from the build run, which had two
  batches in flight. This release did not change the streaming code. The txn-skip path is unit-tested.
- **README block 5 (`deltalake`)** was run with the keys taken from the container env, not with `sed … .env`, because the
  agent may not read `.env`. The README command itself was not run character for character.
- **Max simultaneous 5019 MiB** over the whole release includes ad-hoc one-shot containers (spark-sql, test-ac13) run in
  parallel with the stack. That is still ≤ 6 GiB. Running several one-shots at once on an 8 GB laptop is the only
  realistic way to approach the limit.
- `make test-ac13` and `make spark-reset` each recreate the lake objects they touch. `spark-reset` loses bronze older
  than Kafka's 7-day retention (documented).
- Task 2 limitations L1/L2 and the empty `console-consumer-*` groups are unchanged (Task 6).
- The release changes (2 scripts, README, `.gitignore`, this report, agent log) are **not committed**.

## Rollback
The release changed only test scripts and docs, so rolling back means `git checkout -- infra/smoke_test.sh
infra/t4_ac13.sh README.md .gitignore` (or not merging the branch). To return the running stack to Task 4 (`main`), run
`docker compose down -v` **on this branch first**, so that compose still knows `minio_data` and removes it. Then run
`git checkout main && docker compose up -d --build`. Task 4 recreates `spark_data` and rebuilds its Parquet output from
Kafka `earliest`. Going back to this branch is a normal clean start (§1): the lake is rebuilt from Kafka.
