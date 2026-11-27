# Task 4 – Release report (stage 5 Release / 6 Operate)

| | |
|---|---|
| Author | `devops-engineer`, 2026-11-27 |
| Branch | `task-4-spark-streaming` at d76e679 (review round 2 = **APPROVE**, 0 blocking) + the uncommitted release changes listed below |
| Scope | new `spark` service (`spark/`: Dockerfile with 5 checksummed jars, conf, job `app/`, tests), named volume `spark_data`, Makefile targets `spark-logs`/`spark-test`/`spark-sql`/`spark-reset`/`test-ac13`, Task 4 section of `make test`, `infra/t4_ac13.sh`; all Task 1–3 services in the same stack |
| Verdict | **PASS**. The clean start needs no manual steps, `make test` is ALL PASS twice (on the clean stack and again after AC20), `make test-ac13` and `make spark-test` pass, and AC1–AC23 all pass with the spec's commands. No open finding. Two operational notes are listed under "Known limitations" |
| Stack state at handover | **RUNNING in normal mode**. All 7 long-running services are healthy, connector + task `RUNNING`, `spark` healthy and rebuilt from `earliest` by the AC21 reset at 11:29Z. One key generation (no `RESET_DATA` in this release) |

## Environment
| Item | Value |
|---|---|
| Host | Fedora Linux 45, kernel 7.3.4-300.fc45.x86_64, SELinux enforcing, Docker CE without SELinux support (Task 1 release R2.7) |
| Docker | Engine 29.10.1, Compose v5.8.0; user in the `docker` group (no `sudo`) |
| Images | `postgres:16.16-trixie`, `apache/kafka:3.7.2`, `confluentinc/cp-schema-registry:7.7.13`, `curlimages/curl:8.23.0`; local builds `mini-data-platform-{connect,simulator,consumer,spark}`. The spark image is `FROM spark:3.5.9-scala2.12-java17-python3-ubuntu` + `spark-sql-kafka-0-10_2.12-3.5.9`, `spark-token-provider-kafka-0-10_2.12-3.5.9`, `spark-avro_2.12-3.5.9`, `kafka-clients-3.4.1`, `commons-pool2-2.11.1` |
| Config | the owner's repo `.env`, loaded only by compose; the agent did not read it |

Helpers: the spec's `SQL`, `P`, `JFLOW` (docs/specs/task-4.md §5), `KCLI`, `CONSUME`, `JSTAT`, `JGEN_START`
(docs/specs/task-3.md §5) and `PSQL` (docs/specs/task-2.md), copied verbatim into a scratch file and sourced. One
deviation: the AC7 status-mix expression uses `collect_set` instead of `collect_list`. With `collect_list` each
`status=n` appears once per row; that form was run once (§5) and deduplicated by hand. Times are UTC.
A `docker stats` sampler ran every 5 s for the whole release (10:02–11:33, 3697 rows).

## Changes made in this release (devops-owned files only)
| File | Change | Why |
|---|---|---|
| `README.md` | Task 4 ticked with a link to this report; measured clean-start times for Task 4; runbook bullet: after `docker compose kill spark` Docker does not restart the container, use `docker compose start spark` | what the run showed (§1, §7) |

No compose, Dockerfile, Makefile or code change was needed.

## Commands run and key output (trimmed)

### 1. Clean start (AC15, AC1, AC2, AC16, AC18)
```
$ docker compose down -v && docker compose up -d --build              # 10:05:36
 Volume mini-data-platform_{spark_data,pg_data,kafka_data} Removed, Network ... Removed
up returned after 29 s
(per-second poll of docker compose ps -a)
  all 7 long-running services (healthy) at +29 s (spark healthy through its start-up heartbeat)
  connect-init Exited (0) at +33 s
$ docker compose logs --no-log-prefix connect-init
10:06:05Z cdc-ctl: registered shop-postgres-cdc: HTTP 201 (created)
10:06:05Z cdc-ctl: restart (onlyFailed) accepted: HTTP 202
10:06:08Z cdc-ctl: connector shop-postgres-cdc and its task(s) are RUNNING
$ docker compose logs --no-log-prefix spark
10:05:59.699Z INFO start spark=3.5.9 topics=shop.public.customers,shop.public.products,shop.public.orders lake_root=/data/lake checkpoint_root=/data/checkpoints format=parquet trigger=processingTime:10s starting_offsets=earliest
10:05:59.714Z WARNING waiting for schema registry subject shop.public.customers-value (0 s)
10:06:09.727Z INFO schemas topic=shop.public.customers subject=shop.public.customers-value known_ids=2 target_version=1 target_id=2
   (products id 4, orders id 6)
10:06:13.538Z INFO queries started: changes_customers,changes_products,changes_orders,order_flow_1m,order_flow_1m_console
10:06:17.289Z INFO progress query=changes_customers batch=0 input=60 written=60 quarantined=0 tombstones=0 duration_ms=3145
10:06:17.588Z INFO progress query=changes_products batch=0 input=40 written=40 ...
10:06:18.037Z INFO progress query=changes_orders batch=0 input=130 written=130 quarantined=0 tombstones=0 duration_ms=3893
```
Spark started **before** the subjects existed (one expected WARNING) and found them without a restart. The first
change rows were written **42 s after `down -v`**, with nothing typed by hand and no download at container start (jars
are baked). The connect-init `restart (onlyFailed)` line is the script's normal flow (a no-op on a fresh connector).
```
AC15 SQL "SELECT count(*), count_if(cdc_op='r') FROM $(P changes/orders)"  → 146  123   (≥ snapshot count)
AC1  docker compose config --images → ... mini-data-platform-spark ...; grep -ciE 'latest|bitnami' → 0
     grep -E '^FROM' spark/Dockerfile → FROM curlimages/curl:8.23.0 AS fetch / FROM spark:3.5.9-scala2.12-java17-python3-ubuntu
     compose run ... ls /opt/spark/jars → commons-pool2-2.11.1.jar kafka-clients-3.4.1.jar spark-avro_2.12-3.5.9.jar
          spark-core_2.12-3.5.9.jar spark-sql-kafka-0-10_2.12-3.5.9.jar spark-token-provider-kafka-0-10_2.12-3.5.9.jar
AC2  docker compose port spark 4040 → 127.0.0.1:4040
     curl -s localhost:4040/api/v1/applications → [ { "name" : "mini-data-platform-cdc-stream", "appSparkVersion" : "3.5.9", "completed" : false ... } ]
     curl -s -o /dev/null -w '%{http_code}' localhost:8081/subjects → 200
AC16 docker compose run --rm --no-deps -T -e KAFKA_BOOTSTRAP_SERVERS= spark
     → 10:06:42.861Z ERROR config error: KAFKA_BOOTSTRAP_SERVERS is required but not set ; rc=2
     git grep -nE 'kafka:29092|localhost:9092|schema-registry:8081|/data/lake' -- 'spark/app/*.py' → nothing
AC18 (docker compose config --format json, spark) restart=unless-stopped networks=[platform] container_name=None
     depends_on={kafka: service_healthy, schema-registry: service_healthy} healthcheck=[CMD python3 /opt/spark-app/app/healthcheck.py] 15s/2m
     volumes=[(volume, spark_data, /data)] (no bind mount) ports=[(127.0.0.1, 4040, 4040)] stop_grace_period=1m mem_limit=2 GiB
     docker inspect LogConfig → {"Type":"json-file","Config":{"max-file":"3","max-size":"10m"}}
```

### 2. `make test` on the clean stack (AC19; contains T4-AC3/4/5/6/8/10/17)
```
$ make test                       # 10:07:29 – 10:16:58, exit 0
PASS AC2 … AC10, AC22 ×3, AC11 latency_p95_ms=479, LIVE                   (Task 2 lines unchanged)
PASS T3-AC2 … T3-AC8, T3-AC11 latency_p95_ms=583, T3-AC20 SR peak 367MiB = 47.8%   (Task 3 lines unchanged)
---- Task 4 checks (Spark Structured Streaming)
PASS T4-AC3 spark (healthy) since 2026-11-27T10:05:59Z progress lines: changes_customers:34 changes_orders:60 changes_products:30 order_flow_1m:59 order_flow_1m_console:59 | ERROR/Traceback/StreamingQueryException: 0
PASS T4-AC4 0 gaps, 0 duplicates, 0 quarantined: customers:n=108,offsets=0..107 products:n=87,offsets=0..86 orders:n=677,offsets=0..676
PASS T4-AC5 op counts = consumer reference, cdc_is_snapshot only on r | customers: c=1 d=1 r=60 u=37 | products: c=1 d=1 r=40 u=34 | orders: c=104 d=12 r=123 u=322
PASS T4-AC6 orders: decimal(10,2) decimal(10,2) timestamp timestamp int boolean timestamp | products: decimal(10,3) timestamp | NOT NULL violations 0/0 | current-state city IS NULL: spark=3 pg=3..3
PASS T4-AC8 transitions: NEW->CANCELLED=19 NEW->PAID=126 PAID->CANCELLED=11 PAID->SHIPPED=121 SHIPPED->DELIVERED=126 | is_amount_ok=false: 0 | purge not CANCELLED: 0
PASS T4-AC10 p95 commit -> change row = 10466 ms (<= 30000) over 480 orders events since T0
PASS T4-AC17 spark peak 1270MiB = 62.0% of mem_limit 2048MiB (< 90%) | stack peak 2864MiB over 7 services (<= 6144) | OOMKilled=0
SMOKE TEST: ALL PASS              (30 PASS lines, 0 FAIL)
```

### 3. AC13 – `make test-ac13` (scratch topic `t4test.public.orders`) and AC14 – `make spark-test`
```
$ make test-ac13                                              → rc=0
INFO schemas topic=t4test.public.orders subject=t4test.public.orders-value known_ids=6,9 target_version=2 target_id=9
WARNING unmapped column orders.note kept as string           (exactly once)
WARNING quarantine query=changes_orders batch=0 count=1 reasons=magic_byte=1
WARNING tombstones query=changes_orders batch=0 count=1
INFO progress query=changes_orders batch=0 input=5 written=3 quarantined=1 tombstones=1 duration_ms=3936
INFO availableNow run finished, all queries terminated / INFO stopped cleanly
-- changes:   0 1 NULL string 6 c true | 1 2 NULL string 6 c true | 2 3 x string 9 c true
-- quarantine: 3 magic_byte magic byte 110 != 0
PASS AC13 A=6 B=9
cleanup: t4test topics left=0, t4test subjects left=0, /data/t4test exists=no
$ make spark-test                                             → rc=0, "Ran 29 tests in 29.400s / OK"
```
A = 6 because v1 is a byte-exact copy of the live `shop.public.orders-value` schema, so SR reuses its id. A ≠ B as
required.

### 4. AC22 – no PII in the Spark log
```
docker compose logs spark | grep -c '@example.com' → 0         (log: 1704 lines)
5 real last names  (Bakker, Becker, Bernard, Bianchi, Cerny)  → 0 each   (grep -cwF)
5 real first names (Adam, Agnieszka, Alessandro, Anna, Bartosz) → 0 each   (extra check)
```

### 5. AC4–AC7 in one stopped-simulator window (10:18–10:20)
```
end offsets: customers 115, orders 741, products 92
changes:     customers 115 115 0 114 | orders 741 741 0 740 | products 92 92 0 91      (count = DISTINCT = max-min+1, min 0, max+1 = E)
rows vs SELECT DISTINCT *: 115/115, 741/741, 92/92;  quarantine paths: none (= 0)
CONSUME → rc=0 summary consumed=948 errors=0; JSTAT gaps=0 dups=0 on all 3 topics
AC5 Spark op counts = JSTAT: customers c1 d1 r60 u53 | orders c154 d16 r123 u448 | products c1 d1 r40 u50; snapshot_flag_mismatch 0
AC6 decimal(10,2) decimal(10,2) timestamp timestamp int boolean timestamp | decimal(10,3) timestamp | NULL violations 0 | city IS NULL: spark 3 = pg 3
AC7 (S = JGEN_START = 0)
    Spark   orders 261 21856.03 465665463405769722 CANCELLED=26|DELIVERED=232|NEW=2|PAID=1 | customers 60 | products 40
    PG      orders|261|21856.03|465665463405769722 ; CANCELLED=26|DELIVERED=232|NEW=2|PAID=1 ; customers|60 ; products|40
```
Exact decimal sum and the µs timestamp checksum are identical, so variable-fraction timestamps were parsed correctly.
AC8 in spec form (10:20): only `NEW->CANCELLED 22`, `NEW->PAID 145`, `PAID->CANCELLED 13`, `PAID->SHIPPED 139`,
`SHIPPED->DELIVERED 144`, no NULL row, all `min(status_dwell_sec)` ≥ 0.998; `is_amount_ok = false` 0; purge not
CANCELLED 0. AC10 in spec form (T0 10:20:45, +3 min): **p95 9496 ms**, count 157.

### 6. AC9 – closed windows = JFLOW reference (`T1 = now − 240 s`, spec addendum)
```
T0=1795774827600 (10:20:27), run at 10:29:02, windows 10:21–10:25:
1795774860000 17 1883.1 10 9 9 6 0 51        (Spark and JFLOW lines identical, 4 windows)
1795774920000 13 940.05 13 11 11 4 1 53
1795774980000 14 1548.07 11 11 12 2 2 52
1795775040000 14 1149.69 13 10 10 4 2 53
AC9 base3: IDENTICAL, windows=4; windows written more than once (raw, no DISTINCT): 0
```
A run exactly 6 min after T0 gave only 1 closed window, because `now − 240 s` closes 1 min less than the spec's 180 s. The check was repeated
later with the same T0 (above). The one window it did compare was identical.

### 7. AC11 graceful restart, AC12 hard kill (each followed by AC4 and AC9)
```
AC11  last before stop: progress query=changes_orders batch=133 ...
      docker compose stop spark → 1.46 s, ExitCode=0, OOMKilled=false
      10:30:28.814Z INFO stop requested (SIGTERM), draining 5 queries
      10:30:28.824Z INFO stopped cleanly
      'forcing exit' lines: 0                         (reviewer release note: the 50 s timer did not fire)
      (60 s down, simulator running) start 10:31:29Z
      10:31:38.001Z INFO progress query=changes_orders batch=134 input=63 written=63 ...     (backlog, ids continue)
      AC4: customers 160/160 0..159, orders 1389/1389 0..1388, products 150/150 0..149 = end offsets; DISTINCT * equal; quarantine none
      AC9 over the downtime (windows 10:30, 10:31, 10:32): IDENTICAL, windows=3, none written twice
AC12  docker compose kill -s KILL spark at 10:39:31Z → exited, exit=137
      not restarted by the policy within 30 s (Docker treats `kill` as a manual stop) → docker compose start spark
      RestartCount 0 → 0; first batches after start: changes_customers 88, changes_products 96, changes_orders 175 (input 32), order_flow_1m 176/177
      AC4: customers 186/186 0..185, orders 1760/1760 0..1759, products 182/182 0..181 = end offsets; DISTINCT * equal
      duplicate offsets per table: none   (the kill hit between triggers, so no batch was in flight; at-least-once bound not exercised)
      AC9 with SELECT DISTINCT (windows 10:39–10:42): IDENTICAL, windows=4; raw duplicates 0
```

### 8. AC20 – `docker compose restart kafka schema-registry`, then `make test` again
```
11:19:57 restart; both (healthy) at 11:20:09; +90 s
spark Up 41 minutes (healthy); RestartCount 0 → 0; StartedAt unchanged (10:40:04)
spark log during the restart: 4 × WARN NetworkClient: [AdminClient ...] Connection to node 1 (kafka/172.18.0.2:29092) could not be established
ERROR/Traceback/StreamingQueryException: 0
progress query=changes_orders batch=213 (11:20:02) → 214 (11:20:10) → 215 … (no gap in batch ids, no failed batch)
AC4: customers 204/204 0..203, orders 2112/2112 0..2111, products 207/207 0..206 = end offsets; quarantine none
$ make test                      # 11:23:16 – 11:29:22, exit 0
PASS T4-AC3 spark (healthy) since 2026-11-27T10:40:04Z ... ERROR/Traceback/StreamingQueryException: 0   (N2: counts only since StartedAt)
PASS T4-AC4 ... orders:n=2431,offsets=0..2430 ... ; PASS T4-AC5/6/8; PASS T4-AC10 p95 9685 ms over 318 events
PASS T4-AC17 spark peak 1340MiB = 65.5% of mem_limit 2048MiB (< 90%) | stack peak 2999MiB over 7 services | OOMKilled=0
SMOKE TEST: ALL PASS             (30 PASS lines)
```
**Recovered by Kafka client retries** inside the running queries, not by a job restart.

### 9. AC21 – `make spark-reset`, then AC4 + AC7
```
11:29:33 make spark-reset → stop spark; run ... rm -rf /data/lake /data/checkpoints /data/t4test; up -d spark; rc=0
11:29:40.909Z INFO queries started: changes_customers,changes_products,changes_orders,order_flow_1m,order_flow_1m_console
11:29:44 progress query=changes_products batch=0 input=231 / changes_customers batch=0 input=232
11:29:45 progress query=changes_orders batch=0 input=2460 written=2460   (batch 0 = no checkpoint, read from earliest)
11:29:51 progress query=order_flow_1m batch=0 input=2460 windows=0
window 11:31–11:33:
AC4  customers 239/239 0..238, orders 2569/2569 0..2568, products 240/240 0..239 = end offsets; DISTINCT * equal; quarantine none
AC5  op counts = JSTAT (orders c643 d77 r123 u1726, …); snapshot_flag_mismatch 0; AC6 city IS NULL spark 2 = pg 2
AC7  Spark orders 689 65067.84 1234257964695407230 CANCELLED=79|DELIVERED=609|NEW=1 | customers 60 | products 40
     PG    orders|689|65067.84|1234257964695407230 ; CANCELLED=79|DELIVERED=609|NEW=1 ; customers|60 ; products|40
```

### 10. AC23, AC17 and final state (11:34)
```
git diff main -- simulator/ connect/ consumer/ | wc -l → 0
KCLI kafka-consumer-groups.sh --list → shop-cdc-printer + 6 × console-consumer-NNNNN (state Empty, no committed offsets;
     from the Task 2 smoke checks' kafka-avro-console-consumer with enable.auto.commit=false); no spark-kafka-source-* group
shop-cdc-printer: orders 2457/2459 LAG 2, products 231/231, customers 232/232
AC3 (spec form, whole spark log since the reset): changes_customers 136, changes_orders 278, changes_products 145,
     order_flow_1m 277, order_flow_1m_console 276; ERROR/Traceback/StreamingQueryException 0
docker compose ps → 7 × (healthy), connect-init Exited (0); OOMKilled=false and RestartCount 0 for all 8 containers
Release-long sampler (5 s, 10:02–11:33) peak MiB / % of limit:
  spark 1340 / 65.5 %   kafka 722 / 70.5 %   connect 630 / 61.5 %   schema-registry 391 / 50.9 %
  consumer 32 / 12.4 %  postgres 55   simulator 29
  sum of per-container peaks 3199 MiB, max simultaneous 3027 MiB  (≤ 6144)
```
**AC17 against the 90 % gate (ADR 0004 A3):** spark peaks were 62.0 % (`make test` #1), 65.5 % (`make test` #2) and
65.5 % over the whole release. That includes the clean start, two full reprocessings from `earliest` (clean start, AC21
reset) and the AC12 hard kill. The margin to the gate is ≈ 25 points (≈ 500 MiB).

## Acceptance criteria
| AC | Result | Evidence |
|---|---|---|
| AC1 healthy, pinned | PASS | §1: all healthy, no `latest`/bitnami, `FROM spark:3.5.9-…python3…`, sql-kafka/avro/token-provider 3.5.9 = image, kafka-clients 3.4.1 (ADR) |
| AC2 UI, not on 8081 | PASS | §1: `127.0.0.1:4040`, one app `mini-data-platform-cdc-stream`, 8081 → 200 |
| AC3 all queries running | PASS | §2 T4-AC3, §10: all 5 queries > 0 progress lines, 0 ERROR |
| AC4 completeness | PASS | §5, §7, §8, §9: every run 0 gaps, 0 duplicates, `min 0`, `max+1 = E`, quarantine 0 |
| AC5 op distribution | PASS | §5, §9: per table equal to JSTAT, `cdc_is_snapshot` only on `r` |
| AC6 types and nulls | PASS | §5: exact types, 0 NULL violations, `city IS NULL` Spark = PG |
| AC7 reconciliation | PASS | §5 and §9 (after reset): counts, exact `sum(total_amount)`, µs checksum and status mix identical to PG |
| AC8 enrichment | PASS | §5: 5 lifecycle transitions only, dwell ≥ 0, `is_amount_ok=false` 0, purge not CANCELLED 0 |
| AC9 aggregation | PASS | §6 (4 windows), §7 (over downtime 3, after kill 4 with DISTINCT): identical to JFLOW, no window twice |
| AC10 freshness | PASS | §5: p95 9496 ms over 157 events (T4-AC10: 10466 / 9685 ms) |
| AC11 graceful restart | PASS | §7: 1.46 s, ExitCode 0, no `forcing exit`, batch ids continue (133 → 134, backlog 63), 0 gaps/0 dups, AC9 identical |
| AC12 hard crash | PASS | §7: 0 gaps on every table, 0 duplicates (no batch in flight), AC9 DISTINCT identical, no window twice even raw |
| AC13 schema evolution / bad messages | PASS | §3: A=6 ≠ B=9, note NULL/NULL/x string, `magic_byte` row, one unmapped-column WARNING, `tombstones=1`, 0 leftovers |
| AC14 unit tests | PASS | §3: 29 tests OK |
| AC15 clean start | PASS | §1: no manual step, spark waited for the subjects and started without a restart, rows 42 s after `down -v`, 146 ≥ 123 snapshot rows |
| AC16 env only, fail fast | PASS | §1: rc 2, one line naming `KAFKA_BOOTSTRAP_SERVERS`; no addresses/paths in `spark/app/*.py` |
| AC17 resources | PASS | §2, §8, §10: spark ≤ 65.5 % of 2 GiB (< 90 %), stack ≤ 3.2 GiB (≤ 6 GiB), no OOMKilled |
| AC18 compose conventions | PASS | §1: unless-stopped, `platform`, healthcheck, depends_on healthy, named volume, no container_name, only `127.0.0.1:4040`, json-file 10m × 3 |
| AC19 `make test` covers Task 4 | PASS | §2, §8: Task 2/3 lines unchanged and PASS, T4-AC3/4/5/6/8/10/17 PASS, ALL PASS, exit 0 (twice) |
| AC20 Kafka + SR restart | PASS | §8: healthy, RestartCount 0 (client retries), 0 gaps, 0 quarantine, then `make test` ALL PASS |
| AC21 reset | PASS | §9: all 5 queries restarted at batch 0 from earliest, AC4 + AC7 pass on the rebuilt output |
| AC22 no PII in logs | PASS | §4: 0 e-mails, 0 surname / first-name hits |
| AC23 Tasks 1–3 unaffected | PASS | §2/§8 Task 2/3 lines PASS, §10 empty diff, `shop-cdc-printer` intact, no Spark group |

## Runbook
All commands run from the repo root and need the `docker` group or `sudo` (README prerequisites). Details: README
"Process the stream with Spark (Task 4)".

| What | Command |
|---|---|
| Start / rebuild | `make up`. On a warm cache everything is healthy in ~30 s, the connector RUNNING at ~33 s, the first Spark change rows at ~42 s after `down -v`. The first build pulls the Spark image (~1.9 GB) and 5 jars |
| Status | `make ps` (spark `(healthy)` = every query reported progress within 60 s); Spark UI <http://localhost:4040> → Structured Streaming |
| Watch | `make spark-logs`: `progress query=<name> batch=<n> input=… written=… quarantined=… tombstones=…`, console order flow |
| Query the output | `make spark-sql Q='SELECT … FROM parquet.`/data/lake/changes/orders`'` (one-shot container, never `exec` into the job) |
| Tests | `make test` (all tasks, ~6–10 min), `make test-ac13` (scratch topic, cleans up), `make spark-test` (offline, 29 tests) |
| Reset Spark outputs + checkpoints | `make spark-reset` (all queries together; rebuilds from `earliest`, ~10 s for 3 000 messages) |
| Planned stop | `docker compose stop spark` drains and exits 0 in ~1.5 s (no duplicates) |
| After `docker compose kill spark` / `docker kill` | Docker counts it as a manual stop and does **not** restart it: `docker compose start spark`. A crash inside the container (JVM OOM, exit 1/2) **is** restarted by `unless-stopped` |
| Restart Kafka / SR | `docker compose restart kafka schema-registry`: the job logs a few `WARN NetworkClient … could not be established` lines and continues (no restart) |
| Logs | `docker compose logs spark` (json-file, rotated at 10 MB × 3) |

**Common failures** (also in the README): `failOnDataLoss` restart loop after Kafka was wiped but the checkpoints were
kept, or after > 7 days down → `make spark-reset`. `ERROR new schema id … restarting` → expected once per schema
evolution. `WARNING quarantine …` → see `quarantine/<table>`. Exit 2 → bad `SPARK_*` setting in `.env`.
`[PATH_NOT_FOUND]` on `quarantine/<table>` → nothing was quarantined yet.

**Where state lives:** outputs `/data/lake` and checkpoints `/data/checkpoints` on the named volume
`mini-data-platform_spark_data`. Both are kept by `down` and removed together by `down -v` or emptied by `make spark-reset`.
Spark keeps no state in Kafka (no committed group) or in Schema Registry.

## Known limitations / open items
- **AC12 bound not exercised:** the hard kill landed between triggers (batches take ~0.4–1.5 s every 10 s), so this run
  produced 0 duplicates. The documented at-least-once bound (≤ one byte-identical batch per query, ADR 0004 §5) remains
  the contract. Readers use `SELECT DISTINCT`; Task 5 (Delta `txnVersion`) closes it.
- **`docker compose kill` is not auto-restarted** (Docker semantics: a manual stop). The spec allows `start`; the
  runbook says so. Real in-container crashes are covered by the restart policy.
- **AC9 timing:** with `T1 = now − 240 s` (spec addendum N-A1), the spec's "wait 6 min" gives only 1 closed window;
  wait ≥ 8 min after T0 for ≥ 2 windows. Results were identical in every run.
- **Empty `console-consumer-NNNNN` groups** (6) from the Task 2 smoke checks stay in `kafka-consumer-groups.sh --list`
  until the broker expires them. They hold no offsets, so this is harmless. It predates Task 4 (same command on `main`). A
  candidate for Task 6 tidying (e.g. a fixed `--group` that is deleted afterwards).
- Spark logs one `WARN SparkStringUtils: Truncated the string representation of a plan` per start and 3 × `WARN
  AdminClientConfig: These configurations … were supplied but are not used yet` (Spark's Kafka source). Both are harmless.
- Carried to Task 5: Delta + MinIO (`s3a://lake`), idempotent writes, compaction; the Task 5 jars are pinned in ADR 0004 §1.
- Task 2 limitations L1/L2 (Postgres stop vs walsender, `make cdc-restart` after a Postgres stop) are unchanged (Task 6).
- The release changes (README, this report, agent log) are **not committed**.
