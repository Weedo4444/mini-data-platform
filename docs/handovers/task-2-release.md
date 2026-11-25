# Task 2 – Release report (stage 5 Release / 6 Operate)

| | |
|---|---|
| Author | `devops-engineer`, 2026-11-25 |
| Branch | `task-2-debezium-cdc` at e77891e (build 7e95343, review fixes 25f07bf, re-review round 2 = **APPROVE**, 0 blocking) + the uncommitted release changes listed under "Changes made in this release" |
| Scope | `kafka`, `schema-registry`, `connect`, `connect-init` (+ the Task 1 `postgres`, `simulator`) from `docker-compose.yml` |
| Verdict | **PASS** – clean start with no manual steps, `make test` ALL PASS on the clean stack, and every AC from AC1 to AC23 passed when run as the spec defines it. **One open finding to route before merge (F1, owner data-engineer / analyst):** after the restart tests the smoke test's AC11 reports a false FAIL, because its latency p95 is computed over the whole topic and so includes the backlog of my intentional outages. Capture latency itself is fine (p95 480 ms). |
| Stack state at handover | **RUNNING in normal mode** (`RESET_DATA=false`), connector + task `RUNNING`. Data = the second key generation (a `RESET_DATA` reload at 17:02:40 UTC during AC16) |

## Environment
| Item | Value |
|---|---|
| Host | Fedora Linux 45, kernel 7.3.4-300.fc45.x86_64, 31 GB RAM (~20 GB available), SELinux enforcing, Docker CE without SELinux support (see Task 1 release R2.7) |
| Docker | Engine 29.10.0, Compose v5.8.0; user in the `docker` group (no `sudo`) |
| Images | `postgres:16.16-trixie`, `apache/kafka:3.7.2`, `confluentinc/cp-schema-registry:7.7.13`, `curlimages/curl:8.23.0`, local builds `mini-data-platform-connect` (FROM `quay.io/debezium/connect:2.7.4.Final` + 31 checksummed Confluent 7.7.13 jars) and `mini-data-platform-simulator` |
| Config | the owner's repo `.env`, loaded only by compose; the agent did not read it |

Helpers used below are the spec's `PSQL`, `AVRO`, `CDCSTAT`, `GEN_START` and `REPLAY` (docs/specs/task-2.md, "Assumptions
for the commands"), sourced from a scratch file and copied verbatim. Times are UTC.

## Changes made in this release (devops-owned files only)
| File | Change | Why |
|---|---|---|
| `docker-compose.yml` (connect) | `tmpfs: /kafka/config:uid=1001,gid=1001,mode=0755,size=16m` | Review nit 4. The image declares `/kafka/config` as a VOLUME, and the entrypoint only appends or replaces `CONNECT_*` keys, so a removed variable used to survive a recreate. On an empty tmpfs the entrypoint copies `config.orig` and re-applies the env on every start, so the worker config always equals compose. Connect state lives in `_connect-*`, so nothing is lost |
| `connect/Dockerfile` | `RUN cp /kafka/config/log4j.properties /kafka/config.orig/log4j.properties` | `config.orig` only had Kafka's default log4j file (different layout, no `dbz` context). Without this line the tmpfs would have changed the log format silently. Verified: `log4j.properties` = 850 B (Debezium's), log lines still show `Postgres\|shop\|snapshot` |
| `docker-compose.yml` (kafka) | healthcheck `interval: 30s`, `start_interval: 5s`, `start_period: 60s`, `retries: 4` (was 10 s / 30 s / 12) | Review nit 5. Each probe starts a JVM. Probing is fast while starting (dependants were still up in 28 s) and 3× cheaper afterwards. Unhealthy after about 2 min of failures (before: 2 min) |
| `README.md` | Task 2 ticked, measured start time, tmpfs note replacing `--renew-anon-volumes`, 2 new common failures (FAILED after a Postgres *stop*; slow Postgres stop), RESET_DATA procedure + measured two-generation effect | what the run showed |

Nit 3 (the local build tag `mini-data-platform-connect:latest`) was left as is, as agreed. AC1 explicitly allows the
locally built custom image.

## Commands run and key output (trimmed)

### 1. Clean start (AC17, AC1)
```
$ docker compose down -v && docker compose up -d --build               # 16:33:22
 Volume mini-data-platform_kafka_data Removed / Volume mini-data-platform_pg_data Removed / Network ... Removed
 Container mini-data-platform-kafka-1 Healthy → schema-registry-1 Healthy → postgres-1 Healthy → simulator-1 Healthy
 → connect-1 Healthy → connect-init-1 Started
up returned after 28 s ; connect-init exited 0 after 33 s
$ docker compose logs --no-log-prefix connect-init
2026-11-25T16:33:51Z cdc-ctl: registered shop-postgres-cdc: HTTP 201 (created)
2026-11-25T16:33:51Z cdc-ctl: restart (onlyFailed) accepted: HTTP 202
2026-11-25T16:33:54Z cdc-ctl: connector shop-postgres-cdc and its task(s) are RUNNING
$ docker compose ps -a
connect-1          Up 10 seconds (healthy)   127.0.0.1:8083->8083/tcp
connect-init-1     Exited (0) 1 second ago
kafka-1            Up 23 seconds (healthy)   127.0.0.1:9092->9092/tcp
postgres-1         Up 23 seconds (healthy)   127.0.0.1:5432->5432/tcp
schema-registry-1  Up 16 seconds (healthy)   127.0.0.1:8081->8081/tcp
simulator-1        Up 12 seconds (healthy)
$ docker compose config --images
mini-data-platform-connect | curlimages/curl:8.23.0 | postgres:16.16-trixie | mini-data-platform-simulator |
apache/kafka:3.7.2 | confluentinc/cp-schema-registry:7.7.13          ← no :latest pull, no bitnami
```
**Time to healthy:** every service healthy and the connector `RUNNING` **32 s** after `down -v` started (warm build cache;
only the new `RUN cp` layer was rebuilt). Nothing was typed by hand between `up` and the checks.

**Memory** (`docker stats`, MiB used / limit):

| Service | right after start | after ~40 min, idle | during `make test` |
|---|---|---|---|
| kafka | 296 / 1024 | 621 / 1024 | 622 / 1024 |
| connect | 544 / 1024 | 520 / 1024 | 540 / 1024 |
| schema-registry | 310 / 768 | – | **682 / 768** (SR + `kafka-avro-console-consumer` JVMs exec'd in the same container) |
| postgres / simulator | 35 / 23 | 31 / 23 | 31 / 23 |

No container was `OOMKilled` (`docker inspect -f '{{.State.OOMKilled}}'` = false for all) and none restarted.

tmpfs check:
```
$ docker compose exec connect sh -c 'mount | grep /kafka/config; grep ^config.providers= /kafka/config/connect-distributed.properties'
tmpfs on /kafka/config type tmpfs (rw,nosuid,nodev,noexec,relatime,seclabel,size=16384k,mode=755,uid=1001,gid=1001,inode64)
config.providers=env
$ docker compose logs connect | grep -c ' ERROR '      → 0 (after the clean start)
```

### 2. AC3 / AC19 / AC4 / AC5 from the host (review nit 6)
```
$ curl -s 'localhost:8083/connectors?expand=status' | grep -o '"state":"[A-Z]*"'
"state":"RUNNING"
"state":"RUNNING"
$ curl -s localhost:8083/connectors                      → ["shop-postgres-cdc"]
$ curl -s localhost:8083/connectors/shop-postgres-cdc/config | grep -o '"[a-z.]*converter":"[^"]*"'
"value.converter":"io.confluent.connect.avro.AvroConverter"
"key.converter":"io.confluent.connect.avro.AvroConverter"
$ curl -s .../config | grep -o '"database.password":"[^"]*"'   → "database.password":"${env:POSTGRES_PASSWORD}"
$ echo "SELECT slot_name, plugin, active FROM pg_replication_slots" | PSQL   → shop_cdc_slot|pgoutput|t
$ docker run --rm --network host apache/kafka:3.7.2 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
__consumer_offsets  __debezium-heartbeat.shop  _connect-configs  _connect-offsets  _connect-status  _schemas
shop.public.customers  shop.public.orders  shop.public.products          ← identical to `make topics` (kafka:29092)
$ curl -s localhost:8081/subjects
["__debezium-heartbeat.shop-key","__debezium-heartbeat.shop-value","shop.public.customers-key","shop.public.customers-value",
 "shop.public.orders-key","shop.public.orders-value","shop.public.products-key","shop.public.products-value"]
$ curl -s localhost:8081/config                          → {"compatibilityLevel":"BACKWARD"}
```

**Clean-start snapshot counts (review nit 7):**
```
$ for t in customers products orders; do echo "$t: $(AVRO shop.public.$t 20 | CDCSTAT)"; done      # ~1 min after start
customers: {'r': 60, 'u': 2} ...
products:  {'r': 40, 'u': 6} ...
orders:    {'c': 22, 'd': 2, 'r': 121, 'u': 53} before_null_on_u_d=0 d_not_cancelled=0 latency_p95_ms=470
```
Orders `r` = **121**: 120 seed rows plus orders the simulator inserted in the ~7 s between the seed load (16:33:44) and
the snapshot (16:33:51). Suggested AC7 wording for the analyst: "`r` = rows of `orders` at snapshot time (≈120 on a clean
start)".

### 3. `make test` on the clean stack (AC21, and AC2, AC6–AC11, AC22 inside it)
```
$ make test                                   # started 16:35, exit 0, 399 s (waits until 300 s after the snapshot)
---- T0=1795624529000 (events from this run must have source.ts_ms >= T0)
PASS AC2 max_replication_slots|10 max_wal_senders|10 wal_level|logical
PASS AC3 connectors=["shop-postgres-cdc"] states=["state":"RUNNING" "state":"RUNNING" ] converters=AvroConverter slots=[shop_cdc_slot|pgoutput|t ]
PASS AC4 topics: __consumer_offsets __debezium-heartbeat.shop _connect-configs _connect-offsets _connect-status _schemas shop.public.customers shop.public.orders shop.public.products
PASS AC5 subjects=[... 8 subjects ...] config={"compatibilityLevel":"BACKWARD"}
PASS AC6 bytes: customers:0 products:0 orders:0 | unit_price string, weight_kg string, stock_qty int, is_available boolean, created_ts {"type":"string"
PASS AC7 orders: {'c': 71, 'd': 7, 'r': 121, 'u': 209} before_null_on_u_d=0 d_not_cancelled=0 latency_p95_ms=480 | since T0: c=48 u=153
PASS AC11 latency_p95_ms=480 (<= 5000)
PASS AC8 customers: {'c': 1, 'd': 1, 'r': 60, 'u': 27} ... u_since_T0=19 | products: {'c': 1, 'd': 1, 'r': 40, 'u': 22} ... u_since_T0=14
PASS AC9 since T0: customers ops=cud products ops=cud unit_price 1.23->2.34 counts=60|40
PASS AC10 order_id=1106 before_cols=11 status PAID->SHIPPED differing=status,updated_ts
PASS AC22 customers:  1 "op":"c"  1 "op":"d"  32 "op":"u" | since T0: c=1 u=24 d=1 | sample: {"customer_id":9} {"before":{"shop.public.customers.Value":{...
PASS AC22 products:   1 "op":"c"  1 "op":"d"  30 "op":"u" | since T0: c=1 u=22 d=1 | sample: {"product_id":6} ...
PASS AC22 orders:   106 "op":"c"  9 "op":"d" 315 "op":"u" | since T0: c=83 u=259 d=7 | sample: {"order_id":1106} ... "unit_price":"21.50" ...
PASS LIVE newest order_id=1208 in Postgres has its c event in shop.public.orders
SMOKE TEST: ALL PASS
```

### 4. AC12 – reconciliation (Kafka replay = Postgres)
```
$ docker compose stop simulator; sleep 15; S=$(GEN_START)                       # 16:42
S=0
customers kafka: 60   pg: 60
products  kafka: 40   pg: 40
orders    kafka: 219 CANCELLED=23|DELIVERED=195|NEW=1   pg: 219
pg status: CANCELLED=23|DELIVERED=195|NEW=1
$ docker compose start simulator
```
Repeated **after** AC16 (two key generations in the topics, 17:07):
```
S=1795626160461                                   ← source.ts_ms of the reload's c event for customer_id 1
customers kafka(gen): 60   | kafka(full topic): 60   | pg: 60
products  kafka(gen): 40   | kafka(full topic): 40   | pg: 40
orders    kafka(gen): 162 CANCELLED=9|DELIVERED=151|PAID=1|SHIPPED=1 | kafka(full topic): 444 ... | pg: 162
pg status: CANCELLED=9|DELIVERED=151|PAID=1|SHIPPED=1
```
This also demonstrates R13: replaying the whole topic gives 444 orders, replaying from `GEN_START` gives 162, which equals Postgres.

### 5. AC13 – Connect stopped for 60 s
```
R0=121  A=1239
$ docker compose stop connect; sleep 60          → B=1256      (17 orders inserted while Connect was down)
$ docker compose start connect                    → RUNNING after ~9 s, +30 s
r after: 121
ids (A,B] with c count:   17 1                    ← every id exactly one c event: none lost, none duplicated
shop_cdc_slot|pgoutput|t
connect log: "Found previous offset PostgresOffsetContext [... lsn=LSN{0/1A3BA70} ... snapshot=FALSE ...]"
```
The tmpfs `/kafka/config` was empty again after this stop/start, and the worker came back with the same config.

### 6. AC14 – `docker compose restart kafka schema-registry`
```
R0=121 ; restart at 16:47:0x ; both healthy at 16:47:38
state right after healthy: "RUNNING" "RUNNING" ; +60 s: "RUNNING" "RUNNING"   → no make cdc-restart needed
M=1299 c-events=1 ; r after: 121 ; topics unchanged ; subjects unchanged
```
How it recovered: the broker restart made the worker rebalance. Connect stopped and restarted the connector and task
itself (`Stopping task shop-postgres-cdc-0` at 16:47:34). Two transient `Failed to send HTTP request to endpoint:
http://schema-registry:8081/subjects/shop.public.orders-key/versions` errors were retried by the framework
(`errors.retry.timeout=300000`). There was also one `Failed to fetch offsets ... task.commit()` error during the
rebalance, which is harmless.

### 7. AC15 – `docker compose restart postgres`
```
R0=121 ; restarted 16:51:11 ; +120 s: "RUNNING" "RUNNING"          → no make cdc-restart needed
shop_cdc_slot|pgoutput|t|reserved (exactly one slot) ; M=1361 c-events=1 ; r after: 121
simulator: running, restarts=1 (exits 1 on the lost DB connection and is restarted by unless-stopped, Task 1 design)
```
Finding (known limitation L1): the restart took ~30 s, and Postgres then logged `database system was not properly shut
down; automatic recovery in progress`. See L1.

### 8. AC23 – Postgres stopped for 90 s
```
R0=121
$ docker compose stop postgres                     → stop took 30s (L1)
recorded state (postgres down 90 s): "state":"RUNNING" "state":"FAILED"      ← connector RUNNING, task FAILED
$ docker compose start postgres                    → healthy
waited 120 s for the automatic retries → still FAILED
>>> make cdc-restart
2026-11-25T16:59:27Z cdc-ctl: restart (onlyFailed) accepted: HTTP 202
2026-11-25T16:59:30Z cdc-ctl: connector shop-postgres-cdc and its task(s) are RUNNING        (rc=0)
"RUNNING" "RUNNING" ; M=1429 c-events=1 ; r after: 121 ; slot shop_cdc_slot active=t (re-checked a few s later)
```
Why the automatic retries did not help (from `docker compose logs connect`):
```
16:55:49 ERROR Producer failure ... PSQLException: Database connection failed when reading from copy (Connection reset)
16:55:49 WARN  Retry 1 of unlimited retries will be attempted
16:55:49 WARN  Going to restart connector after 10 sec. after a retriable exception
16:56:03 ERROR WorkerSourceTask{id=shop-postgres-cdc-0} Task threw an uncaught and unrecoverable exception
         io.debezium.DebeziumException: Couldn't obtain encoding for database shop
         Caused by: ... The connection attempt failed.  Caused by: java.net.UnknownHostException: postgres
```
While the container is **stopped**, Docker's DNS no longer resolves `postgres`. The task's restart then fails in
`start()` with an error that Connect classes as non-retriable. During a `restart` (AC15) the name keeps resolving, so
Debezium's retries were enough there. This is the case F14 step 3 (`make cdc-restart`) was designed for, and the spec
allows the `FAILED` state.

### 9. AC18 – idempotent registration
```
$ docker compose up -d --force-recreate connect-init     (twice)
run 1: exited 0 – config of shop-postgres-cdc unchanged (GET HTTP 200, same properties ...): PUT skipped → RUNNING
run 2: exited 0 – same
$ curl -s localhost:8083/connectors → ["shop-postgres-cdc"] ; "RUNNING" "RUNNING" ; customers r: 60 ; orders r: 121
```
The PUT path itself (`HTTP 201 (created)`) was exercised by the clean start (§1).

### 10. AC16 – simulator `RESET_DATA=true` (Task 1 runbook procedure, no Connect/Postgres/REST command)
```
T=1795626158000                                         ; max(order_id) before = 1479
$ RESET_DATA=true docker compose up -d --force-recreate simulator
17:02:40,445 INFO RESET_DATA=true: dropped 3 tables
17:02:40,459 INFO loaded 60 rows into customers
17:02:40,479 INFO loaded 40 rows into products
17:02:40,517 INFO loaded 120 rows into orders
$ docker compose up -d --force-recreate simulator       → simulator env: RESET_DATA=false ; postgres not restarted
sleep 120 ; the 6 AC9 statements (INSERT 0 1 / UPDATE 1 / DELETE 1 ×2) ; sleep 10
== customers ops since T:  61 c   1 d   9 u
== products  ops since T:  41 c   1 d  15 u
== orders    ops since T: 167 c   8 d 172 u
"state":"RUNNING" "state":"RUNNING"
puballtables: t ; pub tables: 3 ; shop_cdc_slot|pgoutput|t|reserved
pg counts: 60|40|160 ; max(order_id) = 1168       ← keys re-issued: second generation
```
The stack was left in normal mode afterwards (`docker compose exec simulator env | grep RESET_DATA` → `RESET_DATA=false`).

### 11. AC20 – loopback ports, no secrets
```
$ docker compose ps --format '{{.Name}} {{.Ports}}'
connect-1 8778/tcp, 127.0.0.1:8083->8083/tcp, 9092/tcp     ← 8778/9092 are image EXPOSEs, not published
kafka-1 127.0.0.1:9092->9092/tcp ; postgres-1 127.0.0.1:5432->5432/tcp ; schema-registry-1 127.0.0.1:8081->8081/tcp
$ git grep -nE 'password"? *[:=] *"?[A-Za-z0-9]' -- connect infra docker-compose.yml     → (empty, rc 1)
  same grep on the working tree incl. Makefile                                          → (empty)
$ git check-ignore -v .env                                                              → .gitignore:1:.env
```

### 12. `make test` again after all restart tests (17:10) – finding F1
```
PASS AC2 ... AC10, AC22 ×3, LIVE
PASS AC7 orders: {'c': 531, 'd': 47, 'r': 121, 'u': 1126} ... latency_p95_ms=58315 | since T0: c=11 u=23
FAIL AC11 latency_p95_ms=58315
SMOKE TEST: 1 FAILED  (make exit 2)
```
Latency per minute of `source.ts_ms` (orders, non-snapshot events):
```
16:40 p95=456      16:44 p95=74305  16:45 p95=49316   ← AC13: Connect stopped 60 s
16:50 p95=480      16:51 p95=5239                     ← AC15 restart
                   16:57 p95=130302 16:58 p95=93309 16:59 p95=33809  ← AC23: task FAILED until make cdc-restart
17:00 p95=449      17:01 p95=1805                     ← controlled Postgres restart with Connect stopped (L1)
17:10 p95=469
since T0 of this run: n=225 p95=480 max=508          whole topic: n=1894, 186 events > 5 s
```
All slow events are the backlog that was captured after a deliberate outage. Steady-state latency is unchanged at
p95 ≈ 0.5 s. The smoke test's AC11 (and the spec's AC11 command) computes p95 over the **whole** topic, unlike AC7–AC9
and AC22, which were anchored to `T0` in review round 1. So `make test` reports FAIL for up to 7 days (topic retention)
after any capture outage longer than 5 s. I did not change `infra/smoke_test.sh` because it belongs to the data-engineer.

## Acceptance criteria
| AC | Result | Evidence |
|---|---|---|
| AC1 healthy, pinned | PASS | §1: 5 × `(healthy)`, `connect-init Exited (0)`, pinned tags, no bitnami (local build tags per nit 3) |
| AC2 logical replication | PASS | §3 |
| AC3 registered, AVRO, slot | PASS | §2 **from the host**: 2 × RUNNING, 1 connector, both converters AvroConverter, `shop_cdc_slot\|pgoutput\|t` |
| AC4 topics | PASS | §2 / §3 |
| AC5 subjects, BACKWARD | PASS | §2 / §3 |
| AC6 decimals as strings | PASS | §3 |
| AC7 r/c/u/d orders | PASS | §3; clean-start `r` = 121 (nit 7) |
| AC8 master-data updates | PASS | §3 (r 60/40, u since T0 19/14) |
| AC9 master-data c/u/d | PASS | §3 (`cud` since T0, 1.23→2.34, 60\|40) and again in §10 |
| AC10 full before images | PASS | §3 |
| AC11 latency p95 ≤ 5 s | PASS | §3 480 ms on the clean stack; steady state 480 ms in §12. The whole-topic p95 after the outage tests is 58 s (F1) |
| AC12 replay = PG | PASS | §4, before and after `RESET_DATA` |
| AC13 Connect restart | PASS | §5 17/17 ids exactly one `c`, `r` 121 → 121, same slot |
| AC14 Kafka + SR restart | PASS | §6 automatic, no `cdc-restart` needed |
| AC15 Postgres restart | PASS | §7 automatic; L1 noted |
| AC16 RESET_DATA | PASS | §10 c/u/d for 3/3 tables, `puballtables=t`, 3 tables, RUNNING |
| AC17 clean start | PASS | §1, §2, §3: RUNNING 32 s after `down -v`, `HTTP 201 (created)`, nothing typed by hand |
| AC18 idempotent registration | PASS | §9 |
| AC19 host listener | PASS | §2 |
| AC20 loopback, no secrets | PASS | §11 |
| AC21 `make test` | PASS | §3 ALL PASS, exit 0 on the clean stack (§12: false FAIL after outages, F1) |
| AC22 decoded AVRO c/u/d | PASS | §3 |
| AC23 FAILED task recovered | PASS | §8 recorded state connector `RUNNING` / task `FAILED`; `make cdc-restart` → RUNNING, newest order has its `c`, no re-snapshot |

## Runbook
All commands run from the repo root and need the `docker` group or `sudo` (README prerequisites).

| What | Command |
|---|---|
| Start / rebuild | `make up` (`docker compose up -d --build`). Expect everything healthy and the connector RUNNING in ~35 s on a warm cache |
| Status | `make ps`; connector: `make cdc-status` (exit 0 only if RUNNING) or from the host `curl -s 'localhost:8083/connectors?expand=status'` |
| Smoke test | `make test` (PASS/FAIL per check, exit 0 only if all pass; see F1 after outages) |
| Logs | `docker compose logs -f connect` (also `kafka`, `schema-registry`, `connect-init`, `postgres`, `simulator`). Logs go to Docker's json-file driver; Connect also writes `/kafka/logs/connect-service.log` inside the container (anonymous volume) |
| Topics / subjects | `make topics` / `make subjects`; host: `docker run --rm --network host apache/kafka:3.7.2 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` |
| Read a topic (decoded) | `docker compose exec schema-registry kafka-avro-console-consumer --bootstrap-server kafka:29092 --topic shop.public.orders --from-beginning --max-messages 5 --property schema.registry.url=http://localhost:8081 --property print.key=true` |
| Restart one service | `docker compose restart <svc>`. Kafka/SR/Postgres restarts recover by themselves (AC14, AC15) |
| **cdc-restart** (F14) | After a `FAILED` task (e.g. Postgres was *stopped*, AC23): fix the cause, then `make cdc-restart`. It restarts only failed instances and exits 0 when RUNNING. Non-retriable errors (bad config, incompatible schema, invalidated slot) stay FAILED on purpose: read `docker compose logs connect` first |
| Re-register the connector | `make cdc-register` (skips the PUT if the config is unchanged, otherwise idempotent `PUT .../config`; offsets + slot prevent a re-snapshot) |
| Planned Postgres maintenance | `docker compose stop connect && docker compose stop postgres` … `docker compose start postgres connect` (avoids L1; the connector resumes from its offset) |
| Stop, keep data | `make down` |
| **RESET_DATA (seed reload)** | `RESET_DATA=true docker compose up -d --force-recreate simulator` → wait for `RESET_DATA=true: dropped 3 tables` + 3 × `loaded` → **immediately** `docker compose up -d --force-recreate simulator` → check `docker compose exec simulator env \| grep RESET_DATA` = `false`. No Connect, Postgres or REST command is needed: capture continues (publication `FOR ALL TABLES`). **Two generations of keys:** the drop emits no `d` events and the reload re-issues customers 1–60, products 1–40, orders 1001–1120 and 1121+ again. Any replay or reconciliation must start at `GEN_START` (§4: full-topic replay 444 rows vs 162 in PG) or follow a full reset |
| **Full reset (everything)** | `make reset && make up` (`down -v`: Postgres data, all topics, schemas, Connect offsets; the slot and publication go with `pg_data`) |
| **Full CDC reset, keep Postgres data** | 1. `docker compose exec connect curl -s -X DELETE localhost:8083/connectors/shop-postgres-cdc`; 2. in `make psql`: `SELECT pg_drop_replication_slot('shop_cdc_slot'); DROP PUBLICATION IF EXISTS shop_cdc_publication;`; 3. delete the CDC topics (`docker compose exec -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --delete --topic 'shop.public.*'`) and subjects (`curl -X DELETE localhost:8081/subjects/<subject>` then `?permanent=true`); 4. Connect keeps the deleted connector's offsets in `_connect-offsets`, so either reuse the name and remove them (`curl -X DELETE localhost:8083/connectors/shop-postgres-cdc/offsets` only works for a *stopped* connector, KIP-875: register, `PUT .../stop`, `DELETE .../offsets`, `PUT .../resume`) or simply use `make reset`; 5. `make cdc-register` → new snapshot (`r` events). Not exercised in this release (the clean start covers the `down -v` path) |
| Slot invalidated (Connect down until > 1 GB WAL, `max_slot_wal_keep_size`) | the task FAILS with a slot error and `wal_status` = `lost` in `pg_replication_slots`: run the full CDC reset above (new snapshot) |

**Where state lives:** `pg_data` (Postgres, slot, publication), `kafka_data` (CDC topics, `_connect-*` configs/offsets/
status, `_schemas`). `down` keeps both, `down -v` removes both. Connect's `/kafka/config` is a tmpfs, so it holds no
state.

## Known limitations / open items
- **F1 (route before merge; data-engineer + analyst): AC11 in `make test` is not time-anchored.** After any capture
  outage longer than 5 s (a Connect stop, or a FAILED task waiting for `cdc-restart`) the backlog events stay in the topic
  for 7 days, and `make test` reports `FAIL AC11` (§12: p95 58 s over the whole topic, 480 ms since T0). Proposal: compute
  AC11 over events with `source.ts_ms >= T0`, or over the last N minutes (same `SINCE` mechanism as AC7–AC9/AC22), and
  reword the spec's AC11 the same way. Until then, a FAIL AC11 right after a planned outage is expected.
  **Current state of the handed-over stack:** because of my restart tests, `make test` currently exits 2 with only AC11
  failing. Everything else passes.
- **L1 – Postgres does not stop cleanly while Debezium is attached.** `docker compose stop|restart postgres` hangs
  for the full `stop_grace_period: 30s` and is then SIGKILLed. The next start runs crash recovery (`database system was not
  properly shut down; automatic recovery in progress`, redo of ~115 kB, < 1 s). With Connect stopped first, Postgres
  shut down cleanly in 1 s (`database system is shut down`, 17:01:06). Cause: at shutdown the logical walsender waits until
  the replication client has confirmed all WAL, and Debezium only confirms LSNs on its offset commits. No committed data
  was lost in any test (AC13/AC15/AC23 `c` checks, AC12 reconciliation). This also affects `make down`, because `connect`
  does not depend on `postgres` in compose, so the two stop in parallel. Workaround: the runbook "Planned Postgres
  maintenance" row. For Task 6 (architect): consider `connect` `depends_on: postgres` (so compose stops it first on
  `down`). A longer `stop_grace_period` was not tested and would probably only make the stop slower, because the walsender keeps waiting for a confirmation Debezium does not send.
- **L2 – a Postgres *stop* leaves the task FAILED** (AC23, §8, `UnknownHostException: postgres` is non-retriable).
  Recovery is the designed `make cdc-restart`. An automatic watchdog that calls it belongs to Task 6.
- **Schema Registry memory headroom:** 682 / 768 MiB while `make test` runs `kafka-avro-console-consumer` inside the SR
  container. No OOM, but two parallel console consumers there could exceed the limit. Task 3 (which owns Kafka/SR
  hardening and the Python consumer) should keep heavy reads out of the SR container or raise `mem_limit`.
- **Review nits still open:** nit 2 (fixed read timeout near full retention, data-engineer), nit 3 (local build tag
  `:latest`, devops; left as is), nit 7 (AC7 wording, analyst: use the clean-start value `r` = 121 ≈ 120), R2-1/R2-2
  (smoke-test parse robustness and the clock-source note, data-engineer). Resolved here: **nit 4** (tmpfs
  `/kafka/config`), **nit 5** (Kafka healthcheck 30 s after start), **nit 6** (host-side AC3/AC19, §2).
- The release changes (compose, Dockerfile, README, this report) are **not committed**. They need the orchestrator's
  commit and, because compose changed, a glance from the reviewer.
