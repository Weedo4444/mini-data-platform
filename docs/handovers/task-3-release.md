# Task 3 – Release report (stage 5 Release / 6 Operate)

| | |
|---|---|
| Author | `devops-engineer`, 2026-11-26 |
| Branch | `task-3-kafka-schema-registry-consumer` at 5245bf6 (review round 2 = **APPROVE**, 0 blocking) + the uncommitted release changes listed below |
| Scope | new `consumer` service (`consumer/`), Task 3 checks in `make test`, `infra/t3_ac14.sh`; proof of the existing `kafka` / `schema-registry` properties (ADR 0003); all Task 1/2 services in the same stack |
| Verdict | **PASS** – clean start with no manual steps, `make test` ALL PASS (Task 2 + Task 3 lines), `make test-ac14` PASS, and AC1–AC22 all pass when run with the spec's commands. No open finding |
| Stack state at handover | **RUNNING in normal mode**, all services healthy, connector + task `RUNNING`, consumer group `shop-cdc-printer` lag ≤ 2. One key generation (no `RESET_DATA` in this release) |

## Environment
| Item | Value |
|---|---|
| Host | Fedora Linux 45, kernel 7.3.4-300.fc45.x86_64, SELinux enforcing, Docker CE without SELinux support (Task 1 release R2.7) |
| Docker | Engine 29.10.1, Compose v5.8.0; user in the `docker` group (no `sudo`) |
| Images | `postgres:16.16-trixie`, `apache/kafka:3.7.2`, `confluentinc/cp-schema-registry:7.7.13`, `curlimages/curl:8.23.0`, local builds `mini-data-platform-connect`, `mini-data-platform-simulator`, `mini-data-platform-consumer` (FROM `python:3.11.18-slim-trixie`, `confluent-kafka==2.16.2` / librdkafka 2.16.0, `fastavro==1.13.1`) |
| Config | the owner's repo `.env`, loaded only by compose; the agent did not read it |

Helpers: the spec's `KCLI`, `CONSUME`, `JSTAT`, `JGEN_START`, `JREPLAY` (docs/specs/task-3.md §5) and `PSQL`
(docs/specs/task-2.md), copied verbatim into a scratch file and sourced. Times are UTC.

## Changes made in this release (devops-owned files only)
| File | Change | Why |
|---|---|---|
| `README.md` | Troubleshooting bullet for `WARNING kafka client error: … (<n> similar suppressed in the last 60 s)` (review round 2 optional nit); Task 3 ticked with a link to this report; Task 2 line no longer says "completed in Task 3"; measured clean-start times | what the run showed |

No compose, Dockerfile or code change was needed.

## Commands run and key output (trimmed)

### 1. Clean start (AC18, AC1)
```
$ docker compose down -v && docker compose up -d --build              # 16:48:17
 Volume mini-data-platform_pg_data Removed / Volume mini-data-platform_kafka_data Removed / Network ... Removed
 kafka Healthy → schema-registry Healthy → connect, consumer Started → simulator Healthy → connect Healthy → connect-init Started
up returned after 28 s
$ docker compose ps -a                                                 # 16:48:50 (33 s after down -v started)
connect          Up 10 seconds (healthy)   8778/tcp, 127.0.0.1:8083->8083/tcp, 9092/tcp
connect-init     Exited (0) 1 second ago
consumer         Up 9 seconds (healthy)
kafka            Up 22 seconds (healthy)   127.0.0.1:9092->9092/tcp
postgres         Up 22 seconds (healthy)   127.0.0.1:5432->5432/tcp
schema-registry  Up 15 seconds (healthy)   127.0.0.1:8081->8081/tcp
simulator        Up 11 seconds (healthy)
$ docker compose logs --no-log-prefix connect-init
16:48:46Z cdc-ctl: registered shop-postgres-cdc: HTTP 201 (created) ... 16:48:49Z ... are RUNNING
$ docker compose logs --no-log-prefix consumer | grep -v '^shop\.'
16:48:40.670Z INFO config: bootstrap=kafka:29092 schema_registry=http://schema-registry:8081 pattern=^shop\.public\..+ group=shop-cdc-printer mode=group ...
16:48:40.671Z INFO versions: confluent-kafka 2.16.2, librdkafka 2.16.0, fastavro 1.13.1
16:48:40.673Z INFO subscribed to pattern ^shop\.public\..+ as group shop-cdc-printer
16:48:40.729Z WARNING kafka message error: Subscribed topic not available: ^shop\.public\..+: Broker: Unknown topic or partition
16:48:55.678Z INFO assigned: shop.public.customers[0], shop.public.orders[0], shop.public.products[0]
$ ... | grep -oE '^shop\.public\.[a-z]+' | sort | uniq -c     → 60 customers, 130 orders, 41 products (16:48:56)
$ docker compose config --images      → curlimages/curl:8.23.0 mini-data-platform-consumer postgres:16.16-trixie
  mini-data-platform-simulator apache/kafka:3.7.2 confluentinc/cp-schema-registry:7.7.13 mini-data-platform-connect
  (grep -ciE 'latest|bitnami' → 0)
$ grep -E '^FROM' consumer/Dockerfile → FROM python:3.11.18-slim-trixie
$ cat consumer/requirements.txt       → confluent-kafka==2.16.2 / fastavro==1.13.1
```
The consumer started **before** the CDC topics existed (16:48:40, one expected WARNING), and the pattern subscription
picked them up at 16:48:55 without a restart: **printing 38 s after `down -v`**. Nothing typed by hand.

### 2. `make test` on the clean stack (AC19; contains AC2–AC8, AC11, AC20 as `T3-` lines)
```
$ make test                                     # 16:49, exit 0 (waits until 300 s after the snapshot + 90 s latency window)
PASS AC2 … PASS AC10, PASS AC22 ×3, PASS AC11 latency_p95_ms=484 (<= 5000) over 429 orders events since T0, PASS LIVE
---- Task 3 checks (Python consumer)
PASS T3-AC2 LeaderId=1 CurrentVoters=[1] HighWatermark=1155 zookeeper_services=0
PASS T3-AC3 listeners=INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093 advertised=INTERNAL://kafka:29092,EXTERNAL://localhost:9092 host_port=127.0.0.1:9092
PASS T3-AC4 partitions=1 rf=1 delete 7d: shop.public.customers:ok shop.public.orders:ok shop.public.products:ok; __consumer_offsets rf=1
PASS T3-AC5 6 CDC subjects, config={"compatibilityLevel":"BACKWARD"} orders-value versions=[1] incompatible schema -> {"is_compatible":false}
PASS T3-AC6 service (healthy) printed: shop.public.customers:87 shop.public.orders:571 shop.public.products:72 | ERROR/Traceback lines: 0
PASS T3-AC7 rc=0 gaps=0 dups=0 customers:first=0,last=87,end=88 orders:first=0,last=572,end=571 products:first=0,last=71,end=72 | adhoc_groups=0 | summary consumed=733 printed=733 errors=0 ...
PASS T3-AC8 r/c/u/d > 0, all counters 0 | customers {'c':1,'d':1,'r':60,'u':26} ... orders {'c':110,'d':13,'r':121,'u':329} invariant_violations=0 union_wrapped=0 bad_decimals=0 bad_keys=0
PASS T3-AC11 latency_p95_ms=790 (<= 5000) over 79 orders events in 90s; group t3-latency-231124-31440 deleted
PASS T3-AC20 schema-registry peak 349MiB = 45.5% (< 90%) | consumer peak 25.1MiB (< 200), mem_limit=256MiB | OOMKilled=0 | 144 samples
SMOKE TEST: ALL PASS          (make exit 0)
```
**Memory** (own `docker stats` sampler every 4 s during `make test`, 707 samples, peak MiB / limit): schema-registry
349 / 768 (Task 2: **682**, F10 closed), consumer 25 / 256, kafka 469 / 1024, connect 570 / 1024.

### 3. Read-only checks during `make test` (AC2–AC5, AC16, AC17, AC21, AC10, AC15)
```
AC2  KCLI kafka-metadata-quorum.sh describe --status → LeaderId: 1, HighWatermark: 205, CurrentVoters: [1]; zookeeper services: 0
AC3  INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093 | INTERNAL://kafka:29092,EXTERNAL://localhost:9092 | docker compose port kafka 9092 → 127.0.0.1:9092
AC4  shop.public.{orders,customers,products}: PartitionCount: 1 ReplicationFactor: 1 Configs: min.insync.replicas=1,cleanup.policy=delete,retention.ms=604800000; __consumer_offsets ReplicationFactor: 1
AC5  8 subjects (6 CDC + 2 heartbeat); {"compatibilityLevel":"BACKWARD"}; orders-value versions [1]; POST "string" → {"is_compatible":false}
AC16 docker compose run --rm --no-deps -T -e KAFKA_BOOTSTRAP_SERVERS= consumer
     → "ERROR invalid configuration: KAFKA_BOOTSTRAP_SERVERS is required but not set", rc=2
     git grep -nE 'kafka:29092|localhost:9092|schema-registry:8081' -- 'consumer/*.py' 'consumer/**/*.py' → only in consumer/tests (allowed), none in code
AC17 docker compose run --rm --no-deps -T --entrypoint python consumer -m unittest discover -s consumer/tests -t . → Ran 48 tests ... OK
     (make consumer-test → OK)
AC21 ports: (none) | LogConfig {"Type":"json-file","Config":{"max-file":"3","max-size":"10m"}} restart=unless-stopped mem=268435456
     network mini-data-platform_platform | consumer block in `docker compose config`: no ports, no container_name, no volumes;
     depends_on kafka + schema-registry condition service_healthy
AC10 docker compose run ... -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true consumer 2>/dev/null > t3.txt → rc=0
     shop.public.products[0]@0 sid=4 SNAPSHOT key={product_id: 1} commit=2026-11-26T16:48:46.398Z | after={... unit_price: 24.99, weight_kg: 0.095 ...}
     shop.public.products[0]@42 sid=4 INSERT   key={product_id: 41} ... | after={... unit_price: 1.23 ...}
     shop.public.orders[0]@123 sid=6 UPDATE   key={order_id: 1107} ... | status: SHIPPED -> DELIVERED, updated_ts: 2025-11-18T14:28:55.000000Z -> 2026-11-26T16:48:50.094367Z
     shop.public.orders[0]@121 sid=6 DELETE   key={order_id: 1006} ... | before={order_id: 1006, ... status: CANCELLED, ...}
     customers: `city: Warsaw` and `city: null` lines present
AC15 docker run --rm --network host -e KAFKA_BOOTSTRAP_SERVERS=localhost:9092 -e SCHEMA_REGISTRY_URL=http://localhost:8081
       -e CONSUMER_OUTPUT=json -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true mini-data-platform-consumer > host.jsonl → rc=0
     JSTAT: customers n=63 gaps=0 dups=0 | orders n=172 gaps=0 dups=0 | products n=46 gaps=0 dups=0, all counters 0;
     summary consumed=281 printed=281 errors=0  (latency_p95 in this from-beginning read is not meaningful; AC11 measures it)
```

### 4. AC14 – `make test-ac14` (scratch topic `t3test.events`)
```
rc=0
offset 0,1: "value_format":"avro","value_schema_id":9,"value":{"id":1} / {"id":2}
offset 2:   "value_schema_id":10,"value":{"id":3,"note":"x"}            ← new id, decoded without restart
offset 3:   no record
offset 4:   "key_format":"raw_utf8","key":"k1",...,"tombstone":true
INFO schema change on t3test.events: value schema id 9 -> 10
ERROR decode error topic=t3test.events partition=0 offset=3 part=value reason=magic byte 110 != 0
WARNING decode error topic=t3test.events partition=0 offset=4 part=key reason=message too short (2 bytes) – key printed raw
INFO summary consumed=5 printed=4 errors=1 tombstones=1 key_warnings=1 per_topic=t3test.events:5
PASS AC14 A=9 B=10
cleanup: t3test topics left=0, t3test subjects left=0
```

### 5. AC9 – reconciliation (consumer replay = Postgres)
```
$ docker compose stop simulator; (15 s); CONSUME > t3.jsonl → rc=0; S=$(JGEN_START < t3.jsonl) → S=0
customers consumer: 60   pg: 60
products  consumer: 40   pg: 40
orders    consumer: 243 CANCELLED=17|DELIVERED=224|NEW=2   pg: 243
pg status:          CANCELLED=17|DELIVERED=224|NEW=2
product 7 last event: u 99.00 0.058 127 True   |   PG: 99.00|0.058|127|t
$ docker compose start simulator
```

### 6. AC13 + AC12 – graceful stop and resume
```
$ docker compose stop consumer           → stop_ms=1011, ExitCode 0, OOMKilled false
16:59:38.507Z INFO received SIGTERM, stopping
16:59:39.108Z INFO revoked: shop.public.customers[0], shop.public.orders[0], shop.public.products[0]
16:59:39.109Z INFO summary consumed=861 printed=861 errors=0 tombstones=0 key_warnings=0 per_topic=...
KCLI kafka-consumer-groups.sh --describe --group shop-cdc-printer → orders CURRENT-OFFSET C=685 (LEO 686), products 79/79, customers 97/97
(60 s) T=2026-11-26T17:00:45Z; docker compose start consumer; (30 s)
docker compose logs --no-log-prefix --since "$T" consumer | grep -m1 -oE '^shop\.public\.orders\[0\]@[0-9]+' → shop.public.orders[0]@685   (= C)
describe → orders 774/774 LAG 0, products 84/84 LAG 0, customers 100/100 LAG 0; consumer Up 31 seconds (healthy)
```

### 7. AC22 – `docker compose restart kafka schema-registry`
```
17:01:21 restart; both (healthy) at 17:01:33; +60 s
docker compose ps → all 6 (healthy), consumer "Up About a minute (healthy)"
describe → orders 848/852 LAG 4, products 0, customers 0
M=1305; (15 s); docker compose logs --no-log-prefix --since 30s consumer | grep -c "order_id: 1305[,}]" → 2
consumer RestartCount=0, OOMKilled=false, StartedAt 17:00:45 (unchanged)
consumer log during the restart (only these two non-record lines):
17:01:21.608Z WARNING kafka client error: 1/1 brokers are down
17:01:21.611Z WARNING kafka client error: GroupCoordinator: Connect to ipv4#172.18.0.2:29092 failed: Connection refused (after 2ms in state CONNECT)
connector: "RUNNING" "RUNNING"
```
**Recovered by client retries** (librdkafka reconnect), not by the restart policy. B1 from review round 1 holds end to
end: two rate-limited WARNING lines, **0 ERROR** lines.

### 8. Final AC6 and leftovers (step 4)
```
docker compose logs --no-log-prefix consumer | grep -oE '^shop\.public\.[a-z]+' | sort | uniq -c → 105 customers, 871 orders, 87 products
docker compose logs consumer | grep -cE ' ERROR |Traceback' → 0      (WARNING lines: 3 = start-up "topic not available" + the 2 above)
docker compose logs --no-log-prefix --tail 3 consumer → readable UPDATE lines, e.g.
  shop.public.orders[0]@870 sid=6 UPDATE   key={order_id: 1307} commit=2026-11-26T17:02:59.639Z | status: SHIPPED -> DELIVERED, updated_ts: ... -> ...
KCLI kafka-consumer-groups.sh --list → shop-cdc-printer      (no *.adhoc, no t3-latency-*, also after make consume / consume-json)
make topics | grep -c t3test → 0 ; make subjects | grep -c t3test → 0
docker inspect OOMKilled → false for all 7 containers
make consume → summary consumed=1077 printed=1077 errors=0 ; make consume-json | wc -l → 1076 ; make groups → LAG 2/0/0
```

## Acceptance criteria
| AC | Result | Evidence |
|---|---|---|
| AC1 healthy, pinned | PASS | §1: 6 × `(healthy)`, `connect-init Exited (0)`, no `latest`/bitnami, `FROM python:3.11.18-slim-trixie`, both requirements `==` |
| AC2 single-node KRaft | PASS | §3 and T3-AC2 (§2): LeaderId 1, CurrentVoters [1], no ZooKeeper |
| AC3 dual listeners | PASS | §3 and T3-AC3 |
| AC4 topic contract | PASS | §3 and T3-AC4 |
| AC5 SR schemas / BACKWARD | PASS | §3 and T3-AC5 (`is_compatible:false`) |
| AC6 service decodes all topics | PASS | T3-AC6 (§2) and §8: 3 topics > 0, 0 ERROR/Traceback, readable lines |
| AC7 from-beginning completeness | PASS | T3-AC7: rc 0, first 0, gaps 0, dups 0, last+1 ≥ end, errors 0, no `.adhoc` group |
| AC8 value fidelity | PASS | T3-AC8: r/c/u/d > 0 on all 3 topics, all counters 0 |
| AC9 replay = PG | PASS | §5: 60/40/243 = PG, status strings identical, product 7 values identical |
| AC10 pretty per op | PASS | §3: SNAPSHOT/INSERT/UPDATE (only `status`, `updated_ts`)/DELETE (`status: CANCELLED`), `city` plain/null |
| AC11 freshness | PASS | T3-AC11: p95 790 ms over 79 orders events (throwaway group deleted) |
| AC12 resume | PASS | §6: first printed orders offset after start = C = 685; lag 0 after 30 s; exit code 0 |
| AC13 graceful stop | PASS | §6: stop 1.0 s, summary with `errors=0` |
| AC14 robustness | PASS | §4: ids 9 → 10, offset 3 skipped with `magic byte 110 != 0`, tombstone raw key `k1`, `errors=1 tombstones=1`, 0 t3test leftovers |
| AC15 host listener | PASS | §3: `--network host` + `localhost:9092`/`:8081`, rc 0, 3 topics gaps 0 dups 0 |
| AC16 env-only, fail fast | PASS | §3: rc 2, one line naming `KAFKA_BOOTSTRAP_SERVERS`; no addresses in code |
| AC17 unit tests | PASS | §3: 48 tests OK in the image (`make consumer-test` OK) |
| AC18 clean start | PASS | §1: no manual step, consumer subscribed before the topics existed, printing 38 s after `down -v` |
| AC19 `make test` covers Task 3 | PASS | §2: Task 2 lines unchanged and PASS, T3-AC2…T3-AC8, T3-AC11, T3-AC20 PASS, `SMOKE TEST: ALL PASS`, exit 0 |
| AC20 resources | PASS | §2: SR peak 349 MiB = 45 % (Task 2: 682 MiB), consumer peak 25 MiB / 256; no OOMKilled |
| AC21 compose conventions | PASS | §3: unless-stopped, `platform`, healthcheck, depends_on healthy, no ports/container_name, json-file 10m × 3 |
| AC22 Kafka + SR restart | PASS | §7: healthy, RestartCount 0 (client retries), LAG 4 ≤ 5, newest order printed (count 2), 0 ERROR |

## Runbook
All commands run from the repo root and need the `docker` group or `sudo` (README prerequisites).

| What | Command |
|---|---|
| Start / rebuild | `make up`. Everything healthy and the connector RUNNING in ~33 s on a warm cache; the consumer prints the snapshot a few seconds later |
| Status | `make ps` (consumer `(healthy)` = poll loop alive); lag: `make groups` (`LAG` per topic of `shop-cdc-printer`) |
| Watch decoded events | `make consumer-logs` |
| One-off full read | `make consume` (pretty) / `make consume-json > /tmp/t3.jsonl` (records on stdout, summary on stderr). Never moves the service group |
| Host read (EXTERNAL listener) | `docker run --rm --network host -e KAFKA_BOOTSTRAP_SERVERS=localhost:9092 -e SCHEMA_REGISTRY_URL=http://localhost:8081 -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true mini-data-platform-consumer` (ports from `.env`) |
| Tests | `make test` (all tasks; `SMOKE_T3_LATENCY_SEC`, `SMOKE_MIN_STREAM_SEC`), `make test-ac14` (scratch-topic robustness, cleans up), `make consumer-test` (offline unit tests) |
| Replay the service from the beginning | `docker compose stop consumer`; `docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group shop-cdc-printer --reset-offsets --to-earliest --all-topics --execute`; `docker compose start consumer` |
| Mask PII | `CONSUMER_MASK_PII=true` in `.env`, then `docker compose up -d consumer` (`first_name`, `last_name`, `email` → `***<8 hex>`) |
| Logs | `docker compose logs consumer` (json-file, rotated at 10 MB × 3); other services as in the Task 2 runbook |
| Read a topic with the Confluent tool | one-shot container, never `exec` in the registry: `docker compose run --rm --no-deps -T --entrypoint timeout schema-registry 60 kafka-avro-console-consumer --bootstrap-server kafka:29092 --topic shop.public.orders --from-beginning --max-messages 5 --property schema.registry.url=http://schema-registry:8081` |
| Restart Kafka / SR | `docker compose restart kafka schema-registry`; the consumer logs ≤ 1 `WARNING kafka client error` per error code per minute and catches up by itself (§7) |

**Common failures** (also in README "Read the CDC events (Task 3)" → Troubleshooting): `ERROR decode error … magic byte
<n> != 0` = a non-Confluent message was skipped (no action); `WARNING schema registry unreachable … retry in <s> s` = SR
down, waits; exit code 2 = bad setting, fix `.env` (restart does not help); nothing printed after a clean start = no
topics yet (`make cdc-status`); full re-print = group offsets lost (`down -v` or > 7 days stopped), harmless.

**Where state lives:** the consumer has none of its own. Group offsets are in `__consumer_offsets` on `kafka_data`
(kept by `down`, removed by `down -v`); the schema cache is in memory.

## Known limitations / open items
- One WARNING `kafka message error: Subscribed topic not available: ^shop\.public\..+` at every clean start, logged
  before the connector creates the topics. Expected and harmless (§1); the subscription catches the topics ~15 s later.
- `make test-ac14` gets new schema ids on every run (9/10 here). It compares A ≠ B and never hard-coded ids, as the spec
  requires.
- Carried to Task 4 (architect): MR6, Spark must decode per `value_schema_id`, because a topic can hold two value
  schemas (ADR 0003 §9).
- Task 2 limitations L1 (Postgres stop waits for the walsender) and L2 (a Postgres *stop* leaves the task FAILED until
  `make cdc-restart`) are unchanged and still Task 6 items. The Task 2 SR memory item is **closed** (§2).
- The release changes (README, this report, agent log) are **not committed**.
