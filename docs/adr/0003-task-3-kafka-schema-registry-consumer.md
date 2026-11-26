# ADR 0003: Task 3 – Python AVRO consumer (confluent-kafka + fastavro), Kafka/Schema Registry verification and SR memory headroom

- Status: accepted (pending Head of Data approval after Design)
- Date: 2026-11-26
- Task: 3
- Author: data-architect (agent), approved by: <human>

## Verdict

**APPROVED.** The spec (`docs/specs/task-3.md`: blocks 1–5, F1–F15, AC1–AC22, N1–N7, Q1–Q9 approved) and the data
model (K1–K12, KA1–KA5) fit the platform. Both stay inside ADR 0002: same broker, SR, topics and subjects, and no
change to Task 2 services apart from how the test tools run (section 7). Build may start. All five modeler decisions
KA1–KA5 are accepted (section 9). The architect made small wording fixes in the spec (section 11). Nothing has to go
back to the `analyst` or the `data-modeler`.

Before writing this ADR I checked every version and library behaviour it relies on against PyPI/registries **and** the
running stack, read-only (section "Verified versions", probe results in section 10).

| # | Topic | Section |
|---|---|---|
| 1 | Client library, versions, base image | 1 |
| 2 | Wire format, SR client, decoding (KA1, KA2) | 2 |
| 3 | Consumer config, subscription, group/offset strategy, run modes | 3 |
| 4 | Output, encoding, masking, env variables (KA3–KA5) | 4 |
| 5 | Compose service: healthcheck, log rotation, resources, lifecycle | 5 |
| 6 | Code layout and the build-time contract between the builders | 6 |
| 7 | F10 – Schema Registry memory headroom; Kafka/SR hardening scope | 7 |
| 8 | File ownership for Build (data-engineer ∥ devops-engineer) | 8 |
| 9 | Rulings on KA1–KA5 and on the modeler issues I1–I5 | 9 |
| 10 | Probe results (live, read-only) | 10 |
| 11 | Spec edits made by the architect | 11 |

## Context

Task 3 (`docs/TASKS.md`): a running Kafka cluster, AVRO or JSON serialization, a Schema Registry that manages the
schemas, and a consumer script that reads and decodes the messages. Task 2 already runs a single-node KRaft broker
`apache/kafka:3.7.2` with INTERNAL `kafka:29092` and EXTERNAL `localhost:9092` listeners,
`confluentinc/cp-schema-registry:7.7.13` (global `BACKWARD`), and three AVRO CDC topics in the Confluent wire format
(ADR 0002). What is missing is our own Python consumer, proof of the Kafka/SR properties, and the Task 2 release open
item F10: SR peaked at 682/768 MiB because `kafka-avro-console-consumer` JVMs run inside the SR container.

Constraints:
- `CLAUDE.md`: Python 3.11, env-only config, pinned tags and packages, no `:latest`, no bitnami, healthcheck,
  `restart: unless-stopped`, one network, `:z` on bind mounts, explicit memory.
- Lecturer's lab (`reference/kafka-tutorial.md`): a host `kafka-python==2.0.2` consumer with a group,
  `auto_offset_reset="earliest"`, auto-commit and JSON values. The lab itself says "For production, consider
  confluent-kafka (faster, requires native librdkafka)". We keep the lab's shape (group, earliest, print
  partition/offset/key/value) and add AVRO + SR, dual listeners, a container run and a graceful stop.
- The output contract is binding (K3–K8): unions unwrapped, decimals and timestamps verbatim, compact UTF-8 json, and
  the schema id visible per message.
- Laptop budget: Task 2 steady state is about 1.9 GB for the Kafka trio, and Spark comes in Task 4. The consumer must
  stay small (N5 ≤ 256 MB).
- The host runs Python 3.15. Host runs therefore use the image with `--network host` (AC15). A native venv is optional.

## Options

### O1. Kafka client library
1. **`confluent-kafka` 2.16.2 (librdkafka 2.16.0, prebuilt manylinux wheel) – chosen.** Pros: Confluent's own
   client. Confluent documents it as compatible with brokers 0.8+, and it is used every day against CP 7.x/AK 3.x.
   librdkafka handles reconnects, regex subscription with periodic metadata refresh, rebalance callbacks,
   `store_offsets` and a clean `close()` (leave group). The wheel bundles librdkafka and OpenSSL, so there is no
   compiler and no apt package (verified install on `python:3.11.18-slim-trixie`). The base package has **no**
   dependency on Python 3.11. Recommended by the lecturer's lab for production. Cons: a native library (about 15 MB
   in the image). `group.id` is mandatory even for `assign()` (verified), so the on-demand mode needs a placeholder
   group id that is never joined or committed.
2. **`kafka-python` 3.0.13 (pure Python, the lab's library, now maintained again).** Pros: the lecturer's library,
   pure Python, works on any interpreter. Cons: the lab pins 2.0.2, which is unmaintained (2020–2024) and broken on
   Python ≥ 3.12. Moving to 3.x is a different code base from the lab's anyway. Its reconnect and rebalance behaviour
   is less proven on our broker restarts (AC22), and we would still write all the AVRO/SR code ourselves. Viable,
   but it has no advantage for the AVRO part.
3. **`confluent-kafka[avro]` with `AvroDeserializer` + `SchemaRegistryClient`.** Pros: less of our own code. Cons:
   `AvroDeserializer` does not return the schema id (K3 fields 7/10 would need our own header parsing anyway). It
   decodes errors and SR outages into one `SerializationError`, so "unknown id → skip" and "SR down → retry" (F8)
   become string matching. The `[avro]` extra pulls 8+ transitive packages (`httpx2`, `authlib`, `attrs`,
   `cachetools`, `certifi`, `requests`, `avro`, `fastavro`), and every one of them would need an `==` pin (N1).

### O2. AVRO decoder and Schema Registry client
1. **`fastavro` 1.13.1 `schemaless_reader` with the writer schema only + our own 5-byte header parser + a stdlib SR
   client (`urllib.request`, cache per id) – chosen.** Pros: exactly K3/K7/K9. Ids come from our parser, unions are
   plain values (`return_record_name=False`, the default), no reader schema, and 404 vs. unreachable are separate
   code paths. Two pinned packages in total. Fully unit-testable offline with a fake SR. Cons: about 60 lines of our
   own code (header + SR client), which the tests cover (AC17).
2. **Apache `avro` (pure Python).** Slower, returns the same plain values, and offers no advantage.

### O3. F10 – where the Java test tools run
1. **Keep SR `mem_limit 768m`, run `kafka-avro-console-consumer`/`-producer` in a one-shot container from the SR
   service (`docker compose run --rm --no-deps`) – chosen.** Pros: a test JVM can never push the **server** into the
   OOM killer. The SR container's own peak drops back to about 360 MiB. Verified: a `compose run` container gets only
   its own name as a DNS alias (not `schema-registry`, so Connect's SR lookups are never round-robined to it), it
   publishes no ports, and it has its own 768 MiB cgroup. Cons: about 1–2 s more per call. The Task 2 `AVRO()` helper
   changes its transport (not its logic).
2. **Raise SR `mem_limit` to `1g`.** Pros: one line. Cons: the tools still share the server's cgroup. With two
   parallel tools the OOM killer picks the largest process, which can be SR itself. The ceiling of the stack grows by
   256 MB.

### O4. On-demand "from beginning" without touching the service group (F9, R4)
1. **`assign()` with explicit `OFFSET_BEGINNING` on the partitions matched at start, auto-commit off, never
   `commit()`/`store_offsets()`, placeholder `group.id = <CONSUMER_GROUP_ID>.adhoc` – chosen.** Verified live: a
   consumer that assigns, fetches and even calls `committed()` does **not** appear in `kafka-consumer-groups --list`.
   The placeholder differs from the service group, so even a coding mistake could not move the service's offsets.
2. A random throwaway group with `subscribe()` + `earliest`. Cons: it creates a group on the broker per test run (left
   for 7 days) and needs a rebalance before the first record.

## Decision

### 1. Images, packages, versions

| Item | Decision |
|---|---|
| Base image | `python:3.11.18-slim-trixie` (same as the simulator, ADR 0001). Index digest `sha256:61e01f72680f86a5279ad510818ab7b2ee9f049822589d4e34e33e044360356c` (pulled 2026-11-26) |
| `consumer/requirements.txt` | exactly two lines: `confluent-kafka==2.16.2` and `fastavro==1.13.1`. **No extras** (`[avro]`, `[schemaregistry]` are forbidden, O1.3). Both have no install-time dependency on Python 3.11 (`typing-extensions` only for < 3.11) |
| Install | `pip install --no-cache-dir --only-binary=:all: -r requirements.txt`. `--only-binary` turns a missing wheel into a build error instead of a source build of librdkafka (the slim image has no compiler) |
| Wheels used (amd64; arm64 exists too) | `confluent_kafka-2.16.2-cp311-cp311-manylinux_2_28_x86_64.whl`, `fastavro-1.13.1-cp311-cp311-manylinux2014_x86_64.manylinux_2_17_x86_64.manylinux_2_28_x86_64.whl` (trixie glibc 2.41 ≥ 2.28) |
| Runtime versions (probe) | `confluent_kafka.version()` = `2.16.2`, `libversion()` = `2.16.0`. The consumer logs both at start-up (N6) |
| Stdlib only otherwise | `json`, `struct`, `urllib.request`, `hmac`, `hashlib`, `secrets`, `re`, `signal`, `logging`, `time`, `datetime`, `decimal`, `uuid`, `unittest` (+ `unittest.mock`). No `requests`, no `python-dotenv`, no pytest |
| Compatibility | client ↔ broker: librdkafka speaks the classic group protocol to Kafka 3.7.2 (pinned `group.protocol=classic`, section 3; KIP-848 is not GA on 3.7). Client ↔ SR 7.7.13: only `GET /schemas/ids/{id}` (stable REST API v1). Proved live (section 10) |
| Local image name | `mini-data-platform-consumer` (built by compose, `build: ./consumer`; local builds are allowed by AC1 as in Task 2) |

### 2. Wire format, Schema Registry client, decoding (KA1, KA2)

**Header (own code, `consumer/wire.py`).** For each non-null key/value: `len < 5` → `message too short (<n> bytes)`.
`struct.unpack(">BI", b[:5])` (unsigned magic, unsigned big-endian id). Magic ≠ 0 → `magic byte <n> != 0`, where `n`
is the unsigned byte (`n` of `not-avro` = 110, K9). The payload is `b[5:]`. The same function is used for key and value.

**SR client (own code, `consumer/registry.py`, stdlib `urllib.request`).**
- `GET {SCHEMA_REGISTRY_URL}/schemas/ids/{id}` with a 5 s timeout. Parse `["schema"]` with
  `fastavro.parse_schema(json.loads(...))`. If `schemaType` is present and not `AVRO`, it is a decode error
  `avro decode error (UnsupportedSchemaType)`.
- Cache: a `dict[int, parsed_schema]` for the life of the process. Key and value share it, and there is no
  eviction (ids are immutable, there are only a handful). One HTTP call per id (AC17).
- HTTP 404 → `UnknownSchemaId` → message decode error (F8, K7 `unknown schema id <id>`). Not cached, so a later id
  registration is still seen.
- Connection refused / DNS / timeout / HTTP 5xx / 429 → **not** a message error. Retry the same id with exponential
  backoff 1, 2, 4, 8, 16, 30, 30 … s (cap 30 s), forever. Each attempt logs one WARNING `schema registry unreachable
  (<reason>), retry in <s> s` and touches the heartbeat. The loop checks the stop flag, so SIGTERM still exits in
  under 10 s (the in-flight message is not stored, so it is re-read later). Accepted side effect: if SR is down for
  longer than `max.poll.interval.ms` (300 s), librdkafka leaves the group. The next `poll()` rejoins and the
  uncommitted message is re-delivered (at-least-once, no loss).
- Other 4xx → decode error `avro decode error (HTTPError<code>)`.

**Decoding (`consumer/decode.py`).** `fastavro.schemaless_reader(io.BytesIO(payload), writer_schema, None)`, i.e.
**no reader schema** and the defaults `return_record_name=False`, `return_named_type=False`. Verified: unions come back
as plain `None`/value, never `{"long": …}` (KA1). Any exception from the reader → `avro decode error (<class>)`.
Envelope detection (K4.1) is by field names `before`, `after`, `source`, `op`.

**Logical types (KA2) – custom fastavro logical readers, registered once at import of `decode.py`.**
`fastavro.read.LOGICAL_READERS` is the documented extension point, and an override replaces the built-in conversion
also in the C extension (verified with 1.13.1). The readers return the **final K8.2 string**, so the decoded tree only
contains JSON-native types plus `bytes` and non-finite floats, and the precision follows the schema type (millis =
3 digits, micros = 6):

| Key | Returns |
|---|---|
| `bytes-decimal`, `fixed-decimal` | wrap the built-in reader, then `format(value, "f")` → `"19.90"`, `"100.00"`, never an exponent |
| `int-date` | `"YYYY-MM-DD"` |
| `int-time-millis` / `long-time-micros` | `"HH:MM:SS.fff"` / `"HH:MM:SS.ffffff"` |
| `long-timestamp-millis` / `long-timestamp-micros` | ISO-8601 UTC, 3 / 6 fraction digits, suffix `Z` |
| `long-local-timestamp-millis` / `-micros` | same without `Z` |
| `string-uuid` | canonical lowercase string |

The renderer (section 4) then maps `bytes` → lowercase hex and `NaN`/`±Infinity` → `"NaN"`/`"Infinity"`/`"-Infinity"`
before `json.dumps(..., allow_nan=False)`. Debezium semantic types (`connect.name`) are **never** interpreted (K8.1):
the strings `"19.90"` and `"2026-11-25T10:01:40.5Z"` pass through untouched. Unit tests cover every row of the table.

### 3. Consumer configuration, subscription, groups, run modes

**librdkafka properties (both modes unless noted):**

| Property | Value | Why |
|---|---|---|
| `bootstrap.servers` | `$KAFKA_BOOTSTRAP_SERVERS` (required) | in-network `kafka:29092`, host `localhost:9092` |
| `group.id` | service: `$CONSUMER_GROUP_ID` (default `shop-cdc-printer`); on-demand: `$CONSUMER_GROUP_ID.adhoc` (never joined, never committed, O4) | |
| `group.protocol` | `classic` | explicit: librdkafka announces that the default will change, and Kafka 3.7 has no GA KIP-848 |
| `client.id` | `cdc-consumer` | readable in broker logs and in `kafka-consumer-groups --describe` |
| `auto.offset.reset` | `$CONSUMER_AUTO_OFFSET_RESET` (`earliest` default, `latest` allowed, anything else → exit 2) | F9, AC11 |
| `enable.auto.commit` | service: `true`; on-demand: `false` | |
| `enable.auto.offset.store` | `false` | an offset is **stored only after** its record is written to stdout (or after a skipped decode error); the background commit (`auto.commit.interval.ms=5000`) only ever commits printed positions → at-least-once (N4) |
| `allow.auto.create.topics` | `false` (explicit) | F2; the broker forbids it anyway |
| `topic.metadata.refresh.interval.ms` | `15000` | regex subscriptions are re-evaluated on each metadata refresh; the default 300 s would delay a newly created CDC topic by up to 5 min (R8, AC18). One metadata request per 15 s on one broker is negligible |
| `queued.max.messages.kbytes` | `16384` | caps the librdkafka prefetch buffer (default 64 MB) so a from-beginning read stays well below `mem_limit 256m` (AC20) |
| `session.timeout.ms`, `max.poll.interval.ms` | defaults (45 s, 300 s) | |
| `error_cb` | log WARNING with the librdkafka error; if `err.fatal()` → exit 1 (Docker restarts the service) | broker restarts (AC22) are transient and are handled by librdkafka reconnects, so there is no crash loop |
| `logger` | a Python `logging` logger | librdkafka log lines in the same stderr format (K7) |

**Long-running service (group mode).** `subscribe(["^shop\.public\..+"], on_assign=…, on_revoke=…)`.
librdkafka treats a topic string that starts with `^` as a regex (verified live: assigned exactly the 3 CDC topics, not
the heartbeat). The loop is `poll(1.0)` → decode → write → `store_offsets(msg)` → touch the heartbeat. `on_revoke`
calls `commit(asynchronous=False)` of the stored offsets and ignores `_NO_OFFSET`. This matters because the pattern
triggers a rebalance whenever a new CDC topic appears. On stop: `commit(asynchronous=False)`, then `close()` (leaves the
group), then the summary and exit 0.

**On-demand (`CONSUMER_FROM_BEGINNING=true`).** `list_topics(timeout=10)` → `re.search(CONSUMER_TOPIC_PATTERN, topic)` over the topic
names (the pattern starts with `^`, so this matches what librdkafka's regex subscription matches) → `assign()` all partitions
at `OFFSET_BEGINNING` (= log start offset, so retention-deleted segments are fine). No `commit`, no `store_offsets`.
Topics created later are not picked up (by design for a test run). No match → WARNING `no topic matches <pattern>`,
summary, exit 0.

**Stop conditions (F9).**
- `CONSUMER_EXIT_AT_END=true`: the end offset per partition is the high watermark from
  `get_watermark_offsets(tp, timeout=10)`. It is taken at start (on-demand) or in `on_assign` (group mode). A
  partition is done when the next offset to read is ≥ that end (an empty partition is done at once). The consumer
  exits 0 when all are done.
- `CONSUMER_MAX_MESSAGES` (consumed count) and `CONSUMER_MAX_SECONDS` (wall clock from start), with 0 = unlimited.
  Whichever stop condition comes first wins, and each one ends with the normal summary and exit 0.

**Exit codes.** `0` normal stop / stop condition / SIGTERM / SIGINT; `1` `CONSUMER_ON_ERROR=fail` hit or fatal client
error; `2` configuration error (missing/invalid variable, one line naming it). `BrokenPipeError` on stdout (e.g.
`| head`): stop without storing the unwritten record, exit 0 quietly.

**Run modes (F11).**
- (a) compose service `consumer` (section 5);
- (b) `docker compose run --rm --no-deps -T [-e …] consumer` = the spec's `CONSUME`. A `compose run` container does
  not take the `consumer` alias and publishes nothing, and verified that it also does not collide with the running
  service;
- (c) host: `docker run --rm --network host -e KAFKA_BOOTSTRAP_SERVERS=localhost:${KAFKA_HOST_PORT:-9092}
  -e SCHEMA_REGISTRY_URL=http://localhost:${SCHEMA_REGISTRY_HOST_PORT:-8081} … mini-data-platform-consumer` (AC15).
  This proves the EXTERNAL listener. Optional native run: `python3.11 -m venv` + `pip install -r
  consumer/requirements.txt` + `python -m consumer` from the repo root (documented, not required: host Python 3.15
  has no cp315 wheels).

**Throwaway groups.** AC11 uses `CONSUMER_GROUP_ID=t3-latency-<n>`. `make test` must delete such a group afterwards
(`kafka-consumer-groups.sh --delete --group …`), otherwise `--list` collects one group per run for 7 days.

### 4. Output, encoding, masking, env variables (KA3, KA4, KA5)

- **Json** (`consumer/render.py`): `json.dumps(record, ensure_ascii=False, separators=(",", ":"), allow_nan=False)`,
  built in the exact K3 order (insertion order, no `sort_keys`). Envelope fields 12–19 are emitted in **K3 order**
  (`op, before, after, source, ts_ms, ts_us, ts_ns, transaction`), not in writer order. The writer order is `before,
  after, source, transaction, op, ts_ms, ts_us, ts_ns` (probe). Unknown extra envelope fields follow in writer order
  (K3 #20). Kafka `headers()` returns `None` for our messages (probe), which becomes `[]`.
- **Pretty** exactly per K6. `commit=`/`kafka_ts=` use our own `strftime` with 3 fraction digits.
- **Encoding / flushing (KA4):** at start `sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)` and the
  same for stderr (this also covers a native host run with another locale). Each record is one `write` of the line plus
  `\n`. In the image: `ENV PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8 LANG=C.UTF-8` (the base image already has
  `LANG=C.UTF-8` and `sys.stdout.encoding == "utf-8"`, verified; set explicitly anyway).
- **stdout vs stderr (F5):** records → stdout only. `logging` → stderr, format `%(asctime)s %(levelname)s
  %(message)s` with ISO UTC time (K7). No row value or raw payload in any log line. The binding K7 wording is used
  verbatim.
- **Masking (KA3):** key = `secrets.token_bytes(32)` at process start, never logged, no env variable, no new secret.
  Mask = `"***" + hmac.new(k, value.encode("utf-8"), hashlib.sha256).hexdigest()[:8]`. Non-string values are masked
  on their `str()`. `null` stays `null`.
- **Env variables (KA5) – the spec names are final, nothing renamed:**

| Variable | Required | Default | Valid values |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | yes | – | `host:port[,host:port]` |
| `SCHEMA_REGISTRY_URL` | yes | – | `http(s)://host:port` (no trailing `/` needed; strip it) |
| `CONSUMER_TOPIC_PATTERN` | no | `^shop\.public\..+` | regex; must start with `^` (librdkafka regex rule), else exit 2 |
| `CONSUMER_GROUP_ID` | no | `shop-cdc-printer` | non-empty |
| `CONSUMER_AUTO_OFFSET_RESET` | no | `earliest` | `earliest` \| `latest` |
| `CONSUMER_FROM_BEGINNING` | no | `false` | `true` \| `false` (case-insensitive) |
| `CONSUMER_EXIT_AT_END` | no | `false` | same |
| `CONSUMER_MAX_MESSAGES` | no | `0` | integer ≥ 0 |
| `CONSUMER_MAX_SECONDS` | no | `0` | integer ≥ 0 |
| `CONSUMER_OUTPUT` | no | `pretty` | `pretty` \| `json` |
| `CONSUMER_ON_ERROR` | no | `skip` | `skip` \| `fail` |
| `CONSUMER_MASK_PII` | no | `false` | `true` \| `false` |
| `LOG_LEVEL` | no | `INFO` | `DEBUG` \| `INFO` \| `WARNING` \| `ERROR` |

  As in the simulator, an empty string means unset. The parsed config is a frozen dataclass, logged once at INFO at
  start (bootstrap, SR URL, pattern, group, mode, output, mask, client + librdkafka + fastavro versions). There are no
  secrets to hide.

### 5. Compose service `consumer`

```yaml
  consumer:
    <<: *service-defaults                      # restart: unless-stopped, network platform
    build:
      context: ./consumer
    depends_on:
      kafka:            {condition: service_healthy}
      schema-registry:  {condition: service_healthy}   # NOT connect: the pattern subscription picks topics up later (F11)
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:29092
      SCHEMA_REGISTRY_URL: http://schema-registry:8081
      # Run-mode variables are fixed for the long-running service, so a value in .env can never turn it into a
      # one-shot (EXIT_AT_END=true + restart policy = endless re-print loop). `compose run -e` still overrides them.
      CONSUMER_FROM_BEGINNING: "false"
      CONSUMER_EXIT_AT_END: "false"
      CONSUMER_MAX_MESSAGES: "0"
      CONSUMER_MAX_SECONDS: "0"
      CONSUMER_ON_ERROR: skip                  # `fail` + restart policy would crash-loop on one poison message
      # Presentation / identity: overridable from the shell or .env, empty = code default.
      CONSUMER_OUTPUT: ${CONSUMER_OUTPUT:-}
      CONSUMER_MASK_PII: ${CONSUMER_MASK_PII:-}
      CONSUMER_TOPIC_PATTERN: ${CONSUMER_TOPIC_PATTERN:-}
      CONSUMER_GROUP_ID: ${CONSUMER_GROUP_ID:-}
      CONSUMER_AUTO_OFFSET_RESET: ${CONSUMER_AUTO_OFFSET_RESET:-}
      LOG_LEVEL: ${LOG_LEVEL:-}
    mem_limit: 256m
    healthcheck:
      test: ["CMD", "python", "-c", "import os,sys,time; sys.exit(0 if time.time()-os.path.getmtime('/tmp/heartbeat')<30 else 1)"]
      interval: 15s
      timeout: 5s
      retries: 3
      start_period: 30s
    stop_grace_period: 15s
    logging:
      driver: json-file
      options:
        max-size: "10m"
        max-file: "3"
```

- **No** `ports`, **no** `container_name`, **no** volume (no state: offsets live in `__consumer_offsets`, the schema
  cache is in memory), **no** bind mount.
- **Healthcheck:** a heartbeat file `/tmp/heartbeat` touched at least every 5 s by the poll loop (`poll(1.0)` returns
  also when idle) **and** by the SR backoff loop. An SR outage is a wait, not a hang, so the consumer does not flap to
  unhealthy during AC22. It is unhealthy only when the loop is really stuck (no touch for 30 s). Same pattern as the
  simulator (ADR 0001), so no extra tool is needed. The image repeats it as `HEALTHCHECK` (compose wins). A
  broker/group check in the healthcheck was rejected: it would need a client call per probe, and "broker down" is the
  broker's health, not the consumer's.
- **Log rotation (F15, AC21):** `json-file`, explicit (independent of the daemon default), 10 MB × 3 = at most 30 MB
  per container, roughly the last day of pretty output at 60 events/min. This bounds the PII copy (R5). Other services
  keep the daemon default in Task 3. Moving `logging` into the `x-service-defaults` anchor is a Task 6 item.
- **Resources:** `mem_limit: 256m` (N5). Expected RSS: about 60–90 MB idle and < 150 MB during a from-beginning read
  (prefetch capped at 16 MB). Measured in AC20. No CPU limit (none of the other services has one; Task 6 decides).
- **Lifecycle:** Python is PID 1 (exec-form `CMD`). SIGTERM/SIGINT set a flag, and the loop ends within one `poll`
  timeout (≤ 1 s) or one backoff check. Then commit, `close()`, summary, exit 0 – well inside `stop_grace_period: 15s`
  (AC13 needs < 10 s).
- **Startup order:** kafka → schema-registry → consumer (in parallel with connect). On a clean start the topics
  appear when the connector snapshots, and the consumer is assigned within ≤ 15 s plus a rebalance (AC18 ≤ 3 min).

### 6. Code layout and the contract between the builders

```
consumer/                         # importable package `consumer` (same pattern as `simulator/`)
  __init__.py
  __main__.py                     # python -m consumer → app.main()
  config.py                       # env → frozen dataclass, validation, exit 2
  wire.py                         # 5-byte Confluent header (KA1)
  registry.py                     # stdlib SR client, cache by id, 404 vs retry/backoff
  decode.py                       # fastavro schemaless_reader + logical readers (KA2) + envelope detection (K4.1)
  render.py                       # json (K3) / pretty (K6) / masking (K5) / raw-bytes rule (K8.3)
  app.py                          # client config, subscribe/assign, loop, stop conditions, signals, heartbeat, summary
  tests/__init__.py, tests/test_*.py   # unittest only, offline (fake SR, hand-built Confluent frames via fastavro writer)
  requirements.txt                # the 2 pins of section 1
  README.md                       # run modes, env table, output formats, native venv (optional), tests
  Dockerfile                      # devops
  .dockerignore                   # devops: __pycache__/, *.pyc, README.md (tests stay IN the image: AC17 runs them there)
```

Module names inside `consumer/` are a recommendation. The data-engineer may split them differently. The **contract**
that both builders follow (so they can work in parallel) is fixed:

| Contract item | Value |
|---|---|
| Base / user | `FROM python:3.11.18-slim-trixie`; non-root `useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin cdc`; `USER 10001` |
| Paths | `WORKDIR /app`; `COPY requirements.txt /app/requirements.txt` first (layer cache), then `COPY . /app/consumer/` |
| Install | section 1 (`--only-binary=:all:`) |
| Env in image | `PYTHONUNBUFFERED=1`, `PYTHONIOENCODING=utf-8`, `LANG=C.UTF-8`, `PYTHONDONTWRITEBYTECODE=1`, `PIP_DISABLE_PIP_VERSION_CHECK=1`, `PIP_NO_CACHE_DIR=1` |
| Entrypoint | exec form `CMD ["python", "-m", "consumer"]` (no `ENTRYPOINT`, so `--entrypoint python … -m unittest` works, AC17) |
| Tests | `docker compose run --rm --no-deps --entrypoint python consumer -m unittest discover -s consumer/tests -t . -v` (run from `/app`) and on the host from the repo root with the same `-s consumer/tests -t .` |
| Heartbeat | `/tmp/heartbeat`, touched ≤ every 5 s while running |
| Exit codes / signals | section 3 |
| Env names | section 4 |

### 7. F10 – Schema Registry memory headroom; Kafka/SR hardening scope

- **SR stays `mem_limit 768m`, heap `-Xms256m -Xmx256m`.** No change to the `schema-registry` service.
- **No JVM is `exec`'d inside the `schema-registry` container any more** (O3.1). Every `kafka-avro-console-consumer` /
  `kafka-avro-console-producer` call (Task 2 AC22 `AVRO()` helper and the second call around line 339 in
  `infra/smoke_test.sh`, README runbook "Read a topic", Task 3 AC14 step 2) uses:
  ```
  $COMPOSE run --rm --no-deps -T --entrypoint timeout schema-registry <sec> kafka-avro-console-consumer \
      --bootstrap-server kafka:29092 --property schema.registry.url=http://schema-registry:8081 …
  ```
  (producer: `--entrypoint kafka-avro-console-producer`, no `timeout` needed for stdin input). The URL changes from
  `localhost:8081` to `schema-registry:8081` because the tool no longer runs next to the server. The tool JVM gets
  the service's `SCHEMA_REGISTRY_HEAP_OPTS` (256 MB) inside its **own** 768 MiB cgroup. Read-only `curl` calls
  (`SR_GET`, `make subjects`) stay as `exec` (curl, not a JVM).
- **Target:** SR peak during `make test` ≈ 360–400 MiB of 768 (< 90 %, AC20). The data-engineer records the
  `docker stats` peak in the handover.
- **Kafka:** no change. Single-node KRaft, listeners, RF 1, `auto.create.topics.enable=false` and the 512 MB heap are
  proved by AC2–AC4/AC15, not rebuilt. Kafka CLI calls keep `-e KAFKA_HEAP_OPTS=-Xmx128m` (`KCLI`). Group offset
  retention stays at the broker default (7 days, runbook note).
- **Schema Registry:** no change. Global `BACKWARD` is proved by AC5 (`is_compatible:false`) and AC14 (compatible
  v2 gets a new id). Per-subject overrides, auth, TLS/SASL/ACLs, Kafka UI and metrics stay out of scope (F15, Q8).
- **Verified for AC14 / R9:** `kafka-console-producer.sh` in 3.7.2 supports `--property null.marker=…` (help text
  checked in the running broker), so the tombstone step works as written. No Python producer is needed.

### 8. File ownership for Build (parallel, no shared file)

| Owner | Files (create/modify) | Not allowed to touch |
|---|---|---|
| **data-engineer** | `consumer/**` **except** `Dockerfile` and `.dockerignore` (code, `tests/`, `requirements.txt`, `README.md`); `infra/smoke_test.sh` (Task 3 section with AC2–AC8, AC11, AC20, F10 change of the AVRO helpers, cleanup of throwaway groups); any new test helper script under `infra/` (e.g. `infra/t3_*.sh`, if they want to split the AC14 scenario out of `smoke_test.sh`) | compose, Makefile, root README, `.env.example`, Dockerfiles |
| **devops-engineer** | `consumer/Dockerfile`, `consumer/.dockerignore`, `docker-compose.yml` (`consumer` service exactly as section 5, header comment), `Makefile` (`consume`, `consume-json`, `consumer-logs`, `groups`, `consumer-test` = AC17 command), `README.md` (root: Task 3 section "Read the CDC events", runbook items of block 5, the F10 change in "Read a topic", Deploy-from-scratch RAM line + consumer, Task 3 checklist tick), `.env.example` (commented optional `CONSUMER_*` block, no new required variable) | `consumer/*.py`, `consumer/tests/`, `consumer/requirements.txt`, `infra/` |

Integration point: the contract table in section 6. The data-engineer can run the code natively (a python 3.11
container with the requirements and a bind mount) until the devops image exists. Devops can build the image against a
stub `__main__.py` that only touches the heartbeat, but must not commit the stub. Whoever finishes last runs AC1/AC17.
Both append their own entry to `docs/agent-log.md` (re-read the file right before editing; Task 2 had concurrent-append
collisions).

## Verified versions

All checked on 2026-11-26.

| Component | Version / tag | Source (link) |
|---|---|---|
| Python base image | `python:3.11.18-slim-trixie`, index digest `sha256:61e01f72680f86a5279ad510818ab7b2ee9f049822589d4e34e33e044360356c` (`docker manifest inspect` OK, amd64 + arm64 manifests; `sys.version` 3.11.18, `LANG=C.UTF-8`, stdout encoding `utf-8`) | https://hub.docker.com/_/python/tags?name=3.11.18-slim-trixie |
| confluent-kafka | `2.16.2` (2026-11-18, latest stable; `4.4.0b1` is a beta and is not used). `requires_python >=3.9`; base install deps: only `typing-extensions` for Python < 3.11. Wheel `cp311-manylinux_2_28_x86_64` sha256 `f4cae8bc8e5208def5cfe9ac07b85c934c07e5424011608b3bac713cbcc82c3e` (aarch64 `dc47a5ce6e228f04f0e38841de50cf779e7934009d9746f4cbf7bbc06ca027fc`). Bundled librdkafka `2.16.0` | https://pypi.org/project/confluent-kafka/2.16.2/ |
| confluent-kafka broker compatibility, bundled librdkafka, Linux wheels x86_64/arm64 | "compatible with Kafka brokers version 0.8 and later" | https://docs.confluent.io/kafka-clients/python/current/overview.html |
| librdkafka properties used | `topic.metadata.refresh.interval.ms` (default 300000), `queued.max.messages.kbytes` (65536), `enable.auto.offset.store` (true), `enable.auto.commit` (true), `auto.commit.interval.ms` (5000), `group.protocol` (classic; default to change), `allow.auto.create.topics` (false), `session.timeout.ms` (45000), `max.poll.interval.ms` (300000) | https://github.com/confluentinc/librdkafka/blob/v2.16.0/CONFIGURATION.md |
| fastavro | `1.13.1` (2026-10-08, latest). `requires_python >=3.11`, no install deps. Wheel `cp311-manylinux…_2_28_x86_64` sha256 `950f2e260f65c7e6135288c142b078d06d2f1c90fc52f91a14c08e5f8811bf06` (aarch64 `a1b96aceb181a699dcadd1b0dad7026047ee62f606d1df36ca5a52acd4fe9dc3`). `schemaless_reader(fo, writer_schema, reader_schema=None, return_record_name=False, …)` | https://pypi.org/project/fastavro/1.13.1/ ; https://fastavro.readthedocs.io/en/latest/reader.html |
| fastavro custom logical readers | `fastavro.read.LOGICAL_READERS["<avro type>-<logical type>"]`; built-in keys `bytes-decimal`, `fixed-decimal`, `int-date`, `int-time-millis`, `long-time-micros`, `long-timestamp-millis`, `long-timestamp-micros`, `long-local-timestamp-millis`, `long-local-timestamp-micros`, `string-uuid` (override verified to work with the C extension) | https://fastavro.readthedocs.io/en/latest/logical_types.html |
| kafka-python (option O1.2, not used) | `3.0.13` (2026-11-06, pure Python) | https://pypi.org/project/kafka-python/3.0.13/ |
| Kafka broker | `apache/kafka:3.7.2` (unchanged, ADR 0002); `kafka-console-producer.sh` supports `null.marker` | ADR 0002 |
| Schema Registry | `confluentinc/cp-schema-registry:7.7.13` (unchanged, ADR 0002); API `GET /schemas/ids/{id}` | https://docs.confluent.io/platform/7.7/schema-registry/develop/api.html |
| Confluent wire format | byte 0 magic `0`, bytes 1–4 schema id big-endian, then AVRO binary | https://docs.confluent.io/platform/7.7/schema-registry/fundamentals/serdes-develop/index.html#wire-format |

## 9. Rulings on KA1–KA5 and on the modeler issues

| # | Ruling |
|---|---|
| KA1 | **Accepted.** Own header parser (ids for K3 #7/#10), fastavro `schemaless_reader` with the writer schema and no reader schema, unions unwrapped by default (`return_record_name=False`). Proved live |
| KA2 | **Accepted, decided:** custom fastavro logical readers return the K8.2 strings, schema-aware (millis 3 digits, micros 6). Bytes → hex and non-finite floats → strings in the renderer. `allow_nan=False` |
| KA3 | **Accepted.** Per-process `secrets.token_bytes(32)` HMAC-SHA256 key, first 8 hex chars, no env variable, never logged |
| KA4 | **Accepted.** `PYTHONIOENCODING=utf-8`, `LANG=C.UTF-8`, `PYTHONUNBUFFERED=1` in the image, plus `sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)` in code |
| KA5 | **Accepted.** The spec names are final (section 4). No rename, so no change to the record shape |
| I1 | already resolved by the orchestrator (AC9 greps `"key":{"product_id":7}`) |
| I2 | **resolved by the architect** in the AC14 expected output (section 11) |
| I3, I5 | agreed, no change |
| I4 | agreed: the Task 3 section of `smoke_test.sh` uses the default pattern, so `JSTAT` sees only `debezium` records. If an engineer adds a non-default pattern, they filter on `value_format == "debezium"` |
| MR6 | carried to Task 4 (Spark must split by `kafka_value_schema_id` or decode per id). Noted here so the Task 4 architect sees it |

## 10. Probe results (live stack, read-only, 2026-11-26)

These ran in throwaway `python:3.11.18-slim-trixie` containers on the compose network with the two pinned packages.
They used `assign()` without commits. One regex-subscribe probe group was created and then deleted with
`kafka-consumer-groups --delete`. Nothing was produced, and no service was restarted.

| Check | Result |
|---|---|
| Install of the 2 pins | OK from wheels, no compiler |
| `Consumer` without `group.id` | `ValueError: Failed to create consumer: group.id must be set` → O4 placeholder group |
| `assign()` + fetch + `committed()` | group **not** listed by `kafka-consumer-groups --list` → on-demand mode leaves no trace |
| Regex `subscribe(["^shop\.public\..+"])` | assigned `shop.public.{customers,orders,products}` after 0.5 s; heartbeat topic not matched |
| Watermarks | log start 0 on all 3 topics (customers 385, orders 4304, products 345 messages at probe time) |
| Frames | value magic 0, value ids 4 (products) / 6 (orders); key ids 3 / 5 → ids differ between key and value, as K3 assumes |
| Decoded value | plain values, no union wrappers, `unit_price` `"24.99"`, `weight_kg` `"0.095"`, snapshot timestamps `"2024-01-15T09:00:00.000000Z"` |
| Envelope writer order | `before, after, source, transaction, op, ts_ms, ts_us, ts_ns` |
| `source` writer order | `version, connector, name, ts_ms, snapshot, db, sequence, ts_us, ts_ns, schema, table, txId, lsn, xmin` = K3 #15 (the *(verify)* item is confirmed) |
| Headers | `None` → `[]` (K3 #5 *(verify)* confirmed) |
| Kafka timestamp | type 1 = CreateTime |
| fastavro logical types (default) | `Decimal`, `date`, aware `datetime` (UTC) / naive for `local-*`, `time`, `UUID` → hence KA2 overrides |
| Logical reader override | `LOGICAL_READERS["long-timestamp-millis"]` override is used by the C reader |
| `compose run` of a service | DNS aliases = container name + id only (not the service name), no port bindings, own `mem_limit` |

## Consequences

**Easier:**
- Two Python dependencies, both wheels, both verified on the pinned base.
- Decoding is fully under our control: ids, unions, logical types, 404 vs. outage. Task 4 Spark repeats the same
  5-byte header logic, and this consumer is its test oracle (K11).
- Test runs never move the service group (O4).
- SR no longer risks OOM from test tools.
- The consumer picks up new CDC topics within about 15 s without a restart.

**Harder / watch out:**
- `group.id` is mandatory in confluent-kafka, so the `.adhoc` placeholder must never be committed. The builder
  checks after AC7 that `kafka-consumer-groups --list` shows no `*.adhoc` group.
- Pattern rule: `CONSUMER_TOPIC_PATTERN` must start with `^`. Otherwise librdkafka treats it as a literal topic
  name. Config validation enforces this.
- `LOGICAL_READERS` is process-global: the overrides are registered once in `decode.py`, and tests import that module.
- A long SR outage (> 300 s) makes the consumer leave and rejoin the group. No loss, possible re-prints.
- The Task 2 `AVRO()` helper now starts a container per call (+1–2 s each).

**Builders must follow:** sections 1–8 exactly (pins, client properties, env names, compose block, contract table,
ownership). No `[avro]`/`[schemaregistry]` extras. No JVM `exec` inside `schema-registry`. No published port, no
volume and no bind mount for the consumer.

**Rollback:** the consumer is additive. Removing the `consumer` service, `consumer/`, the Makefile targets and the
Task 3 section of `smoke_test.sh` restores Task 2. The only broker-side trace is the group `shop-cdc-printer` in
`__consumer_offsets`. Remove it with `kafka-consumer-groups.sh --delete --group shop-cdc-printer` (service stopped),
or it expires after 7 days. The F10 helper change can be reverted to `exec` independently.

## 11. Spec edits made by the architect (wording only, logged in `docs/agent-log.md`)

| Where | Change |
|---|---|
| AC14 step 2 | the AVRO producer runs as a one-shot `docker compose run --rm --no-deps -T --entrypoint kafka-avro-console-producer schema-registry …` with SR URL `http://schema-registry:8081` (section 7), instead of SR `http://localhost:8081` |
| AC14 step 3 | `*(verify null.marker in 3.7)*` → verified |
| AC14 expected output | modeler issue I2: the records are described with the K3 fields (`"value_format":"avro"`, `"value":{"id":…}`, `"note"` inside `value`, tombstone `"key_format":"raw_utf8","key":"k1"`), and the ERROR line uses the K7 reason `magic byte 110 != 0` |
| R9 | marked resolved (`null.marker` exists in 3.7.2) |
| K3 #5 / #15 | *(verify)* marked as verified by the architect's probe (headers `[]`, `source` order as listed) |
| Issue I2 | marked resolved |
| DoR | ADR 0003 item ticked |
