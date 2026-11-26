# consumer – Task 3 Python AVRO consumer

Reads the Debezium CDC topics (`^shop\.public\..+`), decodes the Confluent wire format through Schema Registry and
prints every event, either as a readable line (`pretty`, default) or as one JSON object per line (`json`).

- Spec and binding output contract: [docs/specs/task-3.md](../docs/specs/task-3.md) (`## Data model`, K1–K12)
- Decisions (library, versions, client settings, run modes): [ADR 0003](../docs/adr/0003-task-3-kafka-schema-registry-consumer.md)
- Packages: `confluent-kafka==2.16.2` (bundled librdkafka 2.16.0) and `fastavro==1.13.1`, nothing else.

## How it decodes a message

1. **Header** (`wire.py`): byte 0 must be the magic `0`, bytes 1–4 are the schema id (unsigned, big-endian), the
   rest is the AVRO body. Same for key and value.
2. **Writer schema** (`registry.py`): `GET <SCHEMA_REGISTRY_URL>/schemas/ids/<id>`, cached per id for the life of
   the process (one HTTP call per id). `404` = decode error of that message. Registry unreachable / 5xx / 429 =
   **not** a message error: retry the same id with backoff 1, 2, 4, 8, 16, 30, 30 … s, heartbeat kept fresh,
   nothing skipped.
3. **AVRO body** (`decode.py`): `fastavro.schemaless_reader` with the writer schema and **no reader schema**, so
   unions come back as plain values and every message shows exactly the fields its own schema had. AVRO logical
   types (not used by the CDC topics today) are rendered as fixed strings (K8.2). Debezium semantic types are never
   interpreted: decimals (`"19.90"`) and timestamps (`"2026-11-25T10:01:40.5Z"`) are printed exactly as received.
4. **Record** (`processor.py`, `render.py`): K3 json record or K6 pretty line; value `null` = tombstone record;
   a key that is not Confluent AVRO is printed raw (UTF-8 or hex) with a WARNING.

## Run modes

| Mode | Command | Group / offsets |
|---|---|---|
| Service (always on) | part of `docker compose up -d`; `make consumer-logs` | group `shop-cdc-printer`, offset stored only **after** the record is written, auto-commit every 5 s + commit on stop/rebalance → at-least-once |
| On-demand (compose network) | `make consume` / `make consume-json`, or `docker compose run --rm --no-deps -T -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true consumer` | `assign()` from the log start, nothing read from or written to any group (`group.id` placeholder `<group>.adhoc` is never joined) |
| Host (EXTERNAL listener) | `docker run --rm --network host -e KAFKA_BOOTSTRAP_SERVERS=localhost:9092 -e SCHEMA_REGISTRY_URL=http://localhost:8081 -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true mini-data-platform-consumer` | as on-demand |
| Native venv (optional) | `python3.11 -m venv .venv && .venv/bin/pip install --only-binary=:all: -r consumer/requirements.txt`, then from the repo root `KAFKA_BOOTSTRAP_SERVERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 .venv/bin/python -m consumer` | needs Python 3.11 (the host's Python 3.15 has no wheels for the pinned packages) |

Records go to **stdout**, logs to **stderr**, so `make consume-json > /tmp/t3.jsonl` gives a clean JSON-lines file.

## Configuration (environment only)

An empty value counts as unset. Any invalid value → one `ERROR invalid configuration: <VARIABLE> …` line, exit 2.

| Variable | Required | Default | Valid values |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | yes | – | `host:port[,host:port]` |
| `SCHEMA_REGISTRY_URL` | yes | – | `http(s)://host:port` (a trailing `/` is stripped) |
| `CONSUMER_TOPIC_PATTERN` | no | `^shop\.public\..+` | regex, must start with `^` (librdkafka treats only such names as a regex) |
| `CONSUMER_GROUP_ID` | no | `shop-cdc-printer` | non-empty |
| `CONSUMER_AUTO_OFFSET_RESET` | no | `earliest` | `earliest` \| `latest` (only for a group without committed offsets) |
| `CONSUMER_FROM_BEGINNING` | no | `false` | `true` \| `false` – on-demand mode |
| `CONSUMER_EXIT_AT_END` | no | `false` | `true` \| `false` – exit 0 once the end offsets taken at start/assignment are reached |
| `CONSUMER_MAX_MESSAGES` | no | `0` | integer ≥ 0 (0 = unlimited) |
| `CONSUMER_MAX_SECONDS` | no | `0` | integer ≥ 0 (0 = unlimited) |
| `CONSUMER_OUTPUT` | no | `pretty` | `pretty` \| `json` |
| `CONSUMER_ON_ERROR` | no | `skip` | `skip` \| `fail` (exit 1 at the first undecodable value; in group mode the records already printed are committed, the failing message is not, so it is read again after a restart; never use `fail` for the service: restart loop) |
| `CONSUMER_MASK_PII` | no | `false` | `true` \| `false` – replaces `first_name`, `last_name`, `email` with `***<8 hex>` (HMAC with a random per-process key) |
| `LOG_LEVEL` | no | `INFO` | `DEBUG` \| `INFO` \| `WARNING` \| `ERROR` |

## Output

Pretty (one line per event; `u` shows only the changed columns):

```
shop.public.orders[0]@6014 sid=6 UPDATE   key={order_id: 2293} commit=2026-11-26T16:09:46.256Z | status: NEW -> PAID, updated_ts: 2026-11-26T16:09:43.255889Z -> 2026-11-26T16:09:46.256151Z
shop.public.orders[0]@6013 sid=6 INSERT   key={order_id: 2294} commit=2026-11-26T16:09:45.256Z | after={order_id: 2294, customer_id: 22, …}
shop.public.orders[0]@6012 sid=6 DELETE   key={order_id: 1765} commit=2026-11-26T16:09:44.256Z | before={order_id: 1765, …, status: CANCELLED, …}
```

Labels: `SNAPSHOT` (r), `INSERT` (c), `UPDATE` (u), `DELETE` (d), `TOMBSTONE`, `RECORD` (non-Debezium AVRO value).
Json: the K3 field list in this order: `topic, partition, offset, kafka_ts_ms, headers, key_format, key_schema_id,
key, value_format, value_schema_id, tombstone`, then `op, before, after, source, ts_ms, ts_us, ts_ns, transaction`
(Debezium) or `value` (other AVRO), then `consumed_ts_ms`. Compact separators, UTF-8 not escaped.

Stderr lines other tools rely on (K7, keep the wording):

```
… ERROR decode error topic=<t> partition=<p> offset=<o> part=value reason=magic byte <n> != 0
… WARNING decode error topic=<t> partition=<p> offset=<o> part=key reason=<reason> – key printed raw
… INFO schema change on <topic>: value schema id <old> -> <new>
… WARNING schema registry unreachable (<reason>), retry in <s> s
… WARNING kafka client error: <librdkafka error>   (broker unreachable/restarting; at most one per error code per 60 s,
                                                   the next one adds "(<n> similar suppressed in the last 60 s)")
… INFO summary consumed=<n> printed=<n> errors=<n> tombstones=<n> key_warnings=<n> per_topic=<topic>:<n>,…
```

Exit codes: `0` normal stop (end offsets, max messages/seconds, SIGTERM/SIGINT, closed stdout pipe), `1`
`CONSUMER_ON_ERROR=fail` or fatal client error, `2` configuration error.

## Lifecycle

- SIGTERM/SIGINT: the poll loop (1 s timeout) ends, stored offsets are committed, the consumer leaves the group,
  the summary is logged, exit 0 – about 1 s in practice.
- Healthcheck: `/tmp/heartbeat` is touched every 1–2 s (well within the 5 s contract) by the poll loop and by the Schema Registry retry
  loop; an outage is a wait, not unhealthy.
- Broker down / restarting: librdkafka reconnects by itself. Its errors are logged as WARNING only (never ERROR), at
  most once per error code per 60 s; librdkafka's own log lines are DEBUG (`LOG_LEVEL=DEBUG` shows them). Only a
  fatal client error is an ERROR and exits 1.
- New CDC topics are picked up by the regex subscription within ~15 s (`topic.metadata.refresh.interval.ms`).

## Tests (offline, no broker)

```bash
make consumer-test
# = docker compose run --rm --no-deps -T --entrypoint python consumer -m unittest discover -s consumer/tests -t . -v
```

From the repo root with a Python 3.11 venv: `python -m unittest discover -s consumer/tests -t . -v`.
The tests build real Confluent frames with fastavro's writer (the `shop.public.orders` key/value schemas in
`tests/fixtures/` were saved from the live registry), use a fake Schema Registry and fake Kafka messages, and cover
header parsing, schema cache, retry vs. skip, unions, logical types, K3/K6 rendering for every op, tombstones,
masking, config validation and the run loop (store-after-print, exit at end, on-demand never stores).

Live robustness check (scratch topic, schema evolution, tombstone, non-AVRO message; self-cleaning):
`bash infra/t3_ac14.sh`.
