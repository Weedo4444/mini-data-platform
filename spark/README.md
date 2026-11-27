# `spark/` – Task 4 Structured Streaming job

Spec: `docs/specs/task-4.md` (`## Data model` S1–S13 + addendum). Decisions: `docs/adr/0004-task-4-spark-structured-streaming.md`.
Operating the service (UI, reset, reading the output, RAM) is described in the root `README.md`. This file covers the code.

```
Kafka shop.public.<t> ──► changes_<t> (x3) ──► LAKE_ROOT/changes/<t>     (typed + enriched change rows, raw envelope kept)
                                       └────► LAKE_ROOT/quarantine/<t>  (S7 failures, raw bytes + reason)
LAKE_ROOT/changes/orders (file stream) ──► order_flow_1m          ──► LAKE_ROOT/agg/order_flow_1m (closed 1-min windows)
                                       └─► order_flow_1m_console  ──► console only (open windows, update mode)
```

Every query has its own checkpoint at `CHECKPOINT_ROOT/<query name>`. The unit of reset is all five queries together
(`make spark-reset`), because the order flow reads the changes files.

## Modules (`app/`, package run as `python3 -m app`, Python 3.10, stdlib + bundled pyspark only)

| Module | Responsibility |
|---|---|
| `main.py` | lifecycle: config → SR start-up wait → plans → queries; SIGTERM drain; exit codes 0/1/2 |
| `config.py` | env variables (ADR 0004 §8); empty = unset; `ConfigError` names the variable (exit 2) |
| `registry.py` | Schema Registry REST (urllib): all versions per subject at start (retry forever, wait for the subject), `/schemas/ids/<id>/versions` at runtime (5 retries) |
| `decode.py` | Confluent header (magic, big-endian id), envelope classification, `from_avro` branch per writer id, PERMISSIVE, reader = latest version |
| `typemap.py` | S5 type map: the only source of decimal precision/scale, NOT NULL columns, regexes |
| `transform.py` | S3/S4/S6/S7/S8: typed images, S7 reason key (first failing check), row image, enrichment, common block, `_kind` = change/quarantine/tombstone |
| `aggregate.py` | S9 order flow: filter c/u/d → watermark → `dropDuplicatesWithinWatermark(cdc_table, order_id, cdc_lsn)` → 1-min window |
| `writer.py` | **the one place** for root, format, path map and write mode (Task 5: `s3a://lake`, Delta, `bronze/…`, MERGE) |
| `job.py` | Kafka source options, the five queries, `foreachBatch` handlers (unknown-id rule before any write, S10 log lines, console) |
| `listener.py` | `StreamingQueryListener`: heartbeat per query (progress + idle), order-flow progress lines |
| `healthcheck.py` | compose healthcheck script (fresh start-up heartbeat, or every expected query heartbeat ≤ 60 s old) |
| `session.py` | SparkSession + the SQL confs pinned in code (UTC, ANSI off, TIMESTAMP_MICROS, 2 shuffle partitions, …) |

Rules that are easy to break:
- `ingest_ts` = `current_timestamp()` **in the streaming plan**. Spark binds it to the batch timestamp in the offset
  WAL, so a batch that re-runs after a hard kill writes byte-identical rows. Never compute it in a handler.
- A decode failure in PERMISSIVE mode is an all-null struct, so the test is `env.op IS NULL`, not `env IS NULL`.
- An unknown schema id is resolved in the handler before any write. If it is registered for the topic, the job fails
  (exit 1). The restart then rebuilds the decoder. On a 404 the message is quarantined.
- The S5 regexes run in Spark SQL `rlike` (`java.util.regex`), so they end with `\z`, not `$`. In Java, `$` also
  matches before a final newline, and Spark's cast would then trim `"19.90\n"` into a valid value.
- Graceful stop: all queries share one drain budget of 30 s. A watchdog forces exit 1 at 50 s, so Docker's SIGKILL at
  `stop_grace_period` 60 s is never reached.
- No row values in logs. The console prints only orders samples and order-flow windows, never customers.
- `spark.sql.codegen.wholeStage=false`. The decode/validate projection has about 90 fields and an 11-step S7 chain.
  Fused, it exceeds the JVM's 64 KB method limit, and Spark would log a WARN with a stack trace on every batch.
- The order-flow file source schema **includes `ingest_date`**. Without it, a clean start (empty directory) fails
  with `assertion failed: Invalid batch` as soon as the first partition directory appears.

## Tests (`tests/`, `unittest`, offline)

`make spark-test` runs `python3 -m unittest discover -s tests -t . -v` in the image (no broker, no Schema Registry).
The Confluent frames are built with Spark's own `to_avro` plus the 5-byte header, and the writer schema is the live
`shop.public.orders-value` (`tests/fixtures/orders_value.avsc`). Coverage (AC14):
- header parse (magic, 4-byte id, too short)
- two writer ids decoded into one target schema
- `city` null preserved
- decimal and timestamp casts, including the four fraction forms and the failure cases (overflow, extra digit, space
  instead of `T`, month 13)
- `d` uses `before`
- every S7 reason and its order
- S8 enrichment
- unknown id (404, other subject, new version: fail before any write)
- S9 on a real streaming file source: dedup within a batch and across batches, `r` excluded, purge ≠ cancellation,
  and the source directory empty at start
- config, the Schema Registry client and the healthcheck logic

## Live tests

- `make test`: the `T4-` section of `infra/smoke_test.sh` (T4-AC3/4/5/6/8/10/17). T4-AC3 reads only the log since
  the container's last start. T4-AC10 needs at least `SMOKE_T4_AC10_MIN_EVENTS` orders events since the test start
  (default: `SMOKE_AC11_MIN_EVENTS`, i.e. 20); lower it for a quick demo run.
- `make test-ac13`: `infra/t4_ac13.sh`. It covers schema evolution, a non-AVRO value and a tombstone on the scratch
  topic `t4test.public.orders`, with a one-shot `availableNow` run against `/data/t4test`. It cleans up after itself.
