# Task 3 – Code review (Kafka + Schema Registry verification, Python AVRO consumer)

| | |
|---|---|
| Reviewer | `code-reviewer` (independent; did not write the code), 2026-11-26 |
| Scope | `git diff main...HEAD` (be6d4d8 spec, ca943f1 design, 3363fa4 + c81818e build): `consumer/**`, `docker-compose.yml`, `Makefile`, `.env.example`, `README.md`, `infra/smoke_test.sh`, `infra/t3_ac14.sh` |
| Checked against | `docs/specs/task-3.md` (F1–F15, K1–K12, AC1–AC22, N1–N7), ADR 0003 §1–§8, CLAUDE.md conventions |

## Verdict: **REQUEST CHANGES** (1 blocking, 7 nits)

The build follows ADR 0003 closely. The header parser is `>BI` (unsigned magic, unsigned big-endian id). The SR
client separates 404 (decode error, not cached) from refused/timeout/5xx/429 (backoff 1…30 s, forever, with
heartbeat and stop checks). Decoding uses the writer schema only, unions come back unwrapped, and the logical readers
return the K8.2 strings. Json is built in K3 order with compact separators and `ensure_ascii=False, allow_nan=False`.
Pretty output follows K6: 8-character labels, a type-aware `u` diff over `after` in writer order, the full images on
an op/image mismatch, and `""`/`"null"` quoting. Masking (K5) is applied before both renderers. Offsets are stored
only after `stdout.write` (or after a skipped error), and committed on revoke and on stop. The on-demand mode uses
`assign()` with auto-commit off, never stores or commits, and uses the placeholder group `.adhoc`. Signals set a flag
that the 1 s poll loop and the 0.5 s backoff slices check. Compose matches ADR §5 exactly. F10 is respected: every
Java tool in `smoke_test.sh`, `t3_ac14.sh` and the README runs through `compose run --rm --no-deps schema-registry`,
and only `curl` is `exec`'d. The one blocking issue: a broker outage writes a flood of `ERROR` lines, which breaks
AC6 / T3-AC6 after AC22.

## Blocking
1. **`consumer/app.py:126` (+ `:103-108`): a broker outage floods the log with `ERROR` lines.** Each line is also
   duplicated as a WARNING. The `logger` property forwards librdkafka's syslog level 3 `FAIL` lines
   ("Connect … failed: Connection refused") as Python `ERROR`. `error_cb` then logs the same failure again as a
   WARNING. I reproduced it with a throwaway group-mode container (`KAFKA_BOOTSTRAP_SERVERS=kafka:29999`,
   `CONSUMER_MAX_SECONDS=8`; it never connected, so no group was created): **156 ERROR + 157 WARNING lines in 8 s**
   (~40 lines/s). During AC22 (`docker compose restart kafka`) the long-running service therefore writes hundreds of
   ` ERROR ` lines. That has three effects:
   (a) the spec's AC6 (`grep -cE ' ERROR |Traceback'` = 0) fails after AC22;
   (b) `make test` T3-AC6 (`infra/smoke_test.sh:522`) false-FAILs on every later run until the consumer container is
   recreated, because `restart kafka` keeps the consumer's log;
   (c) K7/ADR §3 reserve `ERROR` for skipped messages and treat broker restarts as transient WARNINGs, so the README
   advice "grep ERROR = a skipped message" stops being true.
   **Fix (data-engineer):** do not log transient librdkafka connection failures as ERROR. For example, attach a filter or
   adapter to the `librdkafka` logger that maps level ≥ ERROR to WARNING (fatal errors still go through `error_cb` →
   exit 1). Also drop one of the two duplicate paths, or rate-limit identical messages. Prove it with the same
   throwaway run (0 ` ERROR ` lines) and, in the release, with AC22 followed by T3-AC6.

## Nits (optional; owner in brackets)
1. `consumer/app.py:345-351`: with `CONSUMER_ON_ERROR=fail` in group mode, `close()` auto-commits the stored offsets
   of records already printed. F8/K7 say "exit 1 without commit". The behaviour is the better at-least-once choice
   (the bad message is never stored, so it is re-read), and the code comment explains it. Align the wording in F8/K7
   and `consumer/README.md` ("commits printed records, never the failing one"). [analyst / data-engineer]
2. No Makefile target for `infra/t3_ac14.sh` (AC14). Add `make test-ac14` (or similar) so the release runbook does
   not need a raw `bash` path. [devops-engineer]
3. `SMOKE_T3_LATENCY_SEC` (default 90) is documented only in the `smoke_test.sh` header. Add it to the README next
   to `SMOKE_MIN_STREAM_SEC`. [devops-engineer]
4. `infra/smoke_test.sh:585-596`: if the run is interrupted during the 90 s T3-AC11 read, the throwaway group
   `t3-latency-*` is left behind (the EXIT trap does not delete it). Also delete it in the trap. [data-engineer]
5. `infra/smoke_test.sh` sampler: `kill "$STATS_PID"` kills the subshell but not a running `docker stats`/`sleep`
   child. That child exits within about 2 s, so this is harmless. `pkill -P "$STATS_PID"` would make the stop clean. [data-engineer]
6. `consumer/processor.py:143-149`: `transaction` (and `op`/`source`) are emitted as `null` when the writer schema
   lacks them. Only `ts_us`/`ts_ns` are omitted. K3 allows this, but a short comment would make the asymmetry intentional. [data-engineer]
7. `consumer/registry.py:242-244`: the body of the `HTTPError` response is not closed (a ResourceWarning under `-W
   error`). Use `exc.close()`. [data-engineer]

## Acceptance criteria (reviewer evidence on the live stack; no service restarted, no data written)
| AC | Result | Evidence |
|---|---|---|
| 1 | PASS | 6 services `(healthy)`; `config --images` has no `latest`/bitnami (local builds as in Task 2); `FROM python:3.11.18-slim-trixie`; 2 `==` pins; image files identical to HEAD |
| 2–5, 7, 8, 11, 19, 20 | NOT TESTED by me (author: `make test` ALL PASS, SR peak 391 MiB = 50.9 %) | `make test` writes the Task 2 fixture rows, so I did not run it; I reviewed the T3 section (anchored ends, `.adhoc` check, group cleanup, per-container peak). Live: SR 393 MiB / 768, consumer 23 MiB |
| 6 | PASS now / **FAIL after AC22** (blocking 1) | service printing all 3 topics, 0 ERROR/Traceback lines today |
| 9, 12, 15, 18, 22 | NOT TESTED | release scope (stop/restart/clean start); code paths reviewed |
| 10 | PASS | on-demand pretty read: SNAPSHOT/INSERT/UPDATE/DELETE samples correct (`stock_qty: 0 -> 134, is_available: false -> true`; DELETE with full `before`; `city` plain) |
| 13 | PASS (on-demand container) | `docker stop` of a throwaway on-demand run: 0.58 s, exit 0, `received SIGTERM` + summary; no `.adhoc` group left |
| 14 | NOT TESTED by me (author: PASS) | creates a topic and a subject; script reviewed: EXIT trap cleans up on failure, INT and TERM (checked bash trap behaviour) |
| 16 | PASS | `KAFKA_BOOTSTRAP_SERVERS=` → rc=2, `invalid configuration: KAFKA_BOOTSTRAP_SERVERS is required but not set`; address grep empty |
| 17 | PASS | `make consumer-test`: 45 tests OK (header, cache, 404, retry/stop, unions, logical types, r/c/u/d, tombstone, masking, store-after-print, on-demand never stores) |
| 21 | PASS | `unless-stopped`, `platform` network, no ports/container_name/volumes, json-file 10m×3, mem 256 MiB, uid 10001 |
| K5 | PASS | `CONSUMER_MASK_PII=true` → `first_name: ***d48c095e …`, `city` raw |

## What I verified and how
I read every changed file. I compared the compose service with ADR §5 and the consumer code with K3–K9 and ADR
§2–§4. I ran `docker compose config -q`, `config --images`, `make consumer-test`, a `docker inspect` of the
service, two on-demand reads (pretty and masked), one SIGTERM test and one unreachable-broker test (throwaway
containers, `--rm` or removed). Afterwards `kafka-consumer-groups --list` showed only `shop-cdc-printer`. I did not
read `.env`, did not run `make test`, `t3_ac14.sh` or `down`, and did not restart any service.

## Re-review round 2 (diff `352998e..632d284`), 2026-11-26

### Verdict: **APPROVE** (0 blocking, 1 nit)

| Round 1 item | Status | Evidence |
|---|---|---|
| B1 ERROR flood on broker outage | **FIXED** | `consumer/app.py`: `LibrdkafkaLog` sends every librdkafka log line to DEBUG only. `error_cb` is now the only WARNING path, rate-limited by `RepeatLimiter` (1 per error code per 60 s, with a suppressed count on the next line). A fatal error sets the flag and the loop logs one ERROR and exits 1. Per-message errors use the same limiter. My probe with the same throwaway container (`kafka:29999`, 8 s, group `t3rev-noconnect2`, never created): **ERROR=0, WARNING=2** (connection refused + "1/1 brokers are down"), round 1 had 156/157. With `LOG_LEVEL=DEBUG`, 78 `DEBUG FAIL` lines in 4 s, so the raw lines are still available. 3 new unit tests |
| N1 fail-mode commit wording | FIXED | F8 and K7 in the spec, the `consumer/README.md` env table and the code comment now say: printed records are committed, the failing message is not |
| N2 Makefile target for AC14 | FIXED | `make test-ac14` (+ root README runbook row) |
| N3 `SMOKE_T3_LATENCY_SEC` in README | FIXED | root README "`make test` knobs" paragraph, also explains the `T3-` prefix |
| N4 T3-AC11 group left after interrupt | FIXED | named run container `LAT_RUN`; the EXIT trap stops it first (graceful commit and leave), then `delete_group` (10 retries, "never existed" counts as deleted). The order is right: deleting first would be undone by the final commit |
| N5 sampler child orphaned | FIXED | `stop_sampler`: STOP → `pkill -P` → TERM → CONT → wait |
| N6 envelope null vs omitted | FIXED | comment in `processor.py:_add_envelope` |
| N7 HTTPError not closed | FIXED | `exc.close()` |
| Extra: console consumer `enable.auto.commit=false` | OK | `--consumer-property` is a valid ConsoleConsumer option. Without commits the random `console-consumer-*` group has no offsets and disappears once it is empty. The read logic is unchanged |

Checks: `docker compose config -q` OK; `make consumer-test` **48 tests OK**; the image files match HEAD; `kafka-consumer-groups
--list` after my probes shows only `shop-cdc-printer`; the throwaway containers were `--rm`.

**Nit (devops-engineer, optional):** the root README Troubleshooting lists `WARNING schema registry unreachable`,
but not the new `WARNING kafka client error: … (<n> similar suppressed in the last 60 s)` line. It is documented
in `consumer/README.md` only. Add one bullet: "broker down or restarting; librdkafka reconnects by itself; at most
one line per error code per minute; ERROR is never used for this".

**Release note:** the running `consumer` service container still runs the round 1 image (container image
`8be85214…` ≠ built `3f91c22d…`). The release clean start (`down -v && up -d --build`) picks up the fix. AC22
followed by T3-AC6 should be run there to prove B1 end to end.
