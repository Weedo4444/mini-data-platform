# Task 4 – Code review (Spark Structured Streaming: decode, unwrap, cast, enrich, order flow)

| | |
|---|---|
| Reviewer | `code-reviewer` (independent; did not write the code), 2026-11-27 |
| Scope | `git diff main...HEAD` (7 commits, 7af033f..95b9530): `spark/**`, `docker-compose.yml`, `Makefile`, `.env.example`, `README.md`, `infra/smoke_test.sh` (T4 section), `infra/t4_ac13.sh` |
| Checked against | `docs/specs/task-4.md` (F1–F15, S1–S13, AC1–AC23, addendum), ADR 0004 §1–§14 (A1–A3), CLAUDE.md conventions |

## Verdict: **APPROVE** (0 blocking, 8 nits)

The build matches the contract. **Wire format:** `conv(hex(substring(v,2,4)))` gives an unsigned big-endian id (a test uses id 70000). Magic and length checks come first. A bad key only nulls `kafka_key_schema_id`. **Decode:** one lazy `coalesce(when(id=k, from_avro(writer_k, PERMISSIVE, avroSchema=latest)))` branch per known id. A decode failure is detected with `env IS NULL OR op IS NULL` (P1). A non-envelope id has no branch and goes to `not_envelope` (the reordering is commented). **New-id rule:** the handler checks ids before any write: 404 → quarantine (not cached), same subject → `NewSchemaVersion` → exit 1, other subject → quarantine with the second text. An SR outage gets 5 retries, then the batch fails, so nothing is skipped. All three paths are unit-tested, including "no file written". **S7:** the chain runs once into a reason key, in the right order, and `coalesce(cond,false)` stops null conditions from falling through. **Casts:** regex first, then cast. Extra digits, overflow, a space instead of `T` and month 13 all go to `cast_failed`; µs are kept for all 4 fraction forms. **S8/S9** follow the formulas: exact decimal dwell `(26,8)→(18,6)`; `is_amount_ok` compares `decimal(10,0)×(10,2)`; the order flow is `r` filtered → watermark → `dropDuplicatesWithinWatermark(cdc_table,order_id,cdc_lsn)` → window, in append mode. A purge never counts as a cancellation because `status_transition` is null for `d`. **Determinism:** `ingest_ts`/`ingest_date` are computed in the plan for both outputs. **Lifecycle:** each query has its own checkpoint; tini runs Python as PID 1; SIGTERM drains the order-flow queries first; exit codes are 0/1/2; heartbeats are written on progress and on idle. **Image:** 5 jars, `sha256sum -c`, a count check and a class-presence check. **Compose:** matches ADR §9 + A3 (`MALLOC_ARENA_MAX=2` in the image ENV, 768m). A1 is satisfied: the transform.py comment is fixed.

## Blocking
None.

## Nits (optional; owner in brackets)
1. `spark/app/main.py:31,102-112`: the drain budget is 30 s **per query**, run one after another (×5), and each `stop()` can add `stopTimeout` 30 s. That can exceed `stop_grace_period: 60s` (`docker-compose.yml:361`), and then SIGKILL causes the in-flight duplicates AC11 forbids. It is harmless at 1–4 s batches. Use one global deadline (e.g. 45 s for all queries). [data-engineer]
2. `infra/smoke_test.sh:668`: T4-AC3 greps ` ERROR ` over the **whole** container log. After a documented `ERROR new schema id …` restart, or a job restart during AC20 (allowed, RestartCount ≤ 1), every later `make test` false-FAILs until the container is recreated. This is the same class of problem as Task 3 B1(b). Count only since `.State.StartedAt` (`logs --since`). [data-engineer]
3. `infra/smoke_test.sh:710,752`: T4-AC6 counts `city IS NULL` (≥ 1) and `city = ''` (0) over **all** change rows. It does not compare the current-state null count with PostgreSQL as the AC requires, so a non-null city wrongly turned into null would pass. Use the AC6 replay query against `PSQL`, or relabel the check. [data-engineer]
4. `infra/t4_ac13.sh:43-51`: leftover topic, subject or `/data/t4test` after cleanup is printed but never fails the run, while AC13 expects "no t4test entry". Return non-zero when any leftover count is > 0. [data-engineer]
5. `spark/app/typemap.py:108,113`: the regexes end in Java `$`, which also matches **before a trailing `\n`**. I probed it in the image: `'19.90\n'` passes and casts to `19.90`, and `'…:00Z\n'` casts to a timestamp. The value stays exact, but the "contract break" guard is leaky. Use `\z`. [data-engineer]
6. `spark/app/listener.py:48`: `clear_starting()` is never called (dead code). The listener callbacks have untyped `event` parameters (CLAUDE.md asks for type hints). [data-engineer]
7. `infra/smoke_test.sh:771`: T4-AC10 reuses the Task 3 knob `SMOKE_AC11_MIN_EVENTS`. Name it in the README `make test` knobs paragraph, or give it its own knob. [data-engineer / devops-engineer]
8. ADR 0004 §8 row `SPARK_DRIVER_MEMORY` ("compose sets `1g`", line 455) and the §9 compose block (line 477) still say 1g. §14 A3 overrides them, but align the text. [architect]

## Acceptance criteria (reviewer evidence on the live stack; nothing restarted, no data written)
| AC | Result | Evidence |
|---|---|---|
| 1 | PASS | `config --images`: no latest/bitnami; `FROM spark:3.5.9-scala2.12-java17-python3-ubuntu`; jars in container: kafka/avro/token 3.5.9, kafka-clients 3.4.1, commons-pool2 2.11.1 |
| 2 | PASS | `/api/v1/applications` → `mini-data-platform-cdc-stream`; `localhost:8081/subjects` → 200 |
| 3 | PASS | 5 queries with progress lines (66/87/156/156/156); 0 `ERROR`/Traceback; `(healthy)`, RestartCount 0 |
| 4 (partial), 8 | PASS | live: orders 13 290 rows = 13 290 distinct offsets 0..13289; transitions only the 5 lifecycle values, min dwell ≥ 0.995 s; `is_amount_ok=false` 0, purge≠CANCELLED 0, `d` with transition 0 |
| 9 (shape) | PASS | `agg`: 256 rows = 256 distinct `window_start` (each window once) |
| 14 | PASS | `make spark-test`: **25 tests OK** (28 s) |
| 16 | PASS | `-e KAFKA_BOOTSTRAP_SERVERS=` → rc=2 + `config error: KAFKA_BOOTSTRAP_SERVERS is required but not set`; address/path grep in `spark/app` empty |
| 17 | PASS (spot) | live 1.146 GiB / 2 GiB = 57 %; `MALLOC_ARENA_MAX=2` in the container; author T4-AC17 58–63 % |
| 18 | PASS | `unless-stopped`, `platform`, json-file 10m×3, only `127.0.0.1:4040`, named volume, no bind mount; `config -q` OK |
| 22 | PASS | `@example.com` 0; 5 PG surnames (Bakker, Becker, Bernard, Bianchi, Cerny) 0 each |
| 23 | PASS (diff) | `git diff main...HEAD -- simulator/ connect/ consumer/ data/` empty |
| 5–7, 10–13, 15, 19–21 | NOT TESTED by me | release scope or state-changing (author reports PASS in `agent-log`); T4 smoke section and `t4_ac13.sh` reviewed for false PASSes (anchored checks, end offsets taken before the wait, exact expected lists) – see N2–N4 |

## What I verified and how
I read every changed file and compared them with S3–S10, ADR §3–§9 and §14. I ran `make spark-test`, `docker compose config -q`, `config --images`, `ps`, `docker inspect` and `docker stats`, read the live log (3 787 lines), ran read-only `spark-sql` checks on the output, ran an AC16 throwaway run, ran a regex/cast probe (N5), and diffed the running image's `/opt/spark-app` against HEAD. I did not run `make test`, `test-ac13`, `spark-reset`, `stop` or `down`.

**Release note:** the running image was built before commit 046e33d. The only difference is the comment in `transform.py:196-199`, so `make spark-test` above ran the current logic. The release clean start (`down -v && up -d --build`) rebuilds the image. Run AC11/AC12/AC15/AC20/AC21 there, and after AC20 run `make test` (see N2).

## Re-review round 2 (diff `95b9530..dcb9922`, own review file excluded), 2026-11-27

### Verdict: **APPROVE** (0 blocking, 0 new nits)

| Round 1 item | Status | Evidence |
|---|---|---|
| N1 drain budget vs grace period | **FIXED** | `main.py`: there is now one `DRAIN_BUDGET_SEC=30` deadline, set once before the loop and shared by all queries. The order-flow queries still stop first. On the first signal only, a daemon `threading.Timer(50 s)` is armed; when it fires it logs one ERROR, flushes and calls `os._exit(1)`. **Duplicate write:** on a normal stop each query is stopped between triggers, exactly as in round 1. A query is stopped mid-batch only after the shared 30 s are used up, which before meant a SIGKILL anyway; the duplicates are then byte-identical (ADR §5). So the change is strictly better. **False exit 1:** the timer is a daemon and fires only if `main()` plus the interpreter shutdown take more than 50 s. Live log of the last SIGTERM: `stop requested (SIGTERM), draining 5 queries` → `stopped cleanly` 9 ms later. After that restart, 0 ERROR lines and **0 duplicates** on all three tables (orders 14 639 rows = 14 639 distinct offsets 0..14638; customers 1 111; products 1 130) and on the aggregate (282 = 282 windows). New `tests/test_main.py`: timer armed once with 50 s < 60 s, shared budget (4 always-active queries end in < 1 s with the flow queries first), exit 2 on a config error, exit 0 on a stop during the SR wait. The timer is mocked, so no real `os._exit` runs in a test |
| N2 T4-AC3 whole-log grep | FIXED | `t4_log` uses `logs --since <State.StartedAt>` for both the progress counts and the ERROR count. Live: 0 ERROR since the last start |
| N3 T4-AC6 vs PG | FIXED | PG `city IS NULL` is read as p1, then 2 s later the end offsets are taken, then p2. The Spark current-state replay runs up to `offset < end` and must lie in [p2, p1]. That is sound: `simulator/simulation.py:159-164` only ever sets a non-null seed city, so the PG count can only go down. A capture latency > 2 s could only cause a false FAIL, never a false PASS. A missing PG value or replay result → `-ge x` errors → FAIL |
| N4 AC13 cleanup not asserted | FIXED | `exit 1` inside the EXIT trap when a topic, subject or `/data/t4test` is left over (an empty or failed check also counts as a leftover, so it fails safe) |
| N5 `$` in Java regex | FIXED | both regexes end in `\z`; it is a Python raw string passed to `Column.rlike`, so no SQL escaping is involved. The S7 test adds `"19.90\n"` and `"…Z\n"` → `cast_failed` (passes) |
| N6 dead code / untyped events | FIXED | `clear_starting` removed; callbacks typed with the PySpark 3.5 event classes (the import resolves, tests import it) |
| N7 AC10 knob | FIXED | `SMOKE_T4_AC10_MIN_EVENTS` (default = `SMOKE_AC11_MIN_EVENTS`), documented in the script header and in `spark/README.md` |
| N8 ADR §8/§9 1g | FIXED | both now say `768m` (A3) |

Checks: the built image `mini-data-platform-spark` (e7eb3048…) is identical to `dcb9922` (`app/`, `tests/` diffed) and is the image the running service uses. `make spark-test` ran **29 tests OK**. Read-only `spark-sql` duplicate and gap checks are listed above. I did not run `make test`, `test-ac13`, `stop`, `spark-reset` or `down`. The author's AC11 (2.3 s, exit 0) and `make test` ALL PASS were not re-run by me.

**Release note:** run AC11 once more in the release and record `docker inspect -f '{{.State.ExitCode}}'` = 0 and the absence of `forcing exit`. This is the only live proof that the 50 s timer never fires on a normal stop.
