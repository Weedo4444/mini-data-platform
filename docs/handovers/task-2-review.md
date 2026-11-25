# Task 2 – Code review (Debezium CDC → Kafka in AVRO)

| | |
|---|---|
| Reviewer | `code-reviewer` (independent; did not write the code), 2026-11-25 |
| Scope | `git diff main...HEAD` (ed4c3f8 spec, f93b65d design, 550bdb2 spec remarks, 7e95343 build); focus on `connect/`, `docker-compose.yml`, `infra/smoke_test.sh`, `Makefile`, `.env.example`, README runbook |
| Checked against | `docs/specs/task-2.md` (F1–F14, AC1–AC23, E1–E10, D1–D10), ADR 0002 §1–§8, CLAUDE.md conventions and pitfalls |

## Verdict: **REQUEST CHANGES** (1 blocking, 8 nits)

The build follows ADR 0002 closely. `shop-postgres-cdc.json` contains exactly the 37 properties of ADR §5, with the same values.
There is no unwrap SMT, no routing and no producer override, and the credentials are `${env:…}` placeholders (GET
config shows `${env:POSTGRES_PASSWORD}`). `jars.lock` is byte-identical to the ADR list (empty `diff`). The Dockerfile
enforces `sha256sum -c`, the jar count (31) and the class check, and the jars sit in their own plugin dir
(`/kafka/connect/confluent-avro-converter`, 31 files). Compose matches ADR §3/§4/§5/§8: tags pinned, one network,
anchor, healthchecks with the correct `depends_on` conditions, `mem_limit`s, loopback ports, `:ro,z`, connect-init
`on-failure:3`. `cdc-ctl.sh` is correct POSIX/busybox: every curl has a timeout, `set -e` is safe inside `if`/`||`,
exit codes are 0/1/2, and the PUT is idempotent. F13 (`all_tables`, live `puballtables=t`, 3 tables) and F14 (Debezium +
framework retries, `make cdc-restart` with `onlyFailed`) match the design. The one blocking issue is that `make test`
can report PASS while capture is dead.

## Blocking
1. **`infra/smoke_test.sh:97-115, 246-263, 284-311`: the smoke test can false-PASS on events from an earlier run.**
   AC9 takes the *last three* `cdc-test@example.com` / `SKU-9999` events in the whole topic (`tail -n 3`). AC22
   counts `c`/`u`/`d` over the whole topic. AC7/AC8 do the same. `FIXTURE_OK` only proves that psql committed, not
   that Debezium captured anything. After the first `make test` the topics keep those fixture events for 7 days
   (live: customers `c=3, d=3` after 3 runs). So a second run passes AC9/AC22 (and AC7/AC8) even if capture has
   silently stopped since then. That is exactly the D5/F13 failure mode ("task RUNNING, events filtered") that the
   test exists to catch, and AC3 cannot see it. The checks are cheap to anchor.
   **Fix:** record `T0=$(date -u +%s)000` before the fixture. For AC9, keep only test-row events with
   `source.ts_ms >= T0` and require exactly `c,u,d`. For AC22 (and AC7 `c`/`u`), also require at least one event of
   each op with `source.ts_ms >= T0` for customers/products (for orders a `c` and a `u` after T0 are enough; `d` may
   need the whole topic). Optionally add a liveness check: the newest PG `order_id` has its `c` event (the spec's
   AC14 `M` check). **Owner: data-engineer.**

## Nits (optional; owner in brackets)
1. `infra/smoke_test.sh:288` + `:305`: stderr goes to `/dev/null`, so the `Unknown magic byte|…SerializationException`
   grep runs on stdout only and can never match (dead check). Use `2>"$TMP/ac22-$t.err"` and grep that file. [data-engineer]
2. `infra/smoke_test.sh:41-43, 120`: a fixed 30 s / 20 s `timeout` reads `--from-beginning`. Near 7 days of
   retention (~600k orders events) the read may not reach the end. AC9/AC10/AC22 would then false-FAIL on missing
   recent events. Consider a `--max-messages`/end-offset approach or a longer timeout for orders. [data-engineer]
3. `docker-compose.yml:176-177`: `connect` has `build:` with no `image:`, so compose tags it
   `mini-data-platform-connect:latest`. This is not a pulled image, and AC1 explicitly allows "the locally built
   custom image". Still, `image: mini-data-platform/connect:2.7.4-cp7.7.13` would make `config --images` show a
   meaningful, non-latest tag. The simulator has the same pattern from Task 1. [devops-engineer]
4. Anonymous volumes `/kafka/config`, `/kafka/data`, `/kafka/logs` (confirmed with `docker inspect`). The entrypoint
   only *appends/replaces* `CONNECT_*` keys in `connect-distributed.properties`, so a removed variable stays active
   after recreate. This is documented in the README (`--renew-anon-volumes`). A cleaner fix is a `tmpfs:
   /kafka/config`, or adding `--renew-anon-volumes` to `make up`, so the worker config is always derived from compose. [devops-engineer]
5. `docker-compose.yml:138`: the Kafka healthcheck starts a JVM every 10 s (~64 MB, ~1–2 s CPU). That is acceptable,
   but `interval: 30s` after start would cut the cost. [devops-engineer]
6. AC3 in `make test` uses `exec connect curl localhost:8083`, so host port 8083 is not proven there. I checked it from
   the host (`curl localhost:8083/connectors?expand=status` → RUNNING). The release handover should run the
   host-side AC3/AC19 commands once. [devops-engineer]
7. Spec AC7 says "`r` ≈ 120". Live `r=1337`, because the connector was added to a stack that had already run ~43 min.
   On a clean start it should be ~120. Reword it to "`r` = `orders` rows at snapshot time" and record the clean-start
   value in the release handover. [analyst]
8. `connect/cdc-ctl.sh:116`: every `docker compose up -d` re-runs `connect-init` and re-PUTs an unchanged config. That
   is harmless (ADR §8 accepts at-least-once), but a GET-and-compare before the PUT would avoid a needless task
   restart. [data-engineer]

## Acceptance criteria (reviewer evidence on the live stack; nothing restarted or reset)
| AC | Result | Evidence |
|---|---|---|
| 1 | PASS | 5 services `(healthy)`, `connect-init Exited (0)`; `config --images`: all pinned except local build tags (nit 3); no bitnami |
| 2–8, 10, 11 | PASS | my `make test` run: ALL PASS, exit 0 (3 m 27 s); AC7 `r=1337 c=201 u=526 d=26`, p95 485 ms |
| 3 | PASS | host curl: connector + task `RUNNING`; slot `shop_cdc_slot|pgoutput|t|reserved`; converters AvroConverter (in connector config) |
| 9 | PASS (weak, see blocking 1) | `c,u,d` + price 1.23→2.34, counts `60|40` |
| 12–15, 17, 18, 23 | NOT TESTED | destructive/restart ACs, release scope; code paths reviewed (F14 retries, `PUT` idempotent, `cdc-restart`) |
| 16 | NOT TESTED (static PASS) | `publication.autocreate.mode=all_tables`; live `puballtables=t`, `pg_publication_tables` = 3 |
| 19 | PASS | `docker run --network host apache/kafka:3.7.2 kafka-topics.sh --bootstrap-server localhost:9092 --list` → 9 topics (= AC4) |
| 20 | PASS | all ports `127.0.0.1:`; spec `git grep` empty; `.env` gitignored |
| 21 | PASS with blocking 1 | runs the fixture first, PASS/FAIL per check, exit code correct |
| 22 | PASS (weak, see blocking 1) | decoded keys, named fields, decimals as strings for all 3 tables |
| N8 | PASS | 0 ` ERROR ` lines in `logs connect` |

## What I verified and how
Read every changed file. Diffed `jars.lock` against the ADR block. Checked the entrypoint's `CONNECT_*` handling and
the plugin dir inside the container. Ran `make test`, `make topics`, `make subjects`, `make cdc-status` (exit 0, RUNNING),
host curl against 8083/8081, and psql SELECTs for slot/publication. I did not read `.env`, ran no `down -v`, did not
restart services, and did not commit.
