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

## Re-review round 2 (diff `24fc83b..HEAD` = 25f07bf), 2026-11-25

### Verdict: **APPROVE** (0 blocking; round-1 blocking 1 and nits 1 and 8 resolved)

| Item | Result | Evidence |
|---|---|---|
| Blocking 1 (false PASS on old events) | **Resolved** | `smoke_test.sh` takes `T0_MS` right before the fixture. `SINCE` keeps only events with `source.ts_ms >= T0`. AC9 requires exactly `cud` for the test rows plus the price change on the u event after T0. AC8 requires a `u` after T0 per master table. AC7 requires `c`/`u` after T0. AC22 requires `c,u,d` (customers/products) and `c,u` (orders) after T0. The new LIVE check requires a `c` event for the newest PG `order_id`. **Negative test (mine):** `SMOKE_T0_MS=now+1h make test` → AC7, AC8, AC9, AC22×3 FAIL (6), `SMOKE TEST: 6 FAILED`, exit ≠ 0; AC2–AC6, AC10, AC11, LIVE still PASS as expected. **Positive (mine):** `make test` → 15/15 PASS, exit 0 (since T0: customers `c=1 u=10 d=1`, products `c=1 u=15 d=1`, orders `c=49 u=120 d=4`; LIVE order_id 3009). |
| Nit 1 (dead decode check) | **Resolved** | stderr goes to `$TMP/ac22-$t.err`, which is grepped for `Unknown magic byte / Error deserializing / SerializationException / Schema … not found`; `decode_err=[]` is shown on FAIL |
| Nit 8 (needless PUT) | **Resolved** | `cdc-ctl.sh` `config_unchanged`: GET config, normalise to sorted `"k":"v"` pairs without `name`, compare with the file. Any doubt (non-200, a backslash in either side) falls back to the PUT. I ran the same pipeline on the host: live config vs file → identical (37 pairs). busybox `sh -n` in `curlimages/curl:8.23.0` OK. The restart step still runs after a skip. On a clean start the connector does not exist yet → PUT 201, so AC17's log expectation still holds |

**New nits (optional)**
- R2-1 `smoke_test.sh` `SINCE`: a line that is neither JSON nor `key\tvalue` raises a Python error, and `sinceval` then returns empty. The checks fail closed (the `[ "" -gt 0 ]` error → FAIL), which is safe, but the message is unclear. Wrap the parse in try/except and skip the line. [data-engineer]
- R2-2 T0 uses the host clock and `source.ts_ms` uses the Postgres commit time. Both come from the same kernel clock, so this is fine on one host. Document it if the stack ever goes remote. [data-engineer]

Open round-1 nits 2–7 are unchanged (optional, not re-raised). No point was requested twice.

## Release-delta review (diff `e77891e..HEAD` = 6b4d98d, dfbb639), 2026-11-25

### Verdict: **APPROVE** (0 blocking, 2 optional nits)

| Change | Result | Evidence |
|---|---|---|
| Nit 4: `tmpfs: /kafka/config` on `connect` (`docker-compose.yml:210-215`) + Dockerfile `cp log4j.properties → config.orig` | **Resolved** | Live container: `HostConfig.Tmpfs` = `/kafka/config:uid=1001,gid=1001,mode=0755,size=16m`. `mount` shows tmpfs owned by uid 1001 (= `id` of the process). `/kafka/config` is no longer an anonymous volume (only `/kafka/data`, `/kafka/logs` remain; unused). The entrypoint copies `config.orig/*` (line 272) and re-applies `CONNECT_*`: `config.providers=env`, `group.id=shop-connect`, `offset.flush.interval.ms=10000` present. `log4j.properties` in config = config.orig (Debezium format, connector context in log lines). No state lost: configs/offsets live in `_connect-*` |
| Nit 5: Kafka healthcheck `interval: 30s`, `start_interval: 5s`, `start_period: 60s`, `retries: 4` | **OK** | `docker compose config -q` clean. Engine 29.10 / Compose 5.8 support `start_interval`; `docker inspect` shows `StartInterval: 5s`, `Interval: 30s`. Unhealthy after ~2 min of failures, which is fine for a dependency gate |
| F1: AC11 over orders events since T0, min 20 (`smoke_test.sh:374-385`); SINCE try/except (R2-1) | **Resolved** | AC11 now uses `lat_n`/`lat_p95` from `SINCE` on the AC22 read and FAILs below `SMOKE_AC11_MIN_EVENTS` (no near-empty PASS). Malformed lines are counted in `bad=` and named on stderr. AC7/AC8 messages drop the whole-topic latency. **`make test` on the post-release stack (which still holds the AC13–AC23 outage backlog): 15/15 PASS, exit 0; AC11 `p95=472 ms over 189 events since T0`**, AC7 `r=121` |
| Spec AC7/AC11 wording, CDCSTAT `$1` window + `latency_n`, clock note (R2-2) | **OK** | AC7 explains `r` (121 = 120 seed + 1 on a clean start, larger on late registration). AC11 is T0-windowed with `latency_n ≥ 20`. CDCSTAT defaults to `0`, so its other callers (AC7, AC8) are unchanged |
| README runbook | **OK** | tmpfs replaces the `--renew-anon-volumes` advice. New items: Postgres *stop* → FAILED task (`UnknownHostException`, then `make cdc-restart`), clean maintenance order (stop connect before postgres), two-generation replay numbers, measured start time (~35 s). Consistent with the release handover §8 / L2 |

The 9 ` ERROR ` lines in `logs connect` are all from 16:47–16:56, i.e. the release's intentional outage tests (AC14 SR/Kafka, AC15, AC23). The handover records 0 after the clean start. Not a finding.

**Nits (optional)**
- RD-1 `infra/smoke_test.sh:35-54`: the comment says the helpers are "verbatim" from the spec, but the spec's `CDCSTAT` now takes a `$1` window and prints `latency_n`. The smoke copy does not (it uses `SINCE` for AC11). Sync the copy or reword the comment. [data-engineer]
- RD-2 `docker-compose.yml` `connect`: the unused anonymous volumes `/kafka/data` and `/kafka/logs` from the base image still pile up on every recreate (`docker volume prune` cleans them). Cosmetic. [devops-engineer]
