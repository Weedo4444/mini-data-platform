# Agent work log

Every agent appends an entry after finishing its stage. The human adds notes where an agent
was wrong and had to be corrected – this is the most valuable part for the project defence.

Format:

```
## YYYY-MM-DD <agent> – task N
- What I did
- Artefacts: paths
- Problems / mistakes and how they were fixed
- Handover to: <next agent>
```

---

## 2026-11-24 analyst – task 1
- What I did: Discover (the repo had no data, specs, ADRs or services; reviewed the course guide, lectures 1-2, and the Debezium and star-schema labs) and Specify (5-block spec with a lifecycle `NEW → PAID → SHIPPED → DELIVERED / CANCELLED`, simulation event weights and rates, 16 acceptance criteria with commands, a DoR checklist, and 6 open questions for the Head of Data).
- Artefacts: `docs/specs/task-1.md`; `data/customers.csv` (60 rows), `data/products.csv` (40), `data/orders.csv` (120; status mix 88/10/7/7/8). Mixed types: int, NUMERIC with 2 and 3 dp, boolean, timestamp, text, and NULLs in `customers.city`.
- Problems / fixes: there was no shell, so the CSVs were written by hand. I checked row counts, the status distribution and the FK ranges with regex searches, and checked the totals (`quantity × unit_price`) by hand. In the first draft of the spec, AC7 contradicted the `SIM_MAX_EVENTS=0` (= run forever) definition and the UPDATE rate was miscounted (32 → 36). Both are fixed. I avoided commas inside values so naive CSV parsing cannot break.
- Handover to: Head of Data (approval of the spec and answers to the open questions), then `data-modeler`.
- Follow-up (same day): the Head of Data answered Q1–Q6. Q1, Q2 and Q6 were approved as proposed. Q3 was approved with an added `RESET_DATA`. Q4 changed: cancellation is now an UPDATE, plus a rare time-based purge (`SIM_PURGE_AFTER_SEC`). Q5 changed: `SIM_INTERVAL_SEC`, `SIM_MAX_EVENTS` (idle instead of exit, to avoid a restart loop under `unless-stopped`) and `SIM_MODE=normal|demo`. The spec now has a "Decisions (Head of Data)" section and a single env-var table, the weights were rebalanced (35/46/8/8/3), and the acceptance criteria were extended to AC1–AC21. Spec status: READY for design.
- Follow-up 2 (same day): applied architect fixes F1–F4 from ADR 0001 §7. F1: `order_id` now comes from the identity column (AC14 now checks that the first new id after a restart is above the old max). F2: seed tables load in FK dependency order. F3: product price changes are clamped to [0.5×, 2×] of the seed price and ≥ 0.01; stock is set to 0 with 20 % probability, otherwise 1–500, and orders do not decrement it. F4: gold ignores purge deletes, to be decided in the Task 4/5 ADR. The `## Data model` section (M1–M10) was not touched.

## 2026-11-24 data-modeler – task 1
- What I did: Stage 3 Design – model. Checked that the spec has all 5 blocks and D1–D6 (complete). Checked the seed CSVs (NULLs only in `customers.city` ids 26/37/50; widest decimals 12.500 and 229.00; `is_available` consistent with `stock_qty`). Filled `## Data model` with M1–M10: logical model and cardinalities; physical PG model with PG and Spark types; generic type-inference rules (int → decimal → boolean → timestamp → text over all non-empty values, `NUMERIC(max(10,i+s), s)`, `INTEGER` with `BIGINT` range fallback, NOT NULL when no empties, mixed → TEXT + warning); PK/FK rules (first column = PK, FK by matching PK column name, topological load order, FK indexes); identity instead of `max+1` for `order_id`; REPLICA IDENTITY FULL; per-event row-change table; naming standard; source-to-target mapping up to gold; gold star schema (SCD1 dims, `dim_date` as a static calendar, `fact_orders` ignoring purge deletes); AVRO evolution table; DQ rules split between DB and simulator.
- Artefacts: `docs/specs/task-1.md` (section `## Data model`, DoR item ticked).
- Problems / fixes: found that `max(order_id)+1` (approved wording) can re-use the id of a purged order. That corrupts the CDC key history, so I recommended an identity sequence (→ ADR) and listed the wording change as issue I1 instead of editing the approved block. Found that a naive "for each CSV" alphabetical load fails on the FK to `products` (I2). Noted that gold built only from silver would understate the cancellation rate after purges (I5). Did not change any approved requirement block.
- Handover to: `data-architect` (ADR items A1–A7), `analyst` (issues I1–I5 to confirm or fix), then Head of Data approval after Design.

## 2026-11-24 data-architect – task 1
- What I did: Stage 3 Design – decision. Checked the spec (blocks 1–5, D1–D6) and the data model (M1–M10) against CLAUDE.md, the course diagram and `reference/debezium-tutorial.md`. Wrote one Task-1 ADR with separate decisions: simulator runtime (`python:3.11.18-slim-trixie`, `psycopg[binary]==3.3.9` + `typing-extensions==4.16.0`, config only from env, non-root, `PYTHONUNBUFFERED`); Postgres (`postgres:16.16-trixie`, `wal_level=logical`, `max_wal_senders=10`, `max_replication_slots=10` as in the lecturer's tutorial, plus `max_slot_wal_keep_size=1024MB` and `timezone=UTC`, a TCP `pg_isready` healthcheck, volume `pg_data`, a loopback-only port, `:?` secrets); DB interaction pattern (startup retry ~60 s then exit 1, autocommit + one `conn.transaction()` per event, guarded UPDATE, purge age rule in SQL, `sql.Identifier` only, transactional per-table create + seed, REPLICA IDENTITY FULL on every start, identity reset recipe, SIGTERM handler, heartbeat healthcheck). Ruled on A1–A5 (all accepted; A1 recipe modified), A6/A7 marked "proposed" for Tasks 2 and 4/5 (`double` rejected), and on I1–I7.
- Artefacts: `docs/adr/0001-task-1-source-db-and-simulator.md` (verdict APPROVED WITH SPEC FIXES F1–F4, owner analyst).
- Problems / mistakes and how they were fixed: all versions were checked on Docker Hub / GitHub docker-library / PyPI / PG docs, and nothing was taken from memory. The newest 16.x is 16.16 (no 16.17 exists), and both images passed `docker manifest inspect`. Found two problems in the reference material. (1) The lecturer's socket-based `pg_isready` can report healthy while the entrypoint's init-only temp server (`listen_addresses=''`) is running, so the healthcheck must use `-h 127.0.0.1`. (2) The literal M4.3 `setval(GREATEST(max, last_value))` fails on an empty table (`setval(seq,0)` is below MINVALUE), so the ADR gives a binding recipe based on `pg_sequences.last_value`. Also noted that the suffix-less `postgres:16.16` tag moves between Debian releases, so the OS suffix is pinned too, and that PG 18 changes the PGDATA/volume path.
- Handover to: `analyst` (spec fixes F1–F4), then Head of Data (Design approval), then `devops-engineer` + `data-engineer` (build per ADR 0001).
