# Mini Data Platform – semester project

## Goal
A mini data platform in Docker that simulates a business process and moves data end to end:

```
Python simulator → PostgreSQL → Debezium (Kafka Connect) → Kafka (+ Schema Registry)
                 → Spark Structured Streaming → MinIO (Delta Lake: bronze / silver / gold)
```

The full course guide is in `docs/TASKS.md`. The project is graded on 7 tasks (see "Tasks" below) AND on the fact that it was built by a
team of AI agents that follows the roles and handovers from the course lectures
(`reference/lecture-01-*.md`, `reference/lecture-02-*.md`).

## How we work (team of agents)
The human (repo owner) acts as **Head of Data / product owner**: approves every handover.
The main Claude session is the **orchestrator**: it never writes production code itself when a
role agent fits; it delegates to the subagents in `.claude/agents/` and passes artefacts between them.

| Stage (lecture 2) | Agent | Artefact handed over | Where it lives |
|---|---|---|---|
| 1 Discover / 2 Specify | `analyst` | Specification (5 blocks, definition of ready) | `docs/specs/task-N.md` |
| 3 Design – model | `data-modeler` | Data model + source-to-target mapping | `docs/specs/task-N.md` (Model section) |
| 3 Design – decision | `data-architect` | ADR (pattern, tools, pinned versions) | `docs/adr/NNNN-*.md` |
| 4 Build – pipelines | `data-engineer` | Code: simulator, connectors, consumers, Spark jobs | `simulator/`, `connect/`, `consumer/`, `spark/` |
| 4 Build – platform | `devops-engineer` | docker-compose, Dockerfiles, init/healthchecks, Makefile | `docker-compose.yml`, `infra/` |
| Review (code review) | `code-reviewer` | Review report: blocking / nit, verdict | `docs/handovers/task-N-review.md` |
| 5 Release / 6 Operate | `devops-engineer` | Clean-start test result, runbook | `README.md`, `docs/handovers/task-N-release.md` |

Rules (from lecture 2):
- **No handover, no next stage.** Every stage ends with a written artefact in the repo.
- Pause and ask the human for approval after Specify, after Design, and before merge.
- Small changes on a branch `task-N-<slug>`, one PR per task, nobody merges unreviewed code.
- Automation checks the rules, people (and the reviewer agent) check the logic.
- Every agent appends one entry to `docs/agent-log.md` (what it did, what went wrong, fix).
- Trivial fixes (typos, one-liners, renames) are done by the orchestrator directly, without
  delegating to role agents; still log them in docs/agent-log.md.

Use `/task N` to run the whole flow for task N; `/review` for a standalone review.

## Tasks (definition of done)
1. **Simulator → PostgreSQL**: Python reads 3 CSVs from `data/`, creates tables dynamically
   (types inferred from CSV), inserts rows, then keeps simulating the business process
   (new orders, status UPDATEs, occasional DELETE) so CDC has something to capture.
2. **Debezium**: Postgres with `wal_level=logical`; Debezium Postgres connector registered
   via Kafka Connect REST; events reach Kafka in AVRO (or JSON – see ADR).
3. **Kafka + Schema Registry**: single-node KRaft broker (course diagram says single node),
   Schema Registry, Python consumer that decodes messages and prints them.
4. **Spark**: Structured Streaming job reads the CDC topics, deserializes, unwraps the Debezium
   envelope, performs a transformation (types, enrichment, aggregation).
5. **MinIO + Delta**: Spark writes Delta tables to `s3a://lake/...`; README explains how to read them.
6. **Automation & reliability**: `docker compose up -d` from a clean machine brings up everything,
   including bucket creation and connector registration; healthchecks, named volumes,
   one network, checkpoints, restart policies; README "Deploy from scratch".
7. **Dashboard**: Streamlit service `dashboard` (127.0.0.1:8501) reading gold Delta tables from MinIO
   via the `deltalake` library with a dedicated read-only MinIO access key. Shows: KPI tiles (revenue,
   orders, avg order value, cancellation rate), revenue over time, revenue by product category and
   customer country (fact_orders joined with dims), live order flow per minute, status funnel,
   data freshness. Auto-refresh. Part of docker compose, healthcheck, pinned versions, README section,
   smoke test section. No changes to Tasks 1–6 data contracts.

## Target lake layout (Delta in MinIO, bucket `lake`)
- `bronze/<table>` – raw CDC events (op, before, after, ts_ms, source), append only
- `silver/<table>` – current state per primary key (MERGE in `foreachBatch`), typed and cleaned
- `gold/` – star schema (dims + fact) or business aggregates, like `reference/spark-minio-starschema-lab.md`

## Technical baseline (the architect may change it, but only via ADR)
- Images: `postgres:16`, `apache/kafka` (KRaft), `quay.io/debezium/connect:2.7`,
  `confluentinc/cp-schema-registry`, `spark:3.5.x-python3` (official), `minio/minio` + `minio/mc`.
  **Never bitnami images** (no longer maintained for free). **Never `:latest`** – pin every tag.
- Spark 3.5.x / Scala 2.12 packages must have matching versions:
  `spark-sql-kafka-0-10_2.12:<spark>`, `spark-avro_2.12:<spark>`, `io.delta:delta-spark_2.12:3.2.x`,
  `hadoop-aws:<Spark's bundled Hadoop, 3.3.4 for Spark 3.5>`, `aws-java-sdk-bundle:1.12.262`.
  Verify compatibility in the official docs before pinning; record it in the ADR.
- Serialization default: **AVRO + Confluent Schema Registry**. Fallback to JSON only via an ADR.

## Known pitfalls (read before touching the related service)
- **Kafka listeners**: the course tutorials advertise either `localhost:9092` (breaks clients in
  containers, e.g. Debezium, Spark) or `kafka:9092` (breaks scripts on the host). Use two listeners:
  `INTERNAL://kafka:29092` for containers and `EXTERNAL://localhost:9092` for the host.
- **Debezium + AVRO**: `quay.io/debezium/connect` does not ship the Confluent Avro converter.
  Build a small custom Connect image that adds `kafka-connect-avro-converter` and its dependencies
  (or use Apicurio). Do not assume the converter class exists – check the container.
- **Confluent wire format in Spark**: each AVRO message starts with 1 magic byte + 4-byte schema id.
  Spark's `from_avro` needs those 5 bytes stripped and the schema fetched from Schema Registry.
- **Debezium envelope**: `before/after/op/ts_ms/source`. Decide (ADR) whether to unwrap in Connect
  (`ExtractNewRecordState` SMT) or in Spark. Bronze should keep `op` for auditability.
- Postgres: `wal_level=logical`, enough `max_replication_slots`; `REPLICA IDENTITY FULL` if full
  `before` images are needed; `decimal.handling.mode=string|double` to avoid bytes-encoded decimals.
- Spark checkpoints: one checkpoint dir per query, stored in MinIO; when the schema/output changes,
  delete BOTH the table path and its checkpoint.
- **Fedora host**: SELinux blocks bind mounts without a label → use `:Z` (or `:z` if shared)
  on every bind mount, e.g. `./data:/data:Z`. Drop the obsolete `version:` key in compose.
- RAM: the full stack needs ~6–8 GB; set Spark worker memory explicitly.

## Repository layout
```
data/            3 source CSVs (business process)
simulator/       Task 1 – Python simulator (Dockerfile, requirements.txt)
connect/         Task 2 – custom Connect image + connector JSON + register script
consumer/        Task 3 – Python Kafka consumer (AVRO decoding)
spark/           Task 4/5 – Spark jobs (Dockerfile, app/*.py)
infra/           init scripts (bucket creation, connector registration)
docs/specs/      specifications per task      docs/adr/  architecture decisions
docs/handovers/  review + release reports     docs/agent-log.md  agent work log
reference/       course materials (read-only, gitignored) – follow these where possible
```

## Commands
- `docker compose up -d --build` / `docker compose ps` / `docker compose logs -f <svc>`
- Clean-start test: `docker compose down -v && docker compose up -d --build`
- Kafka topics: `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list`
- Connector status: `curl -s localhost:8083/connectors?expand=status`

## Conventions
- Python 3.11, type hints, config only from environment variables (`.env`, never hardcoded secrets).
- Every service: pinned image, healthcheck, `restart: unless-stopped`, named volume if it has state.
- Documentation and code comments in English. Explain WHY in comments, not WHAT.
- After any change: run it, check logs, prove it works (command + expected output in the handover).
