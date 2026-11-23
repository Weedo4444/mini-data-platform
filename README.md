# Mini Data Platform

Simulated business process → PostgreSQL → Debezium → Kafka (+ Schema Registry) → Spark Structured Streaming
→ MinIO (Delta Lake), all in Docker. Built by a team of AI agents (Claude Code) following the data-team
roles and handovers from the course – see [docs/team.md](docs/team.md) and [docs/agent-log.md](docs/agent-log.md).

## Status
- [ ] Task 1 – Python simulator → PostgreSQL
- [ ] Task 2 – Debezium CDC
- [ ] Task 3 – Kafka + Schema Registry + consumer
- [ ] Task 4 – Spark Structured Streaming
- [ ] Task 5 – MinIO + Delta Lake
- [ ] Task 6 – Automation & reliability

## Architecture
_To be completed by the agents (diagram + description)._

## Deploy from scratch
_To be completed in Task 6._

## Reading data from MinIO
_To be completed in Task 5._

## How this project was built
See [docs/team.md](docs/team.md) (roles, RACI), `docs/specs/` (specifications), `docs/adr/` (decisions),
`docs/handovers/` (reviews and releases), and [docs/agent-log.md](docs/agent-log.md).
