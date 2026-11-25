# connect/ – Kafka Connect + Debezium (Task 2)

Design: `docs/adr/0002-task-2-cdc-debezium-kafka-avro.md` (sections 2, 5, 7, 8). Contract: `docs/specs/task-2.md` (Data model E1–E10).

| File | Owner | What it is |
|---|---|---|
| `Dockerfile`, `jars.lock` | devops-engineer | custom Connect image: `quay.io/debezium/connect:2.7.4.Final` + Confluent AVRO converter 7.7.13 (31 pinned, checksummed jars) |
| `shop-postgres-cdc.json` | data-engineer | connector config as a **flat map** (the body of `PUT /connectors/shop-postgres-cdc/config`) |
| `cdc-ctl.sh` | data-engineer | POSIX `sh` control script: `register`, `restart`, `status` |

## Connector config

- Every property and its reason is in ADR 0002 §5. Do not add an unwrap SMT, topic routing or producer overrides.
- DB credentials are `${env:POSTGRES_USER}` / `${env:POSTGRES_PASSWORD}` / `${env:POSTGRES_DB}`. The Connect worker
  resolves them with `EnvVarConfigProvider` from its own environment. The file must reach Connect **byte for byte**
  (`curl --data-binary @file`, no `envsubst`), so the password never lands in git, in the REST config or in
  `_connect-configs`.
- `decimal.handling.mode`, `time.precision.mode`, `topic.prefix` and `publication.autocreate.mode` are part of the
  event contract: changing them means a full CDC reset (spec E8).

## cdc-ctl.sh

Runs in the one-shot `connect-init` service (`curlimages/curl:8.23.0`, busybox `sh`, no jq) and behind the Makefile.

| Mode | What it does | Exit code |
|---|---|---|
| `register` | skips the PUT if `GET …/config` already equals the file (no needless task restart); otherwise retries `PUT …/config` with backoff 2, 4, 8 … 15 s until 2xx or `CDC_WAIT_SEC` (default 300), logs `HTTP 201 (created)` / `HTTP 200 (updated)`, then runs `restart` | 0 when the connector + task are `RUNNING` |
| `restart` | `POST …/restart?includeTasks=true&onlyFailed=true` (only FAILED instances), then polls the status for `CDC_RUNNING_TIMEOUT_SEC` (default 120) | 0 when `RUNNING`, 1 on timeout |
| `status` | prints `GET …/status` | 0 only when the connector and all tasks are `RUNNING` |

Other env: `CONNECT_URL` (default `http://connect:8083`), `CONNECTOR_NAME` (default `shop-postgres-cdc`),
`CONNECTOR_CONFIG` (default: `shop-postgres-cdc.json` next to the script).

Usage (from the repo root):

```bash
make cdc-register   # = docker compose run --rm --no-deps connect-init register
make cdc-restart    # the F14 recovery command after a FAILED task
make cdc-status
```

Re-running `register` is safe: `PUT` creates or replaces, so there is never a second connector, and the stored
offsets plus the slot `shop_cdc_slot` prevent a new snapshot.
