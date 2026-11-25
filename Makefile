# Convenience wrappers around docker compose. Override COMPOSE to use another env file / project, e.g.
#   make ps COMPOSE="docker compose --env-file /tmp/test.env -p test"
COMPOSE ?= docker compose
SVC ?=

.PHONY: up down reset clean-start logs ps psql cdc-register cdc-restart cdc-status topics subjects test

up: ## build and start the stack in the background
	$(COMPOSE) up -d --build

down: ## stop and remove containers (keeps named volumes = data)
	$(COMPOSE) down

reset: ## stop and remove containers AND named volumes of this project (all DB data is lost)
	$(COMPOSE) down -v

# Sequential recipe lines, not `clean-start: reset up` prerequisites: under `make -j` prerequisites
# may run in parallel, and `up` racing `down -v` would leave a half-deleted stack.
# Command-line overrides (e.g. COMPOSE=...) reach the sub-makes through MAKEFLAGS.
clean-start: ## the release test: wipe this project and start from scratch
	$(MAKE) --no-print-directory reset
	$(MAKE) --no-print-directory up

logs: ## follow logs, optionally of one service: make logs SVC=simulator
	$(COMPOSE) logs -f $(SVC)

ps: ## service state and health
	$(COMPOSE) ps

psql: ## interactive psql inside the postgres container (credentials come from the container env)
	$(COMPOSE) exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

# --- Task 2: CDC (ADR 0002 sections 7-8) ---------------------------------------------------------------------
# The cdc-* targets run connect/cdc-ctl.sh in the one-shot connect-init container, i.e. inside the compose network
# (http://connect:8083), so they also work for a second stack (COMPOSE="... -p test") with other host ports.
# --no-deps: connect must already be running; these targets never start or recreate other services.

cdc-register: ## (re)register the Debezium connector (idempotent PUT .../config), then wait for RUNNING
	$(COMPOSE) run --rm --no-deps connect-init register

cdc-restart: ## restart a FAILED connector/task (POST .../restart?includeTasks=true&onlyFailed=true), wait for RUNNING
	$(COMPOSE) run --rm --no-deps connect-init restart

cdc-status: ## connector + task state as reported by Kafka Connect
	$(COMPOSE) run --rm --no-deps connect-init status

# KAFKA_HEAP_OPTS override: exec inherits the broker's -Xms512m, and a second 512 MB JVM inside the 1 GB
# mem_limit could get the BROKER OOM-killed.
topics: ## list Kafka topics (in-network listener kafka:29092)
	$(COMPOSE) exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list

subjects: ## list Schema Registry subjects
	$(COMPOSE) exec -T schema-registry curl -fsS http://localhost:8081/subjects; echo

test: ## smoke test of the running stack (PASS/FAIL per check, exit 0 only if all pass)
	COMPOSE="$(COMPOSE)" bash infra/smoke_test.sh
