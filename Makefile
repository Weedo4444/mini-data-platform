# Convenience wrappers around docker compose. Override COMPOSE to use another env file / project, e.g.
#   make ps COMPOSE="docker compose --env-file /tmp/test.env -p test"
COMPOSE ?= docker compose
SVC ?=
# Consumer group shown by `make groups` (the long-running consumer service's group by default).
GROUP ?= shop-cdc-printer

.PHONY: up down reset clean-start logs ps psql cdc-register cdc-restart cdc-status topics subjects test \
        consume consume-json consumer-logs groups consumer-test test-ac14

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

# --- Task 3: Python AVRO consumer (ADR 0003 sections 3, 5, 6) ---------------------------------------------------
# On-demand reads run a throwaway `compose run` container of the consumer image in the compose network:
# all CDC topics from the beginning, exit 0 at the end offsets taken at start. They use assign() without commits,
# so the service group shop-cdc-printer is never moved. --no-deps: never starts or recreates other services.
# -T: no TTY, so the output can be piped/redirected (records on stdout, logs + summary on stderr).
CONSUME_RUN = $(COMPOSE) run --rm --no-deps -T -e CONSUMER_FROM_BEGINNING=true -e CONSUMER_EXIT_AT_END=true

consume: ## read all CDC topics once from the beginning, pretty output, then exit
	$(CONSUME_RUN) -e CONSUMER_OUTPUT=pretty consumer

consume-json: ## same as consume, one JSON object per line on stdout (e.g. make consume-json > /tmp/t3.jsonl)
	$(CONSUME_RUN) -e CONSUMER_OUTPUT=json consumer

consumer-logs: ## follow the long-running consumer service (decoded events as they happen)
	$(COMPOSE) logs -f consumer

# Small heap for the same reason as `topics`. Describing a group that does not exist yet prints an error (exit 0).
groups: ## list consumer groups and describe GROUP (default shop-cdc-printer) with offsets and lag
	$(COMPOSE) exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --list
	$(COMPOSE) exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group $(GROUP)

# AC17: offline unit tests inside the consumer image (no broker needed). Run from WORKDIR /app.
consumer-test: ## consumer unit tests (unittest, offline) inside the consumer image
	$(COMPOSE) run --rm --no-deps -T --entrypoint python consumer -m unittest discover -s consumer/tests -t . -v

# Not part of `make test`: it creates and deletes the scratch topic t3test.events and its subject (cleanup also on
# failure); the shop.* topics are never touched.
test-ac14: ## Task 3 AC14: schema evolution, tombstone and a non-AVRO message on a scratch topic (cleans up after itself)
	COMPOSE="$(COMPOSE)" bash infra/t3_ac14.sh

test: ## smoke test of the running stack (PASS/FAIL per check, exit 0 only if all pass)
	COMPOSE="$(COMPOSE)" bash infra/smoke_test.sh
