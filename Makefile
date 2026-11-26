# Convenience wrappers around docker compose. Override COMPOSE to use another env file / project, e.g.
#   make ps COMPOSE="docker compose --env-file /tmp/test.env -p test"
COMPOSE ?= docker compose
SVC ?=
# Consumer group shown by `make groups` (the long-running consumer service's group by default).
GROUP ?= shop-cdc-printer

.PHONY: up down reset clean-start logs ps psql cdc-register cdc-restart cdc-status topics subjects test \
        consume consume-json consumer-logs groups consumer-test test-ac14 \
        spark-logs spark-test spark-sql spark-reset test-ac13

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

# --- Task 4: Spark Structured Streaming (ADR 0004 sections 4-9) ---------------------------------------------------
# One-shot work (tests, SQL, reset) always runs in a throwaway `compose run` container of the spark image, never
# `exec` in the running job: a second JVM there would share the job's 2 GB limit (R12, Task 3 F10 lesson).
# --no-deps: never starts or recreates other services. -T: no TTY, output can be piped.

spark-logs: ## follow the Spark job (progress lines, quarantine/tombstone WARNINGs, console order flow)
	$(COMPOSE) logs -f spark

# AC14: offline unit tests in the Spark image (local SparkSession, no broker, no SR). Run from WORKDIR /opt/spark-app.
# 512m: the tests need far less than the job's 1g and may run next to it.
spark-test: ## Spark unit tests (unittest, offline) inside the spark image
	$(COMPOSE) run --rm --no-deps -T -e SPARK_DRIVER_MEMORY=512m --entrypoint python3 spark -m unittest discover -s tests -t . -v

# The spec's SQL helper as a target. Q is read from the ENVIRONMENT ("$$Q"), not pasted into the recipe as $(Q): a
# query holds backticks (parquet.`/data/lake/...`), which the recipe shell would run as command substitution.
# Variables given on the make command line are exported to the recipe, so both forms work:
#   make spark-sql Q='SELECT count(*) FROM parquet.`/data/lake/changes/orders`'
#   Q='SELECT ...' make spark-sql
# Without Q: interactive spark-sql shell (needs a TTY, so no -T). Results go to stdout; stderr is kept (unlike the
# spec's SQL() helper, which drops it) because spark/conf/log4j2.properties silences the Hive/Derby start-up noise,
# so stderr only shows real errors such as [PATH_NOT_FOUND]. A failing query exits non-zero.
SPARK_SQL_ARGS = --master 'local[1]' --driver-memory 512m --conf spark.ui.enabled=false \
                 --conf spark.sql.session.timeZone=UTC
spark-sql: ## one-shot Spark SQL on the Task 4 output: make spark-sql Q='SELECT ... FROM parquet.`/data/lake/changes/orders`'
	@if [ -n "$$Q" ]; then \
		$(COMPOSE) run --rm --no-deps -T --entrypoint /opt/spark/bin/spark-sql spark $(SPARK_SQL_ARGS) -S -e "$$Q"; \
	else \
		$(COMPOSE) run --rm --no-deps --entrypoint /opt/spark/bin/spark-sql spark $(SPARK_SQL_ARGS); \
	fi

# Output and checkpoints of ALL Task 4 queries are reset together (ADR 0004 section 4): the order-flow queries read
# the files of changes/orders, so a partial reset would leave their source logs pointing at deleted files.
# Needed after any change of output schema/format, window/watermark or shuffle partitions, after an upstream E8
# column add on Parquet, or when Kafka was wiped but the checkpoints were kept (failOnDataLoss error).
# The job then re-reads every topic from `earliest` (Kafka keeps 7 days).
spark-reset: ## stop the Spark job, delete ALL its outputs + checkpoints (spark_data volume content), start it again
	$(COMPOSE) stop spark
	$(COMPOSE) run --rm --no-deps -T --entrypoint sh spark -c 'rm -rf /data/lake /data/checkpoints /data/t4test'
	$(COMPOSE) up -d spark

# Not part of `make test`, like test-ac14: creates and deletes the scratch topic t4test.public.orders, its subject and
# /data/t4test (cleanup also on failure); the shop.* topics and the service's output are never touched.
test-ac13: ## Task 4 AC13: schema evolution + bad message + tombstone through the Spark job on a scratch topic
	COMPOSE="$(COMPOSE)" bash infra/t4_ac13.sh

test: ## smoke test of the running stack (PASS/FAIL per check, exit 0 only if all pass)
	COMPOSE="$(COMPOSE)" bash infra/smoke_test.sh
