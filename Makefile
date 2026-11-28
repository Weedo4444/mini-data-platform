# Convenience wrappers around docker compose. Override COMPOSE to use another env file / project, e.g.
#   make ps COMPOSE="docker compose --env-file /tmp/test.env -p test"
COMPOSE ?= docker compose
SVC ?=
# Consumer group shown by `make groups` (the long-running consumer service's group by default).
GROUP ?= shop-cdc-printer

.PHONY: up down reset clean-start logs ps psql cdc-register cdc-restart cdc-status topics subjects test \
        consume consume-json consumer-logs groups consumer-test test-ac14 \
        spark-logs spark-test spark-sql spark-reset test-ac13 \
        lake-ls gold gold-logs lake-optimize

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

# --- Task 4 + 5: Spark Structured Streaming + Delta lake on MinIO (ADR 0004 sections 4-9, ADR 0005 sections 3-9) ---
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
# query holds backticks (delta.`s3a://lake/...`), which the recipe shell would run as command substitution.
# Variables given on the make command line are exported to the recipe, so both forms work:
#   make spark-sql Q='SELECT count(*) FROM delta.`s3a://lake/silver/orders`'
#   Q='SELECT ...' make spark-sql
# Delta SQL extensions, s3a endpoint and the credentials provider come from spark/conf/spark-defaults.conf; the Spark key
# from the service env (AWS_*). READ-ONLY by convention (SELECT, DESCRIBE HISTORY, VERSION AS OF): a write here while
# the jobs run would be a second writer on a Delta table, which can silently lose a commit (ADR 0005 section 4).
# Without Q: interactive spark-sql shell (needs a TTY, so no -T). Results go to stdout; stderr is kept (unlike the
# spec's SQL() helper, which drops it) because spark/conf/log4j2.properties silences the Hive/Derby start-up noise,
# so stderr only shows real errors such as [PATH_NOT_FOUND]. A failing query exits non-zero.
SPARK_SQL_ARGS = --master 'local[1]' --driver-memory 512m --conf spark.ui.enabled=false \
                 --conf spark.sql.session.timeZone=UTC
spark-sql: ## one-shot, read-only Spark SQL on the lake: make spark-sql Q='SELECT ... FROM delta.`s3a://lake/silver/orders`'
	@if [ -n "$$Q" ]; then \
		$(COMPOSE) run --rm --no-deps -T --entrypoint /opt/spark/bin/spark-sql spark $(SPARK_SQL_ARGS) -S -e "$$Q"; \
	else \
		$(COMPOSE) run --rm --no-deps --entrypoint /opt/spark/bin/spark-sql spark $(SPARK_SQL_ARGS); \
	fi

# Unit of reset = ALL lake tables (bronze, silver, gold) + ALL checkpoints, deleted together while BOTH writers (spark,
# gold) are stopped (spec F9/F11, ADR 0005 sections 4 and 9). Never the bucket, never other prefixes (e.g. t5test/).
# Needed after a change of an output contract, window/watermark or shuffle partitions, a breaking upstream change, or
# when Kafka was wiped but the checkpoints were kept (failOnDataLoss error). The job then re-reads every topic from
# `earliest`: bronze history OLDER THAN KAFKA RETENTION (7 days) IS LOST. Gold is rebuilt by the next gold run.
# The services are started again even if the delete failed, so the stack is never left stopped.
LAKE_PREFIXES = $(foreach p,bronze silver gold _checkpoints,local/$(BUCKET)/$(p)/)
spark-reset: ## stop spark + gold, delete ALL lake tables + checkpoints in MinIO, start both again (loses bronze > 7 days)
	@$(MC) stat "local/$(BUCKET)" >/dev/null 2>&1 || { echo "spark-reset: bucket '$(BUCKET)' not found in MinIO \
	(BUCKET/S3_BUCKET wrong, or minio not running); nothing stopped or deleted" >&2; exit 1; }
	$(COMPOSE) stop spark gold
	@rc=0; \
	$(MC) rm --recursive --force $(LAKE_PREFIXES) >/dev/null || rc=$$?; \
	left=$$($(MC) ls --recursive $(LAKE_PREFIXES) 2>/dev/null | wc -l); \
	if [ "$$left" -eq 0 ]; then echo "spark-reset: bronze/ silver/ gold/ _checkpoints/ deleted in $(BUCKET)"; \
	else echo "spark-reset: $$left objects left under bronze/silver/gold/_checkpoints" >&2; rc=1; fi; \
	$(COMPOSE) start spark gold || rc=1; \
	exit $$rc

# Not part of `make test`, like test-ac14: creates and deletes the scratch topic t4test.public.orders, its subject and
# the scratch prefix s3a://<bucket>/t5test/ (cleanup also on failure); the shop.* topics and the lake are never touched.
# Task 5 AC24 = the same checks on Delta (schema evolution on append = mergeSchema).
test-ac13: ## Task 4 AC13 / Task 5 AC24: schema evolution + bad message + tombstone through the Spark job (scratch topic + prefix)
	COMPOSE="$(COMPOSE)" BUCKET="$(BUCKET)" bash infra/t4_ac13.sh

# MinIO client in a one-shot container of the MinIO image (spec helper MC, ADR 0005 section 2): `mc-local` sets the
# alias `local` from the root login in the container env, so there is no mc and no password on the host.
# --no-deps: minio must be running. -T: output can be piped.
MC = $(COMPOSE) run --rm --no-deps -T --entrypoint mc-local minio-init
# Bucket of the lake, resolved like compose's ${S3_BUCKET:-lake}: BUCKET=... on the command line, else S3_BUCKET from
# the environment, else the S3_BUCKET line of .env, else lake. Only that one line of .env is read (the file holds
# secrets; `include .env` would also turn every value into a make variable). Quotes, CR and an unquoted ` # comment`
# are stripped as compose does. With COMPOSE="... --env-file other.env" pass BUCKET explicitly.
ENV_S3_BUCKET := $(shell [ -f .env ] && sed -n 's/^[[:space:]]*S3_BUCKET[[:space:]]*=[[:space:]]*//p' .env | tail -n 1 \
                   | sed -e 's/[[:space:]]\#.*$$//' -e 's/[[:space:]]*$$//' | tr -d "\r\"'")
BUCKET ?= $(or $(S3_BUCKET),$(ENV_S3_BUCKET),lake)
P ?=

lake-ls: ## list the lake: bucket tree (2 levels), or one prefix: make lake-ls P=silver/orders/_delta_log
	@if [ -n "$(P)" ]; then $(MC) ls "local/$(BUCKET)/$(P)/"; else $(MC) tree --depth 2 "local/$(BUCKET)"; fi

gold-logs: ## follow the gold batch service (one `gold run ...` line per run)
	$(COMPOSE) logs -f gold

# One gold run NOW as a one-shot (ADR 0005 section 6, O5.3): the service is stopped first, so there is never a second
# writer on a gold table, and it is ALWAYS started again (also when the run fails). Exit code = the run's: 0 = ok or
# skipped (missing source; told apart by its WARNING line), 1 = failed, 2 = configuration error.
gold: ## one gold run now (stops the gold service around a one-shot run, then starts it again)
	$(COMPOSE) stop gold
	@rc=0; $(COMPOSE) run --rm --no-deps -T gold python3 -m app.gold || rc=$$?; \
	$(COMPOSE) start gold || echo "gold: could not start the gold service (is the stack up?)" >&2; \
	exit $$rc

# Manual maintenance (spec Q9 = a, no schedule): OPTIMIZE bronze + silver, VACUUM (default 7-day retention) on every
# table (infra/lake_optimize.py, fed on stdin to a one-shot spark container). Both writers are stopped meanwhile (single
# writer per Delta table) and always started again. Run it when reads or job starts get slow (many small files / a long
# _delta_log), e.g. after a week of uptime.
lake-optimize: ## stop spark + gold, OPTIMIZE bronze/silver + VACUUM all lake tables, start both again
	$(COMPOSE) stop spark gold
	@rc=0; $(COMPOSE) run --rm --no-deps -T -e SPARK_DRIVER_MEMORY=512m --entrypoint python3 spark - <infra/lake_optimize.py || rc=$$?; \
	$(COMPOSE) start spark gold || rc=1; \
	exit $$rc

test: ## smoke test of the running stack (PASS/FAIL per check, exit 0 only if all pass)
	COMPOSE="$(COMPOSE)" BUCKET="$(BUCKET)" bash infra/smoke_test.sh
