# Convenience wrappers around docker compose. Override COMPOSE to use another env file / project, e.g.
#   make ps COMPOSE="docker compose --env-file /tmp/test.env -p test"
COMPOSE ?= docker compose
SVC ?=

.PHONY: up down reset clean-start logs ps psql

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
