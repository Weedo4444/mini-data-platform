#!/usr/bin/env bash
# infra/simtest/run.sh – `make simulator-test`: every simulator unit test, including the advance_status SQL tests
# (Task 6 F14), in the simulator image against a disposable PostgreSQL 16 (ADR 0006 section 1).
#
# - Own compose project `mdp-simtest` (fixed on purpose: leftovers of an aborted run are always cleaned first). Not
#   concurrency-safe on one host; CI jobs run on separate runners.
# - SIMTEST_PG_PASSWORD is generated per run, exported only to compose, never printed and never written to a file.
# - Always ends with `down -v --remove-orphans` (trap), also on failure or Ctrl-C; the database lives on a tmpfs, so
#   nothing outlives the run. Exit code = the test run's exit code.
# - Override the compose command with SIMTEST_COMPOSE (default `docker compose`), e.g. for a different docker CLI.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_CMD="${SIMTEST_COMPOSE:-docker compose}"
# shellcheck disable=SC2206  # word splitting of the compose command is intended
DC=($COMPOSE_CMD -f "$here/compose.yml" -p mdp-simtest)

SIMTEST_PG_PASSWORD="$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')"
export SIMTEST_PG_PASSWORD
[ "${#SIMTEST_PG_PASSWORD}" -eq 32 ] || { echo "simulator-test: could not generate a password" >&2; exit 1; }

cleanup() {
    "${DC[@]}" down -v --remove-orphans >/dev/null 2>&1 || echo "simulator-test: WARNING: cleanup of project mdp-simtest failed" >&2
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# Leftovers of an earlier, aborted run (fixed project name).
cleanup

# `run` builds the simulator image if it is missing and starts simtest-db first (depends_on: service_healthy).
rc=0
"${DC[@]}" run --rm -T simtest || rc=$?
echo "simulator-test: rc=$rc"
exit "$rc"
