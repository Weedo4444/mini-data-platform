#!/bin/sh
# cdc-ctl.sh – register / restart / inspect the Debezium connector through the Kafka Connect REST API.
#
# Runs as the one-shot `connect-init` service (image curlimages/curl, busybox sh: no bash, no jq) and behind the
# Makefile targets cdc-register / cdc-restart / cdc-status (ADR 0002 sections 7 and 8).
#
#   register  wait for Connect, create-or-update the connector (idempotent PUT), then do `restart`
#   restart   restart FAILED connector/task instances only, then wait until connector + task are RUNNING
#   status    print the connector status; exit 0 only if connector + all tasks are RUNNING
#
# Environment (no secrets – the DB credentials stay ${env:...} placeholders resolved by the Connect worker):
#   CONNECT_URL               default http://connect:8083 (in-network, so it also works for a second compose project)
#   CONNECTOR_NAME            default shop-postgres-cdc
#   CONNECTOR_CONFIG          default <dir of this script>/shop-postgres-cdc.json (flat config map)
#   CDC_WAIT_SEC              default 300 – how long `register` keeps retrying the PUT
#   CDC_RUNNING_TIMEOUT_SEC   default 120 – how long `restart` waits for RUNNING
set -eu

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="${CONNECTOR_NAME:-shop-postgres-cdc}"
CONNECTOR_CONFIG="${CONNECTOR_CONFIG:-$(dirname "$0")/shop-postgres-cdc.json}"
CDC_WAIT_SEC="${CDC_WAIT_SEC:-300}"
CDC_RUNNING_TIMEOUT_SEC="${CDC_RUNNING_TIMEOUT_SEC:-120}"

log() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) cdc-ctl: $*"; }

# Sets HTTP_CODE and HTTP_BODY. Never fails under `set -e`: a refused connection is HTTP_CODE=000, which the
# callers treat like any other non-2xx answer (retry), because Connect is often "up" before its herder is ready.
# Bounded per-request time: a hung TCP connection must not eat the whole retry budget.
http() {
    _out=$(curl -sS --connect-timeout 5 --max-time 60 -w '\n%{http_code}' "$@" 2>&1) || true
    HTTP_CODE=$(printf '%s\n' "$_out" | tail -n 1)
    HTTP_BODY=$(printf '%s\n' "$_out" | sed '$d')
    case "$HTTP_CODE" in
        [0-9][0-9][0-9]) ;;
        *) HTTP_CODE=000 ;;
    esac
}

is_2xx() { case "$1" in 2[0-9][0-9]) return 0 ;; *) return 1 ;; esac; }

# Error bodies are short Connect messages; cut them so a surprise HTML page does not flood the log.
short_body() { printf '%s' "$HTTP_BODY" | tr '\n' ' ' | cut -c1-400; }

# Exponential backoff 2, 4, 8, ... capped at 15 s (ADR 0002 section 8).
next_delay() {
    _d=$(( $1 * 2 ))
    [ "$_d" -gt 15 ] && _d=15
    echo "$_d"
}

# Prints the status JSON into STATUS_BODY and returns 0 only when the connector and every task are RUNNING and
# at least one task exists. No jq in the image, so we look at the "state" fields: the connector state comes
# first, then one per task. Right after a PUT the task list is still empty – that is "not ready", not success.
check_running() {
    http "$CONNECT_URL/connectors/$CONNECTOR_NAME/status"
    STATUS_BODY="$HTTP_BODY"
    is_2xx "$HTTP_CODE" || return 1
    # sed first: tolerate pretty-printed JSON ("state": "RUNNING"), not only Jackson's compact output.
    _states=$(printf '%s' "$HTTP_BODY" | sed 's/"state"[[:space:]]*:[[:space:]]*"/"state":"/g' \
        | grep -o '"state":"[A-Z_]*"' || true)
    _total=$(printf '%s\n' "$_states" | grep -c '"state"' || true)
    _running=$(printf '%s\n' "$_states" | grep -c '"state":"RUNNING"' || true)
    [ "$_total" -ge 2 ] && [ "$_total" -eq "$_running" ]
}

cmd_restart() {
    deadline=$(( $(date +%s) + CDC_RUNNING_TIMEOUT_SEC ))

    # onlyFailed=true (KIP-745): healthy instances are left alone, so running this "just in case" never
    # interrupts a working task. Retried because Connect answers 409 while a rebalance is in progress and
    # 404 for a moment right after the connector was created.
    delay=1
    while :; do
        http -X POST "$CONNECT_URL/connectors/$CONNECTOR_NAME/restart?includeTasks=true&onlyFailed=true"
        if is_2xx "$HTTP_CODE"; then
            log "restart (onlyFailed) accepted: HTTP $HTTP_CODE"
            break
        fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            log "ERROR: restart call not accepted within ${CDC_RUNNING_TIMEOUT_SEC}s, last HTTP $HTTP_CODE: $(short_body)"
            return 1
        fi
        log "restart call: HTTP $HTTP_CODE, retrying in ${delay}s: $(short_body)"
        sleep "$delay"
        delay=$(next_delay "$delay")
    done

    # A 2xx only means "restart scheduled"; the task can still fail on start (e.g. Postgres not reachable yet),
    # so success is defined by the observed state, not by the HTTP answer.
    while :; do
        if check_running; then
            log "connector $CONNECTOR_NAME and its task(s) are RUNNING"
            return 0
        fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            log "ERROR: $CONNECTOR_NAME not RUNNING within ${CDC_RUNNING_TIMEOUT_SEC}s, last status (HTTP $HTTP_CODE): $(printf '%s' "$STATUS_BODY" | cut -c1-600)"
            return 1
        fi
        sleep 3
    done
}

# Canonical form of a flat JSON string map without jq: one "key":"value" pair per line, sorted, without "name"
# (Connect adds it to GET .../config). Only valid while no value contains an escaped character – the caller
# checks that and otherwise always PUTs.
config_pairs() {
    sed 's/"[[:space:]]*:[[:space:]]*"/":"/g' | grep -o '"[^"]*":"[^"]*"' | grep -v '^"name":' | sort
}

# 0 when the stored connector config already equals the file. Any doubt (connector missing, Connect not ready,
# escapes in the JSON) returns 1, so the worst case is the old behaviour: an unneeded PUT.
config_unchanged() {
    http "$CONNECT_URL/connectors/$CONNECTOR_NAME/config"
    [ "$HTTP_CODE" = 200 ] || return 1
    case "$HTTP_BODY" in *\\*) return 1 ;; esac
    grep -qF -e "\\" "$CONNECTOR_CONFIG" && return 1
    _live=$(printf '%s' "$HTTP_BODY" | config_pairs)
    _file=$(config_pairs <"$CONNECTOR_CONFIG")
    [ -n "$_file" ] && [ "$_live" = "$_file" ]
}

cmd_register() {
    if [ ! -r "$CONNECTOR_CONFIG" ]; then
        log "ERROR: connector config $CONNECTOR_CONFIG not readable"
        return 1
    fi
    deadline=$(( $(date +%s) + CDC_WAIT_SEC ))
    delay=2

    # A PUT of an identical config still makes Connect reconfigure and restart the task (review nit 8). Every
    # `docker compose up -d` re-runs connect-init, so skip it when nothing changed; the restart step still runs.
    if config_unchanged; then
        log "config of $CONNECTOR_NAME unchanged (GET HTTP 200, same properties as $CONNECTOR_CONFIG): PUT skipped"
        cmd_restart
        return
    fi

    # PUT .../config is create-or-update: re-running never makes a second connector and keeps the stored offsets
    # and the slot, so there is no new snapshot (F9, AC18). --data-binary sends the file byte for byte: the
    # ${env:...} placeholders must reach Connect literally, so the password never lands in _connect-configs.
    while :; do
        http -X PUT -H 'Content-Type: application/json' --data-binary "@$CONNECTOR_CONFIG" \
            "$CONNECT_URL/connectors/$CONNECTOR_NAME/config"
        if is_2xx "$HTTP_CODE"; then
            case "$HTTP_CODE" in
                201) log "registered $CONNECTOR_NAME: HTTP 201 (created)" ;;
                200) log "registered $CONNECTOR_NAME: HTTP 200 (updated, config unchanged or replaced)" ;;
                *)   log "registered $CONNECTOR_NAME: HTTP $HTTP_CODE" ;;
            esac
            break
        fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            log "ERROR: registration failed after ${CDC_WAIT_SEC}s, last HTTP $HTTP_CODE: $(short_body)"
            return 1
        fi
        # All non-2xx are retried, 400 included: Debezium's config validation connects to Postgres, so a DB that
        # is still starting shows up as a 400. A real config error just ends at the deadline with the body logged.
        log "PUT config: HTTP $HTTP_CODE, retrying in ${delay}s: $(short_body)"
        sleep "$delay"
        delay=$(next_delay "$delay")
    done

    # Ending with the restart step makes re-running connect-init also heal a FAILED task (ADR 0002 section 7).
    cmd_restart
}

cmd_status() {
    if check_running; then
        printf '%s\n' "$STATUS_BODY"
        return 0
    fi
    if [ "$HTTP_CODE" = 000 ]; then
        log "ERROR: Connect REST not reachable at $CONNECT_URL"
    else
        printf '%s\n' "$STATUS_BODY"
        log "not RUNNING (HTTP $HTTP_CODE)"
    fi
    return 1
}

case "${1:-}" in
    register) cmd_register ;;
    restart)  cmd_restart ;;
    status)   cmd_status ;;
    *)
        echo "usage: $0 register|restart|status" >&2
        exit 2
        ;;
esac
