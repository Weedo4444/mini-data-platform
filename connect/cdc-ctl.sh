#!/bin/sh
# cdc-ctl.sh – register / restart / inspect the Debezium connector through the Kafka Connect REST API.
#
# Runs as the one-shot `connect-init` service (image curlimages/curl, busybox sh: no bash, no jq) and behind the
# Makefile targets cdc-register / cdc-restart / cdc-status (ADR 0002 sections 7 and 8).
#
#   register  wait for Connect, create-or-update the connector (idempotent PUT), then do `restart`
#   restart   restart FAILED connector/task instances only, then wait until connector + task are RUNNING
#   status    print the connector status; exit 0 only if connector + all tasks are RUNNING
#   watch     long-running watchdog (service `cdc-watchdog`, ADR 0006 section 2): restarts FAILED instances only
#
# Environment (no secrets – the DB credentials stay ${env:...} placeholders resolved by the Connect worker):
#   CONNECT_URL               default http://connect:8083 (in-network, so it also works for a second compose project)
#   CONNECTOR_NAME            default shop-postgres-cdc
#   CONNECTOR_CONFIG          default <dir of this script>/shop-postgres-cdc.json (flat config map)
#   CDC_WAIT_SEC              default 300 – how long `register` keeps retrying the PUT
#   CDC_RUNNING_TIMEOUT_SEC   default 120 – how long `restart` waits for RUNNING
#   watch only:
#   WATCHDOG_INTERVAL_SEC     default 15  – poll interval
#   WATCHDOG_MAX_ATTEMPTS     default 6   – failed restart attempts per episode before giving up
#   WATCHDOG_BACKOFF_MAX_SEC  default 120 – cap of the backoff 15, 30, 60, 120, ... s between attempts
#   WATCHDOG_DB_ADDR          default: database.hostname:database.port of CONNECTOR_CONFIG – the TCP gate (tests)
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
    _out=$(curl -sS --connect-timeout 5 --max-time "${HTTP_MAX_TIME:-60}" -w '\n%{http_code}' "$@" 2>&1) || true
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

# ---- watch: the connector watchdog (ADR 0006 section 2, spec F4) ------------------------------------------------
# Why it exists: after a Postgres outage the Debezium task stays FAILED forever although the database is back
# (probe W2), and Connect itself stays healthy. The watchdog restarts FAILED instances only (`onlyFailed`), never a
# RUNNING one. Every attempt is gated on a TCP check of the connector's database, so an outage of any length spends
# no attempts and heals by itself; N failed attempts with the database reachable mean a real error (bad config,
# invalidated slot, wrong password), which is surfaced with ONE ERROR line instead of restarting forever.
# Privacy: only states, HTTP codes and the exception CLASS leave this function; never the trace text or message.

WATCH_ALIVE=/tmp/cdc-watchdog.alive

# Interruptible sleep: PID-1 `sh` ignores SIGTERM while a foreground `sleep` runs (probe W4).
watch_sleep() { sleep "$1" & wait $! || true; }

# Sets W_CODE, W_CONN (connector state), W_TASKS (space-separated task states), W_BODY. States only: the first
# "state" field of the status JSON is the connector's, the others are the tasks' (same parsing as check_running).
watch_read() {
    http "$CONNECT_URL/connectors/$CONNECTOR_NAME/status"
    W_CODE="$HTTP_CODE"; W_BODY="$HTTP_BODY"; W_CONN=""; W_TASKS=""
    is_2xx "$W_CODE" || return 0
    _st=$(printf '%s' "$W_BODY" | sed 's/"state"[[:space:]]*:[[:space:]]*"/"state":"/g' \
        | grep -o '"state":"[A-Z_]*"' | sed 's/"state":"\([A-Z_]*\)"/\1/' || true)
    W_CONN=$(printf '%s\n' "$_st" | sed -n 1p)
    W_TASKS=$(printf '%s\n' "$_st" | sed 1d | tr '\n' ' ' | sed 's/ *$//')
}

# One word per observed situation; a change of it is the only thing that is logged while nothing is done.
watch_state() {
    case "$W_CODE" in
        000) echo "unreachable"; return ;;
        404) echo "not-registered"; return ;;
    esac
    is_2xx "$W_CODE" || { echo "http-$W_CODE"; return; }
    case " $W_CONN $W_TASKS " in
        *" FAILED "*) echo "FAILED"; return ;;
    esac
    echo "connector=$W_CONN tasks=${W_TASKS:-none}"
}

watch_all_running() {
    [ "$W_CONN" = RUNNING ] && [ -n "$W_TASKS" ] && [ -z "$(printf '%s\n' $W_TASKS | grep -v '^RUNNING$' || true)" ]
}

# The exception class only: the start of the first "trace" up to the first ':' (e.g. io.debezium.DebeziumException).
watch_error_class() {
    _c=$(printf '%s' "$W_BODY" | sed 's/"trace"[[:space:]]*:[[:space:]]*"/"trace":"/g' \
        | grep -o '"trace":"[A-Za-z0-9_.$]*' | sed -n '1s/"trace":"//p')
    echo "${_c:-unknown}"
}

watch_backoff() {  # $1 = number of failed attempts so far (>= 1)
    _b=15; _i=1
    while [ "$_i" -lt "$1" ]; do _b=$(( _b * 2 )); _i=$(( _i + 1 )); [ "$_b" -ge "$WATCHDOG_BACKOFF_MAX_SEC" ] && break; done
    [ "$_b" -gt "$WATCHDOG_BACKOFF_MAX_SEC" ] && _b="$WATCHDOG_BACKOFF_MAX_SEC"
    echo "$_b"
}

cmd_watch() {
    WATCHDOG_INTERVAL_SEC="${WATCHDOG_INTERVAL_SEC:-15}"
    WATCHDOG_MAX_ATTEMPTS="${WATCHDOG_MAX_ATTEMPTS:-6}"
    WATCHDOG_BACKOFF_MAX_SEC="${WATCHDOG_BACKOFF_MAX_SEC:-120}"
    if [ -n "${WATCHDOG_DB_ADDR:-}" ]; then
        db_host="${WATCHDOG_DB_ADDR%:*}"; db_port="${WATCHDOG_DB_ADDR##*:}"
    elif [ -r "$CONNECTOR_CONFIG" ]; then
        db_host=$(sed -n 's/.*"database\.hostname"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$CONNECTOR_CONFIG" | head -n 1)
        db_port=$(sed -n 's/.*"database\.port"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$CONNECTOR_CONFIG" | head -n 1)
    else
        db_host=""; db_port=""
    fi
    if [ -z "$db_host" ] || [ -z "$db_port" ] || [ "$db_host" = "$db_port" ]; then
        log "ERROR: watch: no database address (connector config $CONNECTOR_CONFIG unreadable or without database.hostname/port, WATCHDOG_DB_ADDR unset)"
        exit 2
    fi

    # A REST call must end well inside stop_grace_period (10 s): the TERM trap only runs once curl returns.
    HTTP_MAX_TIME=8
    trap 'exit 0' TERM INT
    log "watch: started connector=$CONNECTOR_NAME interval=${WATCHDOG_INTERVAL_SEC}s max_attempts=$WATCHDOG_MAX_ATTEMPTS backoff_max=${WATCHDOG_BACKOFF_MAX_SEC}s db=$db_host:$db_port"

    last=""          # last logged state word
    attempts=0       # failed restart attempts in the current FAILED episode
    gave_up=0
    next_at=0        # epoch second before which no new attempt is made (backoff)
    waiting=0        # "not reachable" already logged for this gate-closed period
    while :; do
        touch "$WATCH_ALIVE"
        watch_read
        state=$(watch_state)

        if [ "$state" != FAILED ]; then
            if [ "$state" != "$last" ]; then
                log "watch: state $state"
            fi
            # Any non-FAILED state ends the episode; after a give-up that re-arms the watchdog.
            if [ "$gave_up" = 1 ]; then log "watch: re-armed (state $state)"; fi
            attempts=0; gave_up=0; next_at=0; waiting=0
            last="$state"
            watch_sleep "$WATCHDOG_INTERVAL_SEC"
            continue
        fi

        if [ "$last" != FAILED ]; then
            log "watch: FAILED detected connector=$W_CONN tasks=$W_TASKS"
            last=FAILED
        fi
        if [ "$gave_up" = 1 ] || [ "$(date +%s)" -lt "$next_at" ]; then
            watch_sleep "$WATCHDOG_INTERVAL_SEC"
            continue
        fi
        # Gate (O3): an attempt while the database is down fails at once and would only burn the budget.
        if ! nc -z -w 2 "$db_host" "$db_port" >/dev/null 2>&1; then
            [ "$waiting" = 1 ] || log "watch: waiting, $db_host:$db_port not reachable (no attempt spent)"
            waiting=1
            watch_sleep "$WATCHDOG_INTERVAL_SEC"
            continue
        fi
        waiting=0

        k=$(( attempts + 1 ))
        backoff=$(watch_backoff "$k")
        http -X POST "$CONNECT_URL/connectors/$CONNECTOR_NAME/restart?includeTasks=true&onlyFailed=true"
        log "watch: restart attempt $k/$WATCHDOG_MAX_ATTEMPTS (onlyFailed) HTTP $HTTP_CODE"
        window=$backoff; [ "$window" -gt 60 ] && window=60
        until_ts=$(( $(date +%s) + window ))
        recovered=0
        while :; do
            watch_sleep 3
            touch "$WATCH_ALIVE"
            watch_read
            if watch_all_running; then recovered=1; break; fi
            [ "$(date +%s)" -ge "$until_ts" ] && break
        done
        if [ "$recovered" = 1 ]; then
            log "watch: recovered after $k attempt(s)"
            attempts=0; next_at=0
            last=$(watch_state)
            watch_sleep "$WATCHDOG_INTERVAL_SEC"
            continue
        fi
        attempts=$k
        if [ "$attempts" -ge "$WATCHDOG_MAX_ATTEMPTS" ]; then
            log "ERROR: watch: giving up after $attempts attempts connector=$CONNECTOR_NAME connector_state=${W_CONN:-?} task0=$(printf '%s' "$W_TASKS" | cut -d' ' -f1) error=$(watch_error_class); no further restarts until the state changes"
            gave_up=1
        else
            next_at=$(( $(date +%s) - window + backoff ))
        fi
        watch_sleep "$WATCHDOG_INTERVAL_SEC"
    done
}

case "${1:-}" in
    register) cmd_register ;;
    restart)  cmd_restart ;;
    status)   cmd_status ;;
    watch)    cmd_watch ;;
    *)
        echo "usage: $0 register|restart|status|watch" >&2
        exit 2
        ;;
esac
