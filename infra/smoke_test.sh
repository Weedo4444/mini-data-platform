#!/usr/bin/env bash
# infra/smoke_test.sh – `make test`: non-interactive smoke test of the CDC pipeline (spec task-2 AC21, ADR 0002 §8).
#
# Order of work:
#   0. preflight: wait until the connector is RUNNING and the orders topic exists (so `make clean-start && make test`
#      works without guessing a sleep)
#   1. fixture: the six AC9 statements (insert -> update -> delete of one customer and one product). They clean up
#      after themselves, and without them customers/products have no c/d events and AC22 cannot pass (ADR R1)
#   2. wait until the stream has run for SMOKE_MIN_STREAM_SEC (orders need time to produce u and purge d events)
#   3. checks AC2-AC8, AC9 (fixture result), AC10, AC11, AC22 and LIVE – one PASS/FAIL line each. Events that prove
#      capture works now (fixture rows, new orders) must have source.ts_ms >= T0 (taken just before the fixture),
#      because the topics keep 7 days of older events, including the fixture rows of earlier runs
#   4. Task 3 (spec task-3 AC19, ADR 0003): checks T3-AC2..T3-AC8, T3-AC11, T3-AC20, read with our Python consumer
#      (`docker compose run consumer`), not with kafka-avro-console-consumer. Labels carry a `T3-` prefix because
#      the Task 2 checks above use the same AC numbers for different criteria.
#   5. Task 4 (spec task-4 AC19, ADR 0004): checks T4-AC3..T4-AC6, T4-AC8, T4-AC10, T4-AC17 on the running `spark`
#      service, read with one-shot `compose run spark` spark-sql containers (never `exec` into the job). Since Task 5
#      they read the Delta bronze tables on MinIO (same contract, same assertions).
#   6. Task 5 (spec task-5 AC25, ADR 0005): T5-AC1 on the running stack; then a QUIET WINDOW: the simulator is
#      stopped (and always started again, also on Ctrl-C/failure), after SMOKE_QUIET_SEC the lake must equal Kafka and
#      Postgres exactly (T5-AC7 bronze, T5-AC9 silver), then one gold run is triggered like `make gold` (the gold
#      service is stopped around a one-shot run and started again); after it T5-AC4 checks the lake layout (all 12
#      tables incl. gold) and T5-AC11/T5-AC12 check gold. At the end
#      T5-AC21 (memory, incl. a gold run) and T5-AC22 (no secret / PII in the logs).
#   7. Task 7 (spec task-7 T7-AC16, ADR 0007 section 9): inside the Task 5 quiet window, right after the gold one-shot,
#      the dashboard probe (`compose run dashboard -m dashboard.probe`) prints the metrics JSON once and the V7
#      reconciliation queries (pinned with VERSION AS OF the probe's table versions) ride in the SAME spark-sql
#      container as the Task 5 queries. After Task 5: T7-AC1 (healthy, /_stcore/health = ok), T7-AC2 (loopback, pinned,
#      no telemetry / external lookup), T7-AC4 (read-only gold key), T7-AC5 (only that key in the container), T7-AC6
#      (minio-init created the user), T7-AC7 (probe = gold SQL), T7-AC8 (AppTest render), T7-AC11 (load time, memory),
#      T7-AC12 (no secret / PII in dashboard + minio-init logs and the probe JSON).
# Apart from the quiet window and the gold one-shot it never stops services or resets data (Task 2 AC12-AC18/AC23,
# Task 3 AC9/AC12-AC15/AC18/AC22, Task 5 AC15-AC18 are manual).
# Throwaway consumer groups (T3-AC11) are deleted again; the on-demand reads use assign() and leave no group.
# F10 (ADR 0003 section 7): the Java AVRO console tools run as one-shot `compose run --rm --no-deps schema-registry`
# containers with their own memory limit, never `exec` inside the running registry.
#
# Environment:
#   COMPOSE                 default "docker compose" (same override as the Makefile, e.g. "docker compose -p test")
#   SMOKE_MIN_STREAM_SEC    default 300 – minimum streaming time since the snapshot before AC7/AC22 (demo mode: lower)
#   SMOKE_READY_SEC         default 300 – how long the preflight waits for the connector and topics
#   SMOKE_AC11_MIN_EVENTS   default 20 – minimum orders events since T0 for the AC11 p95
#   SMOKE_T4_AC10_MIN_EVENTS default = SMOKE_AC11_MIN_EVENTS (20) – minimum orders events since T0 for the T4-AC10 p95
#   SMOKE_T3_LATENCY_SEC    default 90 – how long the T3-AC11 consumer streams new events (>= 20 orders events)
#   SMOKE_T0_MS             test knob only: override the "new events" anchor (a future value must make the
#                           T0-anchored checks AC7/AC8/AC9/AC22 FAIL – that is how the check itself is tested)
#   SMOKE_QUIET_SEC         default 60 – Task 5 quiet window: seconds between stopping the simulator and reading the
#                           lake (>= Debezium capture + 2 Spark triggers of 10 s)
#   BUCKET                  the lake bucket; default = S3_BUCKET from the environment, else S3_BUCKET from .env (only
#                           that key is read), else lake – the same precedence docker compose uses for the services
#   SMOKE_GOLD_RUNS         default 3 – T5-AC21: distinct gold runs the memory sampler must cover (spec AC21)
#   SMOKE_GOLD_WAIT_SEC     default GOLD_RUN_TIMEOUT_SEC (env, else the .env line, else the code default 240) + 15 s
#                           scheduler grace + 15 s margin = 270 – T5-AC21: how long to wait for one gold service run
#                           (a run may legitimately last timeout + grace before its failed line, review R2-1)
# Needs on the host: bash, docker compose, python3 (no jq, no host ports: everything runs through `compose exec`,
# so the test also works for a second project whose host ports differ).
set -u

COMPOSE="${COMPOSE:-docker compose}"
SMOKE_MIN_STREAM_SEC="${SMOKE_MIN_STREAM_SEC:-300}"
SMOKE_READY_SEC="${SMOKE_READY_SEC:-300}"
SMOKE_QUIET_SEC="${SMOKE_QUIET_SEC:-60}"
# Bucket: same precedence as compose's ${S3_BUCKET:-lake} (shell env over .env). Only the S3_BUCKET line of .env is
# read (never the whole file, which holds secrets); quotes, CR and an unquoted ` # comment` are stripped like compose does.
# env_key KEY prints the value of the last KEY= line of .env (nothing else of the file is read).
env_key() {
    [ -f .env ] || return 0
    sed -n "s/^[[:space:]]*$1[[:space:]]*=[[:space:]]*//p" .env | tail -n 1 \
        | sed -e 's/[[:space:]]#.*$//' -e 's/[[:space:]]*$//' | tr -d "\r\"'"
}
env_bucket() { env_key S3_BUCKET; }
BUCKET="${BUCKET:-${S3_BUCKET:-$(env_bucket)}}"
BUCKET="${BUCKET:-lake}"
SMOKE_GOLD_RUNS="${SMOKE_GOLD_RUNS:-3}"
# A gold run may last GOLD_RUN_TIMEOUT_SEC + the scheduler's 15 s TIMEOUT_GRACE_SEC (spark/app/gold_service.py) before
# it logs its line; +15 s margin for the scheduler/JVM start. Same precedence as compose (env > .env > code default 240).
gold_run_timeout="${GOLD_RUN_TIMEOUT_SEC:-$(env_key GOLD_RUN_TIMEOUT_SEC)}"
case "${gold_run_timeout:-x}" in *[!0-9]*) gold_run_timeout=240 ;; esac
SMOKE_GOLD_WAIT_SEC="${SMOKE_GOLD_WAIT_SEC:-$(( gold_run_timeout + 15 + 15 ))}"
CONNECTOR=shop-postgres-cdc
TABLES="customers products orders"

TMP=$(mktemp -d)
STATS_PID=""
LAT_GROUP=""   # throwaway T3-AC11 group while it may exist; the exit trap deletes it if the test is interrupted
LAT_RUN=""     # name of the T3-AC11 `compose run` container while it may still be running
SIM_STOPPED="" # 1 while the Task 5 quiet window has the simulator stopped; the exit trap starts it again
GOLD_STOPPED="" # 1 while the gold service is stopped for the one-shot gold run; the exit trap starts it again

# Stops the sampler AND its running child (`docker stats` / `sleep`): killing only the subshell would orphan the
# child. SIGSTOP first, so the loop cannot start a new child between the two kills.
stop_sampler() {
    [ -n "$STATS_PID" ] || return 0
    kill -STOP "$STATS_PID" 2>/dev/null
    pkill -P "$STATS_PID" 2>/dev/null
    kill -TERM "$STATS_PID" 2>/dev/null
    kill -CONT "$STATS_PID" 2>/dev/null
    wait "$STATS_PID" 2>/dev/null
    STATS_PID=""
}

# Deletes consumer group $1; succeeds when it is gone (or never existed). Retries because the coordinator refuses
# to delete a group until the member that just stopped has left it.
delete_group() {
    local kcg="$COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092"
    for _ in 1 2 3 4 5 6 7 8 9 10; do
        $kcg --delete --group "$1" >/dev/null 2>&1 && return 0
        $kcg --list 2>/dev/null | grep -qx "$1" || return 0
        sleep 3
    done
    return 1
}

cleanup() {
    stop_sampler
    # Never leave the stack changed: an interrupted quiet window / gold one-shot restarts what it stopped.
    if [ -n "$SIM_STOPPED" ]; then
        $COMPOSE start simulator >/dev/null 2>&1 && echo "---- cleanup: started the simulator again"
    fi
    if [ -n "$GOLD_STOPPED" ]; then
        $COMPOSE start gold >/dev/null 2>&1 && echo "---- cleanup: started the gold service again"
    fi
    if [ -n "$LAT_RUN" ]; then
        # Stop the interrupted consumer FIRST (graceful: it commits and leaves the group). Deleting the group while
        # it still runs would fail, or be undone by its final commit, which re-creates the group.
        docker stop -t 15 "$LAT_RUN" >/dev/null 2>&1
        docker rm -f "$LAT_RUN" >/dev/null 2>&1
    fi
    if [ -n "$LAT_GROUP" ]; then
        if delete_group "$LAT_GROUP"; then
            echo "---- cleanup: deleted throwaway group $LAT_GROUP"
        else
            echo "---- cleanup: could not delete group $LAT_GROUP (remove it with: make groups / kafka-consumer-groups.sh --delete)"
        fi
    fi
    rm -rf "$TMP"
}
trap cleanup EXIT

# T3-AC20 needs the memory PEAK of schema-registry and the consumer containers over the whole test, so a background
# sampler records `docker stats` every ~2 s from the start (both Task 2 and Task 3 reads happen in between).
# `#sample <epoch>` separates the snapshots, so T5-AC21 can sum SIMULTANEOUS usage per snapshot (the older parsers
# skip that line: it has no `;`).
( while :; do echo "#sample $(date +%s)" >>"$TMP/stats.txt"; docker stats --no-stream --format '{{.Name}};{{.MemUsage}};{{.MemPerc}}' >>"$TMP/stats.txt" 2>/dev/null; sleep 2; done ) &
STATS_PID=$!

FAILS=0
pass() { echo "PASS $1 $2"; }
fail() { echo "FAIL $1 $2"; FAILS=$((FAILS + 1)); }
info() { echo "---- $*"; }

# ---- spec helpers (docs/specs/task-2.md, block 5), adapted: `docker compose` -> $COMPOSE; CDCSTAT window/latency_n are handled by SINCE here -------------------
# SQL on stdin; the variables expand inside the container, so no credentials appear on the host.
# shellcheck disable=SC2016  # single quotes on purpose: expansion must happen in the container, not here
PSQL() { $COMPOSE exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tA -v ON_ERROR_STOP=1'; }

# All events of a topic as JSON lines, read for at most $2 seconds (default 30). One-shot container from the SR image
# (ADR 0003 section 7, F10): the tool JVM gets its own memory limit and can never push the registry into the OOM
# killer. The registry is therefore reached by its service name, not localhost. No auto-commit: the tool's random
# `console-consumer-NNNNN` group would otherwise keep committed offsets and stay in `--list` for 7 days.
AVRO() { $COMPOSE run --rm --no-deps -T --entrypoint timeout schema-registry "${2:-30}" kafka-avro-console-consumer \
  --bootstrap-server kafka:29092 --property schema.registry.url=http://schema-registry:8081 \
  --consumer-property enable.auto.commit=false --topic "$1" --from-beginning 2>/dev/null; }

CDCSTAT() { python3 -c '
import sys, json, collections
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
ev = [json.loads(l) for l in sys.stdin if l.startswith("{")]
ops = collections.Counter(e["op"] for e in ev)
nb = sum(1 for e in ev if e["op"] in ("u", "d") and un(e["before"]) is None)
bad = sum(1 for e in ev if e["op"] == "d" and "status" in (un(e["before"]) or {}) and un(e["before"])["status"] != "CANCELLED")
lat = sorted(un(e["ts_ms"]) - un(e["source"]["ts_ms"]) for e in ev if e["op"] != "r")
p95 = lat[int(0.95 * (len(lat) - 1))] if lat else None
print(dict(sorted(ops.items())), "before_null_on_u_d=%d" % nb, "d_not_cancelled=%d" % bad, "latency_p95_ms=%s" % p95)'; }
# ---------------------------------------------------------------------------------------------------------------

# REST calls run inside the service containers (both images ship curl), so COMPOSE alone selects the stack.
CONNECT_GET() { $COMPOSE exec -T connect curl -sS --max-time 10 "http://localhost:8083$1"; }
SR_GET() { $COMPOSE exec -T schema-registry curl -sS --max-time 10 "http://localhost:8081$1"; }
# KAFKA_HEAP_OPTS override: CLI tools inherit the broker's -Xms512m/-Xmx512m and would share its 1 GB mem_limit,
# risking an OOM kill of the broker itself (same override as `make topics`).
TOPICS() { $COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list 2>/dev/null; }

# Reads a CDCSTAT line and prints "<key>=<value>" lookups so bash can test them without jq.
#   statval '<cdcstat line>' r   -> count of op r (0 if absent)
#   statval '<cdcstat line>' before_null_on_u_d
statval() { python3 -c '
import sys, ast
line, k = sys.argv[1], sys.argv[2]
d_end = line.index("}") + 1
ops = ast.literal_eval(line[:d_end])
kv = dict(p.split("=", 1) for p in line[d_end:].split())
v = ops.get(k, 0) if len(k) == 1 else kv.get(k, "None")
print(v)' "$1" "$2"; }

# Events committed at or after T0 only: SINCE <file> <t0_ms> [substring]
# prints "seq=<ops in topic order> c=N u=N d=N r=N lat_n=N lat_p95=MS|None bad=N". Accepts plain value lines and
# print.key lines ("<key>\t<value>"). lat_* = capture latency (ts_ms - source.ts_ms) of non-snapshot events since T0.
# A line that does not parse (e.g. cut off when `timeout` stops the consumer) is skipped, counted in bad= and named
# on stderr, so the checks report a clear reason instead of failing on an empty value.
SINCE() { python3 -c '
import sys, json, collections
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
path, t0 = sys.argv[1], int(sys.argv[2]); sub = sys.argv[3] if len(sys.argv) > 3 else ""
seq, lat, bad = [], [], 0
for no, l in enumerate(open(path), 1):
    if not l.startswith("{") or sub not in l: continue
    try:
        try: e = json.loads(l)
        except ValueError: e = json.loads(l.split("\t", 1)[1])
        ts, op = un(e["source"]["ts_ms"]), e["op"]
    except (ValueError, IndexError, KeyError, TypeError, AttributeError) as x:
        bad += 1
        sys.stderr.write("SINCE: skipped malformed line %d of %s (%s): %.80s\n" % (no, path, type(x).__name__, l.strip()))
        continue
    if ts >= t0:
        seq.append(op)
        if op != "r" and un(e.get("ts_ms")) is not None: lat.append(un(e["ts_ms"]) - ts)
n = collections.Counter(seq); lat.sort()
p95 = lat[int(0.95 * (len(lat) - 1))] if lat else None
print("seq=%s c=%d u=%d d=%d r=%d lat_n=%d lat_p95=%s bad=%d" % ("".join(seq), n["c"], n["u"], n["d"], n["r"], len(lat), p95, bad))' "$@"; }
# Pulls one number out of a SINCE line: sinceval '<line>' c
sinceval() { printf '%s\n' "$1" | tr ' ' '\n' | sed -n "s/^$2=//p"; }

# ---- 0. preflight ------------------------------------------------------------------------------------------------
info "preflight: waiting up to ${SMOKE_READY_SEC}s for $CONNECTOR RUNNING and the CDC topics"
deadline=$(( $(date +%s) + SMOKE_READY_SEC ))
while :; do
    st=$(CONNECT_GET "/connectors/$CONNECTOR/status" 2>/dev/null || true)
    n_states=$(printf '%s' "$st" | grep -o '"state":"[A-Z_]*"' | wc -l)
    n_run=$(printf '%s' "$st" | grep -o '"state":"RUNNING"' | wc -l)
    topics=$(TOPICS || true)
    n_topics=0
    for t in $TABLES; do printf '%s\n' "$topics" | grep -qx "shop.public.$t" && n_topics=$((n_topics + 1)); done
    if [ "$n_states" -ge 2 ] && [ "$n_states" -eq "$n_run" ] && [ "$n_topics" -eq 3 ]; then
        info "preflight ok"
        break
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
        info "preflight timed out (states=$n_states running=$n_run cdc_topics=$n_topics); running the checks anyway"
        break
    fi
    sleep 5
done

# ---- 1. AC9 fixture ----------------------------------------------------------------------------------------------
# is_active/is_available=false so the simulator never places an order on the test rows between the statements.
# Each statement autocommits, so Debezium sees three separate transactions per table (c, u, d).
info "fixture: AC9 statements (insert -> update -> delete, self-cleaning)"
# T0 anchors the "new events" checks: topics keep 7 days of events (including the fixture rows of earlier runs),
# so a whole-topic count would PASS on old events even if capture stopped since then. Commit times (source.ts_ms)
# come from Postgres on the same host clock, and every fixture commit happens after this line.
T0_MS="${SMOKE_T0_MS:-$(( $(date +%s) * 1000 ))}"
info "T0=$T0_MS (events from this run must have source.ts_ms >= T0)"
if PSQL >"$TMP/fixture.out" 2>&1 <<'SQL'
INSERT INTO customers (first_name,last_name,email,city,country,is_active,signup_ts) VALUES ('Cdc','Test','cdc-test@example.com','Testville','PL',false,now());
UPDATE customers SET city='Testville-2' WHERE email='cdc-test@example.com';
DELETE FROM customers WHERE email='cdc-test@example.com';
INSERT INTO products (sku,product_name,category,unit_price,weight_kg,stock_qty,is_available,created_ts) VALUES ('SKU-9999','CDC test','Toys',1.23,0.100,0,false,now());
UPDATE products SET unit_price=2.34 WHERE sku='SKU-9999';
DELETE FROM products WHERE sku='SKU-9999';
SQL
then
    FIXTURE_OK=1
else
    FIXTURE_OK=0
    info "fixture failed: $(tr '\n' ' ' <"$TMP/fixture.out")"
fi
sleep 10

# ---- 2. minimum streaming time -----------------------------------------------------------------------------------
# The snapshot read time (source.ts_ms of the r events) marks when streaming began; AC7 needs the purge (d) and
# status updates (u) that only appear after some minutes of simulation.
AVRO shop.public.orders 30 >"$TMP/orders.json"
snap_ms=$(python3 -c '
import sys, json
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
ts = [un(json.loads(l)["source"]["ts_ms"]) for l in open(sys.argv[1]) if l.startswith("{") and "\"op\":\"r\"" in l]
print(max(ts) if ts else 0)' "$TMP/orders.json")
if [ "$snap_ms" -gt 0 ]; then
    streamed=$(( $(date +%s) - snap_ms / 1000 ))
    if [ "$streamed" -lt "$SMOKE_MIN_STREAM_SEC" ]; then
        wait_s=$(( SMOKE_MIN_STREAM_SEC - streamed ))
        info "streaming for ${streamed}s only; waiting ${wait_s}s more (SMOKE_MIN_STREAM_SEC=$SMOKE_MIN_STREAM_SEC)"
        sleep "$wait_s"
        AVRO shop.public.orders 30 >"$TMP/orders.json"
    else
        info "streaming for ${streamed}s (>= ${SMOKE_MIN_STREAM_SEC}s)"
    fi
else
    info "no snapshot events found in shop.public.orders; checks will report it"
fi

# ---- 3. checks ---------------------------------------------------------------------------------------------------
info "checks"

# AC2 – logical replication settings (unchanged from Task 1)
ac2=$(echo "SELECT name, setting FROM pg_settings WHERE name IN ('wal_level','max_replication_slots','max_wal_senders') ORDER BY 1" | PSQL 2>&1 | tr '\n' ' ')
if [ "$ac2" = "max_replication_slots|10 max_wal_senders|10 wal_level|logical " ]; then
    pass AC2 "$ac2"
else
    fail AC2 "got: $ac2"
fi

# AC3 – one connector, connector + task RUNNING, AVRO converters, one active pgoutput slot
conns=$(CONNECT_GET "/connectors" 2>&1)
states=$(CONNECT_GET "/connectors?expand=status" 2>&1 | grep -o '"state":"[A-Z_]*"' | tr '\n' ' ')
cfg=$(CONNECT_GET "/connectors/$CONNECTOR/config" 2>&1)
kc=$(printf '%s' "$cfg" | grep -o '"key.converter":"[^"]*"')
vc=$(printf '%s' "$cfg" | grep -o '"value.converter":"[^"]*"')
slots=$(echo "SELECT slot_name, plugin, active FROM pg_replication_slots" | PSQL 2>&1 | tr '\n' ' ')
if [ "$conns" = "[\"$CONNECTOR\"]" ] \
   && [ "$states" = '"state":"RUNNING" "state":"RUNNING" ' ] \
   && [ "$kc" = '"key.converter":"io.confluent.connect.avro.AvroConverter"' ] \
   && [ "$vc" = '"value.converter":"io.confluent.connect.avro.AvroConverter"' ] \
   && [ "$slots" = "shop_cdc_slot|pgoutput|t " ]; then
    pass AC3 "connectors=$conns states=[$states] converters=AvroConverter slots=[$slots]"
else
    fail AC3 "connectors=$conns states=[$states] key=$kc value=$vc slots=[$slots]"
fi

# AC4 – CDC topics + internal topics, no other shop.* topic
topics=$(TOPICS)
missing=""
for t in shop.public.customers shop.public.orders shop.public.products _schemas \
         _connect-configs _connect-offsets _connect-status; do
    printf '%s\n' "$topics" | grep -qx "$t" || missing="$missing $t"
done
extra=$(printf '%s\n' "$topics" | grep '^shop\.' | grep -vxE 'shop\.public\.(customers|orders|products)' | tr '\n' ' ')
if [ -z "$missing" ] && [ -z "$extra" ]; then
    pass AC4 "topics: $(printf '%s\n' "$topics" | tr '\n' ' ')"
else
    fail AC4 "missing:[$missing] unexpected shop.*:[$extra]"
fi

# AC5 – 6 subjects, global compatibility BACKWARD
subjects=$(SR_GET /subjects 2>&1)
compat=$(SR_GET /config 2>&1)
missing=""
for t in $TABLES; do
    for kv in key value; do
        printf '%s' "$subjects" | grep -q "\"shop.public.$t-$kv\"" || missing="$missing shop.public.$t-$kv"
    done
done
if [ -z "$missing" ] && printf '%s' "$compat" | grep -q '"compatibilityLevel":"BACKWARD"'; then
    pass AC5 "subjects=$subjects config=$compat"
else
    fail AC5 "missing:[$missing] config=$compat"
fi

# AC6 – no bytes in any value schema; products field types
bytes_info=""; bytes_total=0
for t in $TABLES; do
    n=$(SR_GET "/subjects/shop.public.$t-value/versions/latest/schema" 2>/dev/null | grep -o '"bytes"' | wc -l)
    bytes_info="$bytes_info $t:$n"; bytes_total=$((bytes_total + n))
done
pschema=$(SR_GET /subjects/shop.public.products-value/versions/latest/schema 2>/dev/null)
ftypes=$(printf '%s' "$pschema" | grep -oE '"name":"(unit_price|weight_kg|stock_qty|is_available|created_ts)","type":[^,}]*' | tr '\n' ' ')
if [ "$bytes_total" -eq 0 ] \
   && printf '%s' "$ftypes" | grep -q '"name":"unit_price","type":"string"' \
   && printf '%s' "$ftypes" | grep -q '"name":"weight_kg","type":"string"' \
   && printf '%s' "$ftypes" | grep -q '"name":"stock_qty","type":"int"' \
   && printf '%s' "$ftypes" | grep -q '"name":"is_available","type":"boolean"' \
   && printf '%s' "$ftypes" | grep -q '"name":"created_ts","type":{"type":"string"'; then
    pass AC6 "bytes:$bytes_info | $ftypes"
else
    fail AC6 "bytes:$bytes_info | $ftypes"
fi

# AC7 – orders: r/c/u/d all present, before images, purged rows were CANCELLED.
# The whole-topic counts prove the history; c and u since T0 prove that capture is alive in this run (the purge d
# is rare, ~2/min, so it is only required over the whole topic). The whole-topic latency from CDCSTAT is dropped
# from the message: after an outage the topic keeps the delayed backlog for 7 days, so it is not today's latency.
ostat=$(CDCSTAT <"$TMP/orders.json")
onew=$(SINCE "$TMP/orders.json" "$T0_MS")
ostat_hist="${ostat% latency_p95_ms=*}"
if [ -n "$ostat" ] && [ "$(statval "$ostat" r)" -gt 0 ] && [ "$(statval "$ostat" c)" -gt 0 ] \
   && [ "$(statval "$ostat" u)" -gt 0 ] && [ "$(statval "$ostat" d)" -gt 0 ] \
   && [ "$(statval "$ostat" before_null_on_u_d)" = 0 ] && [ "$(statval "$ostat" d_not_cancelled)" = 0 ] \
   && [ "$(sinceval "$onew" c)" -gt 0 ] && [ "$(sinceval "$onew" u)" -gt 0 ]; then
    pass AC7 "orders: $ostat_hist | since T0: c=$(sinceval "$onew" c) u=$(sinceval "$onew" u) latency_p95_ms=$(sinceval "$onew" lat_p95)"
else
    fail AC7 "orders: ${ostat_hist:-<no events>} | since T0: c=$(sinceval "$onew" c) u=$(sinceval "$onew" u) bad_lines=$(sinceval "$onew" bad) (need c, u > 0)"
fi

# AC8 – master data: snapshot sizes and streamed updates. "Streamed updates" must include at least one u committed
# in this run (the fixture UPDATE guarantees one per table when capture works).
AVRO shop.public.customers 20 >"$TMP/customers.json"
AVRO shop.public.products 20 >"$TMP/products.json"
cstat=$(CDCSTAT <"$TMP/customers.json")
pstat=$(CDCSTAT <"$TMP/products.json")
cnew=$(SINCE "$TMP/customers.json" "$T0_MS")
pnew=$(SINCE "$TMP/products.json" "$T0_MS")
# Whole-topic latency dropped from the message for the same reason as in AC7 (AC11 is the latency check).
cstat_hist="${cstat% latency_p95_ms=*}"; pstat_hist="${pstat% latency_p95_ms=*}"
if [ -n "$cstat" ] && [ -n "$pstat" ] \
   && [ "$(statval "$cstat" r)" -eq 60 ] && [ "$(sinceval "$cnew" u)" -gt 0 ] \
   && [ "$(statval "$pstat" r)" -eq 40 ] && [ "$(sinceval "$pnew" u)" -gt 0 ] \
   && [ "$(statval "$cstat" before_null_on_u_d)" = 0 ] && [ "$(statval "$pstat" before_null_on_u_d)" = 0 ]; then
    pass AC8 "customers: $cstat_hist u_since_T0=$(sinceval "$cnew" u) | products: $pstat_hist u_since_T0=$(sinceval "$pnew" u)"
else
    fail AC8 "customers: ${cstat_hist:-<no events>} u_since_T0=$(sinceval "$cnew" u) | products: ${pstat_hist:-<no events>} u_since_T0=$(sinceval "$pnew" u)"
fi

# AC9 (fixture result) – the test-row events committed since T0 are exactly c, u, d in this order (older fixture
# runs stay in the topic and must not count); price before/after on that u; row counts back to the seed.
c_new=$(SINCE "$TMP/customers.json" "$T0_MS" 'cdc-test@example.com')
p_new=$(SINCE "$TMP/products.json" "$T0_MS" 'SKU-9999')
c_seq=$(sinceval "$c_new" seq); p_seq=$(sinceval "$p_new" seq)
price_ok=$(python3 -c '
import sys, json
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
t0 = int(sys.argv[2]); ok = False
for l in open(sys.argv[1]):
    if not l.startswith("{") or "SKU-9999" not in l: continue
    e = json.loads(l)
    if e["op"] == "u" and un(e["source"]["ts_ms"]) >= t0:
        ok = un(e["before"])["unit_price"] == "1.23" and un(e["after"])["unit_price"] == "2.34"
print(ok)' "$TMP/products.json" "$T0_MS")
counts=$(echo "SELECT (SELECT count(*) FROM customers),(SELECT count(*) FROM products)" | PSQL 2>&1)
if [ "$FIXTURE_OK" = 1 ] && [ "$c_seq" = cud ] && [ "$p_seq" = cud ] && [ "$price_ok" = True ] \
   && [ "$counts" = "60|40" ]; then
    pass AC9 "since T0: customers ops=$c_seq products ops=$p_seq unit_price 1.23->2.34 counts=$counts"
else
    fail AC9 "fixture_ok=$FIXTURE_OK since T0: customers ops='$c_seq' products ops='$p_seq' (want 'cud') price_ok=$price_ok counts=$counts"
fi

# AC10 – first orders update has a full before image; only status and updated_ts differ
ac10=$(grep '"op":"u"' "$TMP/orders.json" | head -n 1 | python3 -c '
import sys, json
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
try:
    e = json.loads(sys.stdin.read()); b, a = un(e["before"]), un(e["after"])
except Exception:
    print("FAIL no parsable u event"); sys.exit()
if not b or not a:
    print("FAIL u event without before/after: before=%s after=%s" % (b, a)); sys.exit()
diff = sorted(k for k in a if b.get(k) != a.get(k))
ok = b is not None and len(b) == 11 and b["status"] != a["status"] and set(diff) <= {"status", "updated_ts"}
print("%s order_id=%s before_cols=%d status %s->%s differing=%s" % ("PASS" if ok else "FAIL", a["order_id"],
      len(b or {}), b["status"], a["status"], ",".join(diff)))')
case "$ac10" in
    PASS*) pass AC10 "${ac10#PASS }" ;;
    *)     fail AC10 "${ac10#FAIL }" ;;
esac

# AC22 – written out without helpers, as the spec requires: decoded c/u/d for every table, readable sample lines.
# Anchored to T0 as well: customers/products need c, u, d since T0 (the fixture), orders c and u since T0.
# LIVE (spec AC14 "M" check): the newest order in Postgres, read before the orders topic, must have its c event,
# so a connector that is RUNNING but no longer emits is caught.
live_m=$(echo "SELECT max(order_id) FROM orders" | PSQL 2>/dev/null)
for t in $TABLES; do
    # stderr kept in its own file: decode errors (wrong magic byte, unknown schema id) are printed there.
    # One-shot container, not exec (F10, see AVRO above).
    $COMPOSE run --rm --no-deps -T --entrypoint timeout schema-registry 40 kafka-avro-console-consumer \
        --bootstrap-server kafka:29092 --property schema.registry.url=http://schema-registry:8081 \
        --consumer-property enable.auto.commit=false --property print.key=true --topic "shop.public.$t" --from-beginning \
        2>"$TMP/ac22-$t.err" >"$TMP/ac22-$t.txt"
    ops=$(grep -oE '"op":"[cud]"' "$TMP/ac22-$t.txt" | sort | uniq -c | tr -s ' ' | tr '\n' ' ')
    new=$(SINCE "$TMP/ac22-$t.txt" "$T0_MS")
    sample=$(grep '"op":"u"' "$TMP/ac22-$t.txt" | head -n 1)
    case "$t" in
        customers) pk=customer_id; need_new="c u d" ;;
        products)  pk=product_id;  need_new="c u d" ;;
        orders)    pk=order_id;    need_new="c u" ;;
    esac
    ok=1
    for op in c d u; do
        printf '%s' "$ops" | grep -qE "[1-9][0-9]* \"op\":\"$op\"" || ok=0
    done
    for op in $need_new; do
        [ "$(sinceval "$new" "$op")" -gt 0 ] || ok=0
    done
    printf '%s' "$sample" | grep -qE "^\{\"$pk\":[0-9]+\}" || ok=0                    # decoded key
    printf '%s' "$sample" | grep -q "\"before\":{\"shop.public.$t.Value\":{\"$pk\":" || ok=0  # named row fields
    if [ "$t" != customers ]; then
        printf '%s' "$sample" | grep -qE '"unit_price":"[0-9]+\.[0-9]{2}"' || ok=0     # decimals as strings
    fi
    decode_err=$(grep -m1 -E 'Unknown magic byte|Error deserializing|SerializationException|Schema .*not found' \
        "$TMP/ac22-$t.err" | cut -c1-200)
    [ -z "$decode_err" ] || ok=0
    since_txt="since T0: c=$(sinceval "$new" c) u=$(sinceval "$new" u) d=$(sinceval "$new" d)"
    if [ "$ok" = 1 ]; then
        pass AC22 "$t: $ops| $since_txt | sample: $(printf '%s' "$sample" | cut -c1-160)..."
    else
        fail AC22 "$t: ops=[$ops] $since_txt (need > 0: $need_new) decode_err=[$decode_err] sample: $(printf '%s' "$sample" | cut -c1-300)"
    fi
done

# AC11 – capture latency of THIS run: p95 of (ts_ms - source.ts_ms) over orders events committed since T0, taken
# from the AC22 read (the longest window after T0). Needs a minimum sample, so a near-empty window cannot PASS.
AC11_MIN_EVENTS="${SMOKE_AC11_MIN_EVENTS:-20}"
lnew=$(SINCE "$TMP/ac22-orders.txt" "$T0_MS")
lat_n=$(sinceval "$lnew" lat_n); lat_p95=$(sinceval "$lnew" lat_p95)
if [ "${lat_n:-0}" -lt "$AC11_MIN_EVENTS" ]; then
    fail AC11 "only ${lat_n:-0} orders events since T0 (need >= $AC11_MIN_EVENTS for a p95); bad_lines=$(sinceval "$lnew" bad)"
elif [ "$lat_p95" != None ] && [ "$lat_p95" -le 5000 ]; then
    pass AC11 "latency_p95_ms=$lat_p95 (<= 5000) over $lat_n orders events since T0"
else
    fail AC11 "latency_p95_ms=$lat_p95 over $lat_n orders events since T0 (limit 5000)"
fi

if [ -n "$live_m" ] && grep "^{\"order_id\":$live_m}" "$TMP/ac22-orders.txt" | grep -q '"op":"c"'; then
    pass LIVE "newest order_id=$live_m in Postgres has its c event in shop.public.orders"
else
    fail LIVE "newest order_id=${live_m:-<none>} in Postgres has no c event in shop.public.orders (capture stalled?)"
fi

# ==== 4. Task 3 checks (spec task-3 AC19: T3-AC2..T3-AC8, T3-AC11, T3-AC20) ========================================
info "Task 3 checks (Python consumer)"

# ---- spec helpers (docs/specs/task-3.md, block 5), adapted: `docker compose` -> $COMPOSE ----------------------------
KCLI() { local tool=$1; shift; $COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/$tool --bootstrap-server kafka:29092 "$@"; }
# On-demand consumer (assign(), no group): all matched topics from the beginning, json lines, exit 0 at the end
# offsets taken at start. Same command as `make consume-json`. $1 = optional topic regex.
CONSUME() { $COMPOSE run --rm --no-deps -T -e CONSUMER_OUTPUT=json -e CONSUMER_FROM_BEGINNING=true \
  -e CONSUMER_EXIT_AT_END=true ${1:+-e CONSUMER_TOPIC_PATTERN="$1"} consumer; }
JSTAT() { python3 -c '
import sys, json, re, collections
since = int(sys.argv[1]); by = collections.defaultdict(list)
for l in sys.stdin:
    if l.startswith("{"): e = json.loads(l); by[e["topic"]].append(e)
PREC = {"unit_price": 2, "total_amount": 2, "weight_kg": 3}
for t, ev in sorted(by.items()):
    offs = [e["offset"] for e in ev]; s = sorted(offs)
    gaps = sum(1 for a, b in zip(s, s[1:]) if b > a + 1); dups = len(s) - len(set(s))
    ev = [e for e in ev if not e.get("tombstone")]
    ops = collections.Counter(e["op"] for e in ev)
    inv = sum(1 for e in ev if not ((e["op"] in ("r","c") and e["before"] is None and e["after"] is not None)
              or (e["op"] == "u" and e["before"] is not None and e["after"] is not None)
              or (e["op"] == "d" and e["before"] is not None and e["after"] is None)))
    rows = [r for e in ev for r in (e["before"], e["after"]) if r]
    wrapped = sum(1 for r in rows for v in r.values() if isinstance(v, dict))
    baddec = sum(1 for r in rows for k, p in PREC.items() if k in r and not re.fullmatch(r"-?\d+\.\d{%d}" % p, str(r[k])))
    badkey = sum(1 for e in ev if any((e["after"] or e["before"]).get(k) != v for k, v in e["key"].items()))
    lat = sorted(e["consumed_ts_ms"] - e["source"]["ts_ms"] for e in ev if e["op"] != "r" and e["source"]["ts_ms"] >= since)
    p95 = lat[int(0.95 * (len(lat) - 1))] if lat else None
    print(t, "n=%d first=%d last=%d gaps=%d dups=%d" % (len(offs), s[0], s[-1], gaps, dups), dict(sorted(ops.items())),
          "invariant_violations=%d union_wrapped=%d bad_decimals=%d bad_keys=%d latency_p95_ms=%s latency_n=%d"
          % (inv, wrapped, baddec, badkey, p95, len(lat)))' "${1:-0}"; }
# ---------------------------------------------------------------------------------------------------------------------

# Value lookup in a JSTAT line: jstatval '<line>' u -> count of op u; jstatval '<line>' gaps -> 0
jstatval() { python3 -c '
import sys, ast
line, k = sys.argv[1], sys.argv[2]
a, b = line.index("{"), line.index("}") + 1
ops = ast.literal_eval(line[a:b])
kv = dict(p.split("=", 1) for p in (line[:a] + line[b:]).split() if "=" in p)
print(ops.get(k, 0) if len(k) == 1 else kv.get(k, "None"))' "$1" "$2" 2>/dev/null || echo None; }
# "topic:partition:offset" lines -> offset of partition 0 of topic $2
offset_of() { printf '%s\n' "$1" | sed -n "s/^$2:0://p" | head -n 1; }
T3_TOPICS="shop.public.customers shop.public.orders shop.public.products"

# T3-AC2 – single-node KRaft: one voter, leader 1, metadata log advancing; no ZooKeeper service
quorum=$(KCLI kafka-metadata-quorum.sh describe --status 2>&1)
q_leader=$(printf '%s\n' "$quorum" | sed -n 's/^LeaderId:[[:space:]]*//p')
q_voters=$(printf '%s\n' "$quorum" | sed -n 's/^CurrentVoters:[[:space:]]*//p')
q_hw=$(printf '%s\n' "$quorum" | sed -n 's/^HighWatermark:[[:space:]]*//p')
zk=$($COMPOSE ps --services 2>/dev/null | grep -ci zookeeper)
if [ "$q_leader" = 1 ] && [ "$q_voters" = "[1]" ] && [ "${q_hw:-0}" -gt 0 ] 2>/dev/null && [ "$zk" = 0 ]; then
    pass T3-AC2 "LeaderId=$q_leader CurrentVoters=$q_voters HighWatermark=$q_hw zookeeper_services=$zk"
else
    fail T3-AC2 "LeaderId=$q_leader CurrentVoters=$q_voters HighWatermark=$q_hw zookeeper_services=$zk"
fi

# T3-AC3 – dual listeners as designed (functional proof: T3-AC7 in-network; host access AC15 is manual)
# shellcheck disable=SC2016  # expansion must happen in the container
listeners=$($COMPOSE exec -T kafka sh -c 'echo "$KAFKA_LISTENERS|$KAFKA_ADVERTISED_LISTENERS"' 2>&1 | tr -d '\r')
kport=$($COMPOSE port kafka 9092 2>&1)
if [ "${listeners%%|*}" = "INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093" ] \
   && printf '%s' "${listeners#*|}" | grep -qxE 'INTERNAL://kafka:29092,EXTERNAL://localhost:[0-9]+' \
   && printf '%s' "$kport" | grep -qxE '127\.0\.0\.1:[0-9]+'; then
    pass T3-AC3 "listeners=${listeners%%|*} advertised=${listeners#*|} host_port=$kport"
else
    fail T3-AC3 "listeners=${listeners%%|*} advertised=${listeners#*|} host_port=$kport"
fi

# T3-AC4 – topic contract enforced by the broker
ac4_ok=1; ac4_msg=""
for t in $T3_TOPICS; do
    d=$(KCLI kafka-topics.sh --describe --topic "$t" 2>&1 | head -n 1)
    if printf '%s' "$d" | grep -q 'PartitionCount: 1' && printf '%s' "$d" | grep -q 'ReplicationFactor: 1' \
       && printf '%s' "$d" | grep -q 'cleanup.policy=delete' && printf '%s' "$d" | grep -q 'retention.ms=604800000'; then
        ac4_msg="$ac4_msg $t:ok"
    else
        ac4_ok=0; ac4_msg="$ac4_msg $t:[$(printf '%s' "$d" | cut -c1-200)]"
    fi
done
co=$(KCLI kafka-topics.sh --describe --topic __consumer_offsets 2>&1 | head -n 1)
printf '%s' "$co" | grep -q 'ReplicationFactor: 1' || { ac4_ok=0; ac4_msg="$ac4_msg __consumer_offsets:[$co]"; }
if [ "$ac4_ok" = 1 ]; then
    pass T3-AC4 "partitions=1 rf=1 delete 7d:$ac4_msg; __consumer_offsets rf=1"
else
    fail T3-AC4 "$ac4_msg"
fi

# T3-AC5 – Schema Registry manages schemas: subjects, BACKWARD, versions, an incompatible schema is rejected.
# curl runs inside the registry container (no JVM, F10 allows it) so the check does not depend on host ports.
subjects=$(SR_GET /subjects 2>&1)
compat=$(SR_GET /config 2>&1)
versions=$(SR_GET /subjects/shop.public.orders-value/versions 2>&1)
is_compat=$($COMPOSE exec -T schema-registry curl -sS --max-time 10 -X POST \
    -H 'Content-Type: application/vnd.schemaregistry.v1+json' --data '{"schema":"\"string\""}' \
    http://localhost:8081/compatibility/subjects/shop.public.orders-value/versions/latest 2>&1)
missing=""
for t in $TABLES; do
    for kv in key value; do
        printf '%s' "$subjects" | grep -q "\"shop.public.$t-$kv\"" || missing="$missing shop.public.$t-$kv"
    done
done
if [ -z "$missing" ] && [ "$compat" = '{"compatibilityLevel":"BACKWARD"}' ] \
   && printf '%s' "$versions" | grep -qE '^\[1(,[0-9]+)*\]$' && [ "$is_compat" = '{"is_compatible":false}' ]; then
    pass T3-AC5 "6 CDC subjects, config=$compat orders-value versions=$versions incompatible schema -> $is_compat"
else
    fail T3-AC5 "missing:[$missing] config=$compat versions=$versions compat_check=$is_compat"
fi

# T3-AC6 – the long-running service decodes all CDC topics (in-network), no ERROR/Traceback in its log
svc_counts=$($COMPOSE logs --no-log-prefix consumer 2>/dev/null | grep -oE '^shop\.public\.[a-z]+' | sort | uniq -c \
    | awk '{print $2 ":" $1}' | tr '\n' ' ')
svc_err=$($COMPOSE logs consumer 2>/dev/null | grep -cE ' ERROR |Traceback')
svc_state=$($COMPOSE ps consumer 2>/dev/null | tail -n +2 | grep -oE '\((healthy|unhealthy|health: starting)\)')
ac6_ok=1
for t in $T3_TOPICS; do printf '%s' "$svc_counts" | grep -qE "(^| )$t:[1-9]" || ac6_ok=0; done
if [ "$ac6_ok" = 1 ] && [ "$svc_err" = 0 ] && [ "$svc_state" = "(healthy)" ]; then
    pass T3-AC6 "service $svc_state printed: $svc_counts| ERROR/Traceback lines: $svc_err"
else
    fail T3-AC6 "service state=${svc_state:-<not running>} printed: [$svc_counts] ERROR/Traceback lines: $svc_err"
fi

# T3-AC7 – completeness of a from-beginning read: log start .. end offset, no gaps, no duplicates, only CDC topics.
# End offsets E are taken BEFORE the read, so last + 1 >= E holds even while the simulator keeps writing.
ends=$(KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -1 2>/dev/null)
starts=$(KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -2 2>/dev/null)
CONSUME >"$TMP/t3.jsonl" 2>"$TMP/t3.err"; t3_rc=$?
JSTAT <"$TMP/t3.jsonl" >"$TMP/t3.stat"
t3_summary=$(grep -m1 -o 'summary consumed=.*' "$TMP/t3.err")
out_topics=$(cut -d' ' -f1 "$TMP/t3.stat" | tr '\n' ' ')
adhoc=$(KCLI kafka-consumer-groups.sh --list 2>/dev/null | grep -c '\.adhoc$')
ac7_ok=1; ac7_msg=""
[ "$t3_rc" = 0 ] || ac7_ok=0
[ "$out_topics" = "$T3_TOPICS " ] || ac7_ok=0
printf '%s' "$t3_summary" | grep -q ' errors=0 ' || ac7_ok=0
[ "$adhoc" = 0 ] || ac7_ok=0
for t in $T3_TOPICS; do
    line=$(grep "^$t " "$TMP/t3.stat")
    e=$(offset_of "$ends" "$t"); ls=$(offset_of "$starts" "$t")
    first=$(jstatval "$line" first); last=$(jstatval "$line" last)
    gaps=$(jstatval "$line" gaps); dups=$(jstatval "$line" dups)
    if [ -n "$line" ] && [ "$first" = "${ls:-x}" ] && [ "$gaps" = 0 ] && [ "$dups" = 0 ] \
       && [ "$((last + 1))" -ge "${e:-999999999}" ] 2>/dev/null; then
        ac7_msg="$ac7_msg $t:first=$first,last=$last,end=$e"
    else
        ac7_ok=0; ac7_msg="$ac7_msg $t:[first=$first start=$ls last=$last end=$e gaps=$gaps dups=$dups]"
    fi
done
if [ "$ac7_ok" = 1 ]; then
    pass T3-AC7 "rc=$t3_rc gaps=0 dups=0$ac7_msg | adhoc_groups=0 | $t3_summary"
else
    fail T3-AC7 "rc=$t3_rc topics=[$out_topics] adhoc_groups=$adhoc$ac7_msg | ${t3_summary:-<no summary>} | stderr: $(grep -v ' INFO ' "$TMP/t3.err" | head -n 3 | tr '\n' ' ' | cut -c1-300)"
fi

# T3-AC8 – fidelity of the decoded values (contract E5/E6), same read as T3-AC7. The Task 2 fixture of this run
# guarantees c/u/d on customers and products.
ac8_ok=1; ac8_msg=""
for t in $T3_TOPICS; do
    line=$(grep "^$t " "$TMP/t3.stat")
    for op in r c u d; do [ "$(jstatval "$line" "$op")" -gt 0 ] 2>/dev/null || ac8_ok=0; done
    for k in invariant_violations union_wrapped bad_decimals bad_keys; do
        [ "$(jstatval "$line" "$k")" = 0 ] || ac8_ok=0
    done
    ac8_msg="$ac8_msg | $(printf '%s' "$line" | sed 's/ latency_p95_ms=.*//')"
done
if [ "$ac8_ok" = 1 ]; then
    pass T3-AC8 "r/c/u/d > 0, all counters 0$ac8_msg"
else
    fail T3-AC8 "need r,c,u,d > 0 and invariant_violations/union_wrapped/bad_decimals/bad_keys = 0$ac8_msg"
fi

# T3-AC11 – end-to-end freshness PG commit -> printed, over new events only: a throwaway group starting at
# `latest`, stopped by CONSUMER_MAX_SECONDS (clean exit, no `timeout` kill). The group is deleted afterwards,
# otherwise `--list` collects one group per run for 7 days (ADR 0003 section 3).
T3_LAT_SEC="${SMOKE_T3_LATENCY_SEC:-90}"
lat_group="t3-latency-$$-$RANDOM"
T0_T3=$(date -u +%s%3N)
LAT_GROUP="$lat_group"; LAT_RUN="$lat_group"   # known container name, so the exit trap can stop it
$COMPOSE run --rm --no-deps -T --name "$LAT_RUN" -e CONSUMER_OUTPUT=json -e CONSUMER_MAX_SECONDS="$T3_LAT_SEC" \
    -e CONSUMER_AUTO_OFFSET_RESET=latest -e CONSUMER_GROUP_ID="$lat_group" consumer >"$TMP/lat.jsonl" 2>"$TMP/lat.err"
lat_rc=$?
LAT_RUN=""
deleted=0
if delete_group "$lat_group"; then deleted=1; LAT_GROUP=""; fi
lline=$(JSTAT "$T0_T3" <"$TMP/lat.jsonl" | grep '^shop.public.orders ')
lat_n=$(jstatval "$lline" latency_n); lat_p95=$(jstatval "$lline" latency_p95_ms)
if [ "$lat_rc" = 0 ] && [ "${lat_n:-0}" -ge "$AC11_MIN_EVENTS" ] 2>/dev/null && [ "$lat_p95" != None ] \
   && [ "$lat_p95" -le 5000 ] && [ "$deleted" = 1 ]; then
    pass T3-AC11 "latency_p95_ms=$lat_p95 (<= 5000) over $lat_n orders events in ${T3_LAT_SEC}s; group $lat_group deleted"
else
    fail T3-AC11 "rc=$lat_rc latency_p95_ms=$lat_p95 latency_n=${lat_n:-0} (need >= $AC11_MIN_EVENTS, <= 5000 ms) group_deleted=$deleted"
fi

# ==== 5. Task 4 checks (spec task-4 AC19: T4-AC3..T4-AC6, T4-AC8, T4-AC10, T4-AC17; ADR 0004) ======================
# Read-only against the running `spark` service: one-shot `compose run spark` containers for spark-sql (never `exec`
# into the job, spec R12). The simulator keeps writing, so completeness (T4-AC4) is checked against end offsets taken
# BEFORE a wait of > 2 triggers, and the op distribution (T4-AC5) over exactly the offsets the T3-AC7 consumer read.
info "Task 4 checks (Spark Structured Streaming)"

# ---- spec helpers (docs/specs/task-4.md, block 5), adapted: `docker compose` -> $COMPOSE -------------------------------
SPARK_SQL() { $COMPOSE run --rm --no-deps -T --entrypoint /opt/spark/bin/spark-sql spark \
  --master 'local[1]' --driver-memory 512m --conf spark.ui.enabled=false \
  --conf spark.sql.session.timeZone=UTC -S -e "$1" 2>/dev/null; }
# Task 5 (ADR 0005 section 4): the change rows of Task 4 are now the Delta bronze tables on MinIO (same contract), so the
# T4 checks keep their assertions and read delta.`s3a://lake/bronze/<table>` instead of parquet.`/data/lake/changes/…`.
# Spec task-5 helpers: D = Delta path for SQL; MC = mc in a one-shot container of the MinIO image (root login from its
# env, alias `local`); MCSH = several mc calls in ONE such container (saves a container start per call).
D() { echo "delta.\`s3a://$BUCKET/$1\`"; }
MC() { $COMPOSE run --rm --no-deps -T --entrypoint mc-local minio-init "$@"; }
# shellcheck disable=SC2016  # expansion must happen in the container
MCSH() { $COMPOSE run --rm --no-deps -T --entrypoint sh minio-init -c \
  'mc alias set local "$MINIO_URL" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && '"$1"; }
# ---------------------------------------------------------------------------------------------------------------------
# Rows of the combined SQL result that start with label $1 (tab-separated), label removed.
t4rows() { grep -P "^$1\t" "$TMP/t4.tsv" | cut -f2-; }

# T4-AC3 – every query of the design is making progress, and the job log has no error. Only the log of the CURRENT
# run counts (since the container's last start): an expected restart (new schema id, ADR 0004 O5.1; a broker outage)
# logs one ERROR before the restart and would otherwise fail this check forever.
t4_since=$(docker inspect -f '{{.State.StartedAt}}' "$($COMPOSE ps -q spark)" 2>/dev/null)
t4_log() { $COMPOSE logs --no-log-prefix ${t4_since:+--since "$t4_since"} spark 2>/dev/null; }
t4_counts=$(t4_log | grep -oE 'progress query=[a-z_0-9]+' | sort | uniq -c \
    | awk '{sub("query=", "", $3); print $3 ":" $1}' | tr '\n' ' ')
t4_err=$(t4_log | grep -cE ' ERROR |Traceback|StreamingQueryException')
t4_state=$($COMPOSE ps spark 2>/dev/null | tail -n +2 | grep -oE '\((healthy|unhealthy|health: starting)\)')
ac3_ok=1
for q in changes_customers changes_products changes_orders order_flow_1m order_flow_1m_console; do
    printf '%s' "$t4_counts" | grep -qE "(^| )$q:[1-9]" || ac3_ok=0
done
if [ "$ac3_ok" = 1 ] && [ "$t4_err" = 0 ] && [ "$t4_state" = "(healthy)" ]; then
    pass T4-AC3 "spark $t4_state since $t4_since progress lines: $t4_counts| ERROR/Traceback/StreamingQueryException: $t4_err"
else
    fail T4-AC3 "spark state=${t4_state:-<not running>} progress lines: [$t4_counts] ERROR/Traceback/StreamingQueryException: $t4_err"
fi

# T4-AC6 reference: current customers with a null city in PG, read 2 s BEFORE (p1) and right AFTER (p2) the end
# offsets. The simulator only moves a customer to another non-null city, so this count can only go down; the Spark
# replay up to the end offsets (capture latency < 2 s) must therefore lie in [p2, p1] (exact when nothing changed).
t4_city_pg1=$(echo "SELECT count(*) FROM customers WHERE city IS NULL" | PSQL 2>/dev/null)
sleep 2
# End offsets BEFORE the wait: everything below them must be in the Spark output after > 2 triggers (10 s each).
t4_ends=$(KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -1 2>/dev/null)
t4_city_pg2=$(echo "SELECT count(*) FROM customers WHERE city IS NULL" | PSQL 2>/dev/null)
t4_starts=$(KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -2 2>/dev/null)
sleep 30
# Upper offset per topic of the T3-AC7 consumer read (the reference for T4-AC5) + its op counts up to that offset.
python3 - "$TMP/t3.jsonl" >"$TMP/t4-ref.txt" <<'PY'
import collections, json, sys
last, ops = {}, collections.defaultdict(collections.Counter)
for l in open(sys.argv[1]):
    if not l.startswith("{"): continue
    e = json.loads(l); t = e["topic"].rsplit(".", 1)[-1]
    last[t] = max(last.get(t, -1), e["offset"])
    if not e.get("tombstone"): ops[t][e["op"]] += 1
for t in sorted(last):
    print(t, last[t], " ".join("%s=%d" % kv for kv in sorted(ops[t].items())))
PY
# Quarantine tables exist only after the first rejected message: query only those that have a Delta log.
qdirs=$(MCSH "for t in customers products orders; do mc stat local/$BUCKET/bronze/quarantine/\$t/_delta_log/00000000000000000000.json >/dev/null 2>&1 && echo \$t; done" \
    2>/dev/null | tr -d '\r')
q=""
for t in $TABLES; do
    printf '%s\n' "$qdirs" | grep -qx "$t" && q="$q SELECT 'q', '$t', count(*) FROM $(D bronze/quarantine/$t);"
    last=$(awk -v t="$t" '$1 == t {print $2}' "$TMP/t4-ref.txt"); last=${last:--1}
    q="$q SELECT 'cnt', '$t', count(*), count(DISTINCT kafka_offset), min(kafka_offset), max(kafka_offset) FROM $(D bronze/$t);"
    q="$q SELECT 'ops', '$t', concat_ws(' ', sort_array(collect_list(concat(cdc_op, '=', n)))) FROM (SELECT cdc_op, count(*) n FROM $(D bronze/$t) WHERE kafka_offset <= $last GROUP BY cdc_op);"
    q="$q SELECT 'snap', '$t', count(*) FROM $(D bronze/$t) WHERE cdc_is_snapshot <> (cdc_op = 'r');"
done
q="$q SELECT 'types_o', typeof(unit_price), typeof(total_amount), typeof(order_ts), typeof(updated_ts), typeof(order_id), typeof(is_gift), typeof(cdc_source_ts) FROM $(D bronze/orders) LIMIT 1;"
q="$q SELECT 'types_p', typeof(weight_kg), typeof(created_ts) FROM $(D bronze/products) LIMIT 1;"
q="$q SELECT 'nulls_o', count(*) FROM $(D bronze/orders) WHERE order_ts IS NULL OR updated_ts IS NULL OR unit_price IS NULL OR total_amount IS NULL OR status IS NULL;"
q="$q SELECT 'nulls_p', count(*) FROM $(D bronze/products) WHERE unit_price IS NULL OR weight_kg IS NULL OR created_ts IS NULL;"
c_end=$(offset_of "$t4_ends" shop.public.customers); c_end=${c_end:-0}
q="$q SELECT 'city', count_if(city IS NULL), count_if(city = '') FROM $(D bronze/customers);"
q="$q SELECT 'city_now', count(*) FROM (SELECT city, cdc_op, row_number() OVER (PARTITION BY customer_id ORDER BY kafka_offset DESC) rn FROM $(D bronze/customers) WHERE kafka_offset < $c_end) WHERE rn = 1 AND cdc_op <> 'd' AND city IS NULL;"
q="$q SELECT 'trans', coalesce(status_transition, 'NULL'), count(*), min(status_dwell_sec) FROM $(D bronze/orders) WHERE cdc_op = 'u' GROUP BY 2 ORDER BY 2;"
q="$q SELECT 'amount_bad', count(*) FROM $(D bronze/orders) WHERE is_amount_ok = false;"
q="$q SELECT 'purge_bad', count(*) FROM $(D bronze/orders) WHERE cdc_op = 'd' AND status <> 'CANCELLED';"
q="$q SELECT 'fresh', percentile_approx(unix_millis(ingest_ts) - unix_millis(cdc_source_ts), 0.95), count(*) FROM $(D bronze/orders) WHERE cdc_source_ts >= timestamp_millis($T0_MS) AND cdc_op <> 'r';"
SPARK_SQL "$q" >"$TMP/t4.tsv"

# T4-AC4 – completeness: per table count = distinct = max - min + 1 (0 gaps, 0 duplicates), min = log start offset,
# max + 1 >= end offset taken before the wait; 0 quarantined rows on the CDC topics
ac4_ok=1; ac4_msg=""
for t in $TABLES; do
    read -r n nd mn mx <<<"$(t4rows cnt | awk -F'\t' -v t="$t" '$1 == t {print $2, $3, $4, $5}')"
    qn=$(t4rows q | awk -F'\t' -v t="$t" '$1 == t {print $2}'); qn=${qn:-0}
    e=$(offset_of "$t4_ends" "shop.public.$t"); ls=$(offset_of "$t4_starts" "shop.public.$t")
    if [ -n "${n:-}" ] && [ "$n" = "$nd" ] && [ "$n" = "$((mx - mn + 1))" ] && [ "$mn" = "${ls:-x}" ] \
       && [ "$((mx + 1))" -ge "${e:-999999999}" ] && [ "$qn" = 0 ] 2>/dev/null; then
        ac4_msg="$ac4_msg $t:n=$n,offsets=$mn..$mx,end=$e,quarantine=$qn"
    else
        ac4_ok=0; ac4_msg="$ac4_msg $t:[n=${n:-} distinct=${nd:-} min=${mn:-} (log start $ls) max=${mx:-} end=$e quarantine=$qn]"
    fi
done
if [ "$ac4_ok" = 1 ]; then pass T4-AC4 "0 gaps, 0 duplicates, 0 quarantined:$ac4_msg"; else fail T4-AC4 "$ac4_msg"; fi

# T4-AC5 – unwrap: op distribution per table = the reference consumer over the same offsets; cdc_is_snapshot only on r
ac5_ok=1; ac5_msg=""
for t in $TABLES; do
    ref=$(awk -v t="$t" '$1 == t {$1 = ""; $2 = ""; sub(/^  /, ""); print}' "$TMP/t4-ref.txt")
    got=$(t4rows ops | awk -F'\t' -v t="$t" '$1 == t {print $2}')
    snap=$(t4rows snap | awk -F'\t' -v t="$t" '$1 == t {print $2}')
    if [ -n "$ref" ] && [ "$ref" = "$got" ] && [ "$snap" = 0 ]; then
        ac5_msg="$ac5_msg | $t: $got"
    else
        ac5_ok=0; ac5_msg="$ac5_msg | $t: spark=[$got] consumer=[$ref] snapshot_flag_mismatch=$snap"
    fi
done
if [ "$ac5_ok" = 1 ]; then pass T4-AC5 "op counts = consumer reference, cdc_is_snapshot only on r$ac5_msg"; else fail T4-AC5 "$ac5_msg"; fi

# T4-AC6 – types, no nulls in NOT NULL columns (variable-fraction timestamps parsed), city nulls kept as null
types_o=$(t4rows types_o | tr '\t' ' '); types_p=$(t4rows types_p | tr '\t' ' ')
nulls_o=$(t4rows nulls_o); nulls_p=$(t4rows nulls_p); city=$(t4rows city | tr '\t' ' '); city_now=$(t4rows city_now)
city_cmp="current-state city IS NULL: spark=$city_now pg=$t4_city_pg1..$t4_city_pg2"
if [ "$types_o" = "decimal(10,2) decimal(10,2) timestamp timestamp int boolean timestamp" ] \
   && [ "$types_p" = "decimal(10,3) timestamp" ] && [ "$nulls_o" = 0 ] && [ "$nulls_p" = 0 ] \
   && printf '%s' "$city" | grep -qE '^[0-9]+ 0$' \
   && [ -n "$city_now" ] && [ "$city_now" -ge "${t4_city_pg2:-x}" ] 2>/dev/null && [ "$city_now" -le "${t4_city_pg1:-x}" ] 2>/dev/null; then
    pass T4-AC6 "orders: $types_o | products: $types_p | NOT NULL violations 0/0 | $city_cmp | change rows city null=${city% *} empty=${city#* }"
else
    fail T4-AC6 "orders: [$types_o] products: [$types_p] nulls orders=$nulls_o products=$nulls_p | $city_cmp | change rows city(null empty)=[$city]"
fi

# T4-AC8 – enrichment: only the five lifecycle transitions, no u without transition, dwell >= 0, amounts consistent,
# a purge carries the CANCELLED before image
trans=$(t4rows trans | awk -F'\t' '{printf "%s=%s(min %s) ", $1, $2, $3}')
bad_trans=$(t4rows trans | awk -F'\t' '$1 !~ /^(NEW->CANCELLED|NEW->PAID|PAID->CANCELLED|PAID->SHIPPED|SHIPPED->DELIVERED)$/ || $3 < 0' | wc -l)
amount_bad=$(t4rows amount_bad); purge_bad=$(t4rows purge_bad)
if [ -n "$trans" ] && [ "$bad_trans" = 0 ] && [ "$amount_bad" = 0 ] && [ "$purge_bad" = 0 ]; then
    pass T4-AC8 "transitions: $trans| is_amount_ok=false: 0 | purge not CANCELLED: 0"
else
    fail T4-AC8 "transitions: [$trans] unexpected/negative: $bad_trans | is_amount_ok=false: $amount_bad | purge not CANCELLED: $purge_bad"
fi

# T4-AC10 – end-to-end freshness PG commit -> change row (ingest_ts = batch time), orders events committed since T0
read -r f_p95 f_n <<<"$(t4rows fresh | tr '\t' ' ')"
T4_AC10_MIN_EVENTS="${SMOKE_T4_AC10_MIN_EVENTS:-${SMOKE_AC11_MIN_EVENTS:-20}}"
if [ "${f_n:-0}" -ge "$T4_AC10_MIN_EVENTS" ] 2>/dev/null && [ "${f_p95:-999999}" -le 30000 ] 2>/dev/null; then
    pass T4-AC10 "p95 commit -> change row = ${f_p95} ms (<= 30000) over $f_n orders events since T0"
else
    fail T4-AC10 "p95=${f_p95:-<none>} ms over ${f_n:-0} orders events since T0 (need >= $T4_AC10_MIN_EVENTS events, <= 30000 ms)"
fi

# ==== 6. Task 5 checks (spec task-5 AC25: T5-AC1, T5-AC4, T5-AC7, T5-AC9, T5-AC11, T5-AC12, T5-AC21, T5-AC22) =========
# ADR 0005. MinIO is read with mc in one-shot containers of the MinIO image (MC/MCSH), the lake with one-shot spark-sql
# containers; never `exec` into a running JVM.
info "Task 5 checks (MinIO + Delta lake)"
MINIO_RELEASE=RELEASE.2025-10-15T17-29-55Z
MINIO_COMMIT=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
MC_RELEASE=RELEASE.2025-08-13T08-35-41Z
MC_COMMIT=7394ce0dd2a80935aded936b09fa12cbb3cb8096
# Rows of the combined Task 5 SQL result that start with label $1 (tab-separated), label removed.
t5rows() { grep -P "^$1\t" "$TMP/t5.tsv" | cut -f2-; }

# T5-AC1 – MinIO up and pinned (local build of the pinned source), init done, bucket exists
ac1_ps=$($COMPOSE ps -a --format '{{.Service}}={{.State}}/{{.Health}}/{{.ExitCode}}' minio minio-init 2>/dev/null | sort | tr '\n' ' ')
ac1_images=$($COMPOSE config --images 2>/dev/null)
ac1_bad=$(printf '%s\n' "$ac1_images" | grep -ciE ':latest|bitnami')
ac1_minio_img=$(printf '%s\n' "$ac1_images" | grep -i minio | sort -u | tr '\n' ' ')
ac1_srv=$($COMPOSE run --rm --no-deps -T --entrypoint minio minio --version 2>/dev/null | head -n 1)
ac1_cli=$($COMPOSE run --rm --no-deps -T --entrypoint mc minio --version 2>/dev/null | head -n 1)
# The access key counts as a secret since Task 6 B1 (random keys), so it is masked before it can reach the PASS line.
# Task 7 (ADR 0007 N-D1): the final line also names the dashboard key ID since Task 7, masked the same way.
ac1_init=$($COMPOSE logs --no-log-prefix minio-init 2>/dev/null | tail -n 1 \
    | sed -E -e 's/spark_user=[^ ]+/spark_user=<masked>/' -e 's/dashboard_user=[^ ]+/dashboard_user=<masked>/')
ac1_ls=$(MC ls local/ 2>/dev/null | awk '{print $NF}' | tr '\n' ' ')
if [ "$ac1_ps" = "minio-init=exited//0 minio=running/healthy/0 " ] && [ "$ac1_bad" = 0 ] \
   && [ "$ac1_minio_img" = "mini-data-platform-minio:$MINIO_RELEASE " ] \
   && printf '%s' "$ac1_srv" | grep -qF "$MINIO_RELEASE (commit-id=$MINIO_COMMIT)" \
   && printf '%s' "$ac1_cli" | grep -qF "$MC_RELEASE (commit-id=$MC_COMMIT)" \
   && printf '%s' "$ac1_init" | grep -q "^minio-init ok bucket=$BUCKET " \
   && printf '%s' "$ac1_ls" | grep -qE "(^| )$BUCKET/( |$)"; then
    pass T5-AC1 "$ac1_ps| images :latest/bitnami=0, minio image=$ac1_minio_img| $ac1_srv | $ac1_cli | init: $ac1_init | buckets: $ac1_ls"
else
    fail T5-AC1 "ps=[$ac1_ps] latest/bitnami=$ac1_bad minio_image=[$ac1_minio_img] server=[$ac1_srv] client=[$ac1_cli] init_last_line=[$ac1_init] buckets=[$ac1_ls]"
fi

# ---- quiet window: the simulator is stopped, so Postgres, Kafka and the lake must agree EXACTLY ------------------------
info "Task 5 quiet window: stopping the simulator for ${SMOKE_QUIET_SEC}s (it is started again afterwards)"
SIM_STOPPED=1
$COMPOSE stop simulator >/dev/null 2>&1
sleep "$SMOKE_QUIET_SEC"
t5_ends=$(KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -1 2>/dev/null)
t5_starts=$(KCLI kafka-get-offsets.sh --topic 'shop\.public\..*' --time -2 2>/dev/null)
PSQL >"$TMP/t5-pg.txt" 2>&1 <<'SQL'
SELECT 'o', count(*), count(DISTINCT order_id), sum(order_id), sum(total_amount), sum((extract(epoch FROM updated_ts)*1000000)::bigint) FROM orders;
SELECT 'os', string_agg(status || '=' || n, ' ' ORDER BY status) FROM (SELECT status, count(*) n FROM orders GROUP BY 1) s;
SELECT 'c', count(*), count(DISTINCT customer_id), sum(customer_id), count(*) FILTER (WHERE city IS NULL) FROM customers;
SELECT 'p', count(*), count(DISTINCT product_id), sum(product_id) FROM products;
SELECT 'rev', count(*), sum(total_amount) FILTER (WHERE status <> 'CANCELLED') FROM orders;
SQL
pgrow() { sed -n "s/^$1|//p" "$TMP/t5-pg.txt" | tr '|' ' '; }

# One gold run like `make gold`: the service is stopped first (single writer per gold table, ADR 0005 section 6) and
# stays stopped until the gold tables are read below (its boot run would rewrite them meanwhile).
info "Task 5: one gold run (gold service stopped around a one-shot run)"
GOLD_STOPPED=1
$COMPOSE stop gold >/dev/null 2>&1
gold_t0=$(date +%s)
$COMPOSE run --rm --no-deps -T gold python3 -m app.gold >"$TMP/gold.log" 2>&1
gold_rc=$?
gold_s=$(( $(date +%s) - gold_t0 ))
gold_line=$(grep -m1 -oE 'gold run status=[a-z]+.*' "$TMP/gold.log" | cut -c1-400)

# T5-AC4 – lake layout: bronze/ silver/ gold/ _checkpoints/; every table has a Delta log with commits; one checkpoint
# dir per streaming query. Any commit file counts (Delta's log cleanup removes old commit files after 30 days).
# Checked only AFTER the gold one-shot above (review nit 5): right after a clean start the gold service may not have
# finished its first run yet, so the 5 gold batch tables would not exist and the check would false-FAIL.
T5_TABLES="bronze/customers bronze/products bronze/orders silver/customers silver/products silver/orders
gold/dim_customer gold/dim_product gold/dim_date gold/fact_orders gold/agg_daily_sales gold/agg_order_flow_1m"
T5_QUERIES="changes_customers changes_orders changes_products order_flow_1m order_flow_1m_console"
ac4_out=$(MCSH "b=local/$BUCKET
echo \"top \$(mc ls \$b/ | awk '{print \$NF}' | tr '\n' ' ')\"
for t in $(echo $T5_TABLES); do
  if mc ls \$b/\$t/_delta_log/ 2>/dev/null | grep -q '[0-9]\\{20\\}\\.json\$'; then echo \"tbl \$t ok\"; else echo \"tbl \$t missing\"; fi
done
echo \"ckpt \$(mc ls \$b/_checkpoints/ | awk '{print \$NF}' | tr -d / | sort | tr '\n' ' ')\"" 2>/dev/null | tr -d '\r')
ac4_top=$(printf '%s\n' "$ac4_out" | sed -n 's/^top //p')
ac4_missing=$(printf '%s\n' "$ac4_out" | awk '$1 == "tbl" && $3 != "ok" {printf "%s ", $2}')
ac4_ntbl=$(printf '%s\n' "$ac4_out" | awk '$1 == "tbl" && $3 == "ok"' | wc -l)
ac4_ckpt=$(printf '%s\n' "$ac4_out" | sed -n 's/^ckpt //p')
ac4_ok=1
for p in bronze/ silver/ gold/ _checkpoints/; do printf '%s' "$ac4_top" | grep -qE "(^| )$p( |$)" || ac4_ok=0; done
[ "$ac4_ntbl" = 12 ] && [ -z "$ac4_missing" ] || ac4_ok=0
[ "$ac4_ckpt" = "$(echo $T5_QUERIES) " ] || ac4_ok=0
if [ "$ac4_ok" = 1 ]; then
    pass T5-AC4 "top: $ac4_top| 12 Delta tables with _delta_log | checkpoints: $ac4_ckpt"
else
    fail T5-AC4 "top=[$ac4_top] tables_ok=$ac4_ntbl/12 missing=[$ac4_missing] checkpoints=[$ac4_ckpt] (want [$T5_QUERIES])"
fi

# Every Task 5 SQL in ONE spark-sql container (one JVM start): bronze, silver and gold of the same quiet state.
qdirs=$(MCSH "for t in customers products orders; do mc stat local/$BUCKET/bronze/quarantine/\$t/_delta_log/00000000000000000000.json >/dev/null 2>&1 && echo \$t; done" \
    2>/dev/null | tr -d '\r')
q=""
for t in $TABLES; do
    printf '%s\n' "$qdirs" | grep -qx "$t" && q="$q SELECT 'q', '$t', count(*) FROM $(D bronze/quarantine/$t);"
    q="$q SELECT 'cnt', '$t', count(*), count(DISTINCT kafka_offset), min(kafka_offset), max(kafka_offset) FROM $(D bronze/$t);"
done
# The microsecond checksum is summed as DECIMAL(38,0): a bigint sum over ~5 000+ orders (each ~1.8e15 us) overflows
# Spark's LONG and wraps negative, while PostgreSQL's sum(bigint) is an exact numeric (found in Task 6 integration).
q="$q SELECT 'o', count(*), count(DISTINCT order_id), sum(order_id), sum(total_amount), sum(CAST(unix_micros(updated_ts) AS DECIMAL(38,0))) FROM $(D silver/orders);"
q="$q SELECT 'os', concat_ws(' ', sort_array(collect_list(concat(status, '=', n)))) FROM (SELECT status, count(*) n FROM $(D silver/orders) GROUP BY 1);"
q="$q SELECT 'c', count(*), count(DISTINCT customer_id), sum(customer_id), count_if(city IS NULL) FROM $(D silver/customers);"
q="$q SELECT 'p', count(*), count(DISTINCT product_id), sum(product_id) FROM $(D silver/products);"
q="$q SELECT 'purged_in_silver', count(*) FROM $(D silver/orders) s JOIN (SELECT order_id FROM (SELECT order_id, cdc_op, row_number() OVER (PARTITION BY order_id ORDER BY kafka_offset DESC) rn FROM $(D bronze/orders)) WHERE rn = 1 AND cdc_op = 'd') d USING (order_id);"
q="$q SELECT 'dims', (SELECT count(*) FROM $(D gold/dim_customer)), (SELECT count(*) FROM $(D silver/customers)), (SELECT count(*) FROM $(D gold/dim_product)), (SELECT count(*) FROM $(D silver/products)), (SELECT count_if(customer_key = -1) FROM $(D gold/dim_customer)), (SELECT count_if(product_key = -1) FROM $(D gold/dim_product));"
q="$q SELECT 'date', count(*), min(date_key), max(date_key) FROM $(D gold/dim_date);"
q="$q SELECT 'orphans', count(*) FROM $(D gold/fact_orders) f LEFT JOIN $(D gold/dim_customer) c ON f.customer_key = c.customer_key LEFT JOIN $(D gold/dim_product) p ON f.product_key = p.product_key LEFT JOIN $(D gold/dim_date) d ON f.order_date_key = d.date_key WHERE c.customer_key IS NULL OR p.product_key IS NULL OR d.date_key IS NULL;"
q="$q SELECT 'unknown', count(*) FROM $(D gold/fact_orders) WHERE customer_key = -1 OR product_key = -1;"
q="$q SELECT 'fact', count(*), count(DISTINCT order_id) FROM $(D gold/fact_orders);"
q="$q SELECT 'created', count(DISTINCT order_id) FROM $(D bronze/orders) WHERE cdc_op IN ('r', 'c');"
q="$q SELECT 'agg', sum(orders_cnt), sum(cancelled_cnt), sum(revenue_amount) FROM $(D gold/agg_daily_sales);"
q="$q SELECT 'factk', count(*), sum(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END), sum(revenue_amount), count_if(is_purged), count_if(NOT is_purged) FROM $(D gold/fact_orders);"
q="$q SELECT 'rate_type', typeof(cancellation_rate) FROM $(D gold/agg_daily_sales) LIMIT 1;"
# Positional refs start at 2 here: column 1 is the row label, so `GROUP BY 1` / `ORDER BY 1` would group/sort by the
# constant label (no newest day, and a GROUP BY error on the fact query).
q="$q SELECT 'day_agg', order_date_key, orders_cnt, cancelled_cnt, cancellation_rate, revenue_amount FROM $(D gold/agg_daily_sales) ORDER BY 2 DESC LIMIT 1;"
q="$q SELECT 'day_fact', order_date_key, count(*), count_if(status = 'CANCELLED'), cast(round(cast(count_if(status = 'CANCELLED') AS decimal(20,0)) / count(*), 4) AS decimal(5,4)), sum(revenue_amount) FROM $(D gold/fact_orders) GROUP BY 2 ORDER BY 2 DESC LIMIT 1;"

# ---- Task 7: the dashboard probe on the same quiet gold state (ADR 0007 section 9, spec V7) --------------------------
# Gold and the simulator are both stopped, so the probe and the SQL below see the same table versions; the V7 queries
# are still pinned with VERSION AS OF the probe's versions, so a stray commit cannot make them differ. They are
# appended AFTER every Task 5 query: if one of them failed, spark-sql would stop there, and the Task 5 rows are already
# printed. Own container (`compose run`, ADR 0007 O8), same env and read-only key as the service.
info "Task 7: dashboard probe on the quiet gold state"
t7_probe_t0=$(date +%s%3N)
$COMPOSE run --rm --no-deps -T --entrypoint python dashboard -m dashboard.probe >"$TMP/t7-probe.out" 2>"$TMP/t7-probe.err"
t7_probe_rc=$?
t7_probe_ms=$(( $(date +%s%3N) - t7_probe_t0 ))
# The JSON object = the last stdout line that starts with `{` (robust to a stray line before it).
grep '^{' "$TMP/t7-probe.out" | tail -n 1 >"$TMP/t7-probe.json"
# Versions VF VP VC VD VA VW (fact, dim_product, dim_customer, dim_date, agg_daily_sales, agg_order_flow_1m) and the
# flow bounds in epoch ms; `x` = missing. Only integers ever reach the SQL text.
read -r t7_vf t7_vp t7_vc t7_vd t7_va t7_vw t7_ff t7_ft <<<"$(python3 -c '
import json, sys
from datetime import datetime, timedelta, timezone
try:
    j = json.load(open(sys.argv[1]))
except Exception:
    print("x x x x x x x x"); sys.exit(0)
def ver(t):
    v = (j.get("tables") or {}).get(t, {}).get("version")
    return str(v) if isinstance(v, int) and not isinstance(v, bool) else "x"
def ms(ts):
    if not ts: return "x"
    d = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return str((d - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(milliseconds=1))
f = j.get("order_flow") or {}
print(" ".join([ver(t) for t in ("fact_orders", "dim_product", "dim_customer", "dim_date", "agg_daily_sales",
                                 "agg_order_flow_1m")] + [ms(f.get("flow_from")), ms(f.get("flow_to"))]))
' "$TMP/t7-probe.json" 2>/dev/null)"
t7_sql=0
if [ "$t7_probe_rc" = 0 ] && ! printf '%s\n' "$t7_vf $t7_vp $t7_vc $t7_vd $t7_va $t7_vw" | grep -qw x; then
    t7_sql=1
    F7="$(D gold/fact_orders) VERSION AS OF $t7_vf"
    P7="$(D gold/dim_product) VERSION AS OF $t7_vp"
    C7="$(D gold/dim_customer) VERSION AS OF $t7_vc"
    q="$q SELECT 't7k', sum(revenue_amount), count(*), count_if(NOT is_cancelled), count_if(is_cancelled), round(sum(revenue_amount) / count_if(NOT is_cancelled), 2), cast(round(cast(count_if(is_cancelled) AS decimal(20,0)) / count(*), 4) AS decimal(5,4)) FROM $F7;"
    q="$q SELECT 't7day', order_date_key, sum(revenue_amount), count(*) FROM $F7 GROUP BY order_date_key;"
    q="$q SELECT 't7axis', count(*) FROM $(D gold/dim_date) VERSION AS OF $t7_vd WHERE date_key BETWEEN (SELECT min(order_date_key) FROM $F7) AND (SELECT max(order_date_key) FROM $F7);"
    q="$q SELECT 't7cross', count(*) FROM (SELECT order_date_key, sum(revenue_amount) r FROM $F7 GROUP BY order_date_key) f FULL OUTER JOIN $(D gold/agg_daily_sales) VERSION AS OF $t7_va a USING (order_date_key) WHERE f.r IS NULL OR a.revenue_amount IS NULL OR f.r <> a.revenue_amount;"
    q="$q SELECT 't7cat', coalesce(p.category, 'Unknown'), sum(f.revenue_amount), count(*) FROM $F7 f LEFT JOIN $P7 p ON f.product_key = p.product_key GROUP BY coalesce(p.category, 'Unknown');"
    q="$q SELECT 't7cty', coalesce(c.country, 'Unknown'), sum(f.revenue_amount), count(*) FROM $F7 f LEFT JOIN $C7 c ON f.customer_key = c.customer_key GROUP BY coalesce(c.country, 'Unknown');"
    q="$q SELECT 't7unk', count_if(f.product_key = -1 OR p.product_key IS NULL), count_if(f.customer_key = -1 OR c.customer_key IS NULL) FROM $F7 f LEFT JOIN $P7 p ON f.product_key = p.product_key LEFT JOIN $C7 c ON f.customer_key = c.customer_key;"
    q="$q SELECT 't7st', status, count(*), cast(round(cast(count(*) AS decimal(20,0)) / sum(count(*)) OVER (), 4) AS decimal(5,4)) FROM $F7 GROUP BY status;"
    q="$q SELECT 't7dr', unix_micros(min(order_ts)), unix_micros(max(order_ts)), unix_micros(max(status_ts)), count(DISTINCT order_date_key) FROM $F7;"
    if [ "$t7_ff" != x ] && [ "$t7_ft" != x ]; then
        q="$q SELECT 't7flow', unix_millis(window_start), new_orders_cnt, new_orders_amount, to_paid_cnt, to_shipped_cnt, to_delivered_cnt, to_cancelled_cnt, purged_cnt, events_cnt FROM $(D gold/agg_order_flow_1m) VERSION AS OF $t7_vw WHERE window_start BETWEEN timestamp_millis($t7_ff) AND timestamp_millis($t7_ft);"
    fi
    # Unpinned: on the quiet stack the latest fact must equal the probe's version (nothing committed since).
    q="$q SELECT 't7latest', count(*), sum(revenue_amount) FROM $(D gold/fact_orders);"
fi
SPARK_SQL "$q" >"$TMP/t5.tsv"

GOLD_STOPPED=""
gold_restart_ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)   # T5-AC21 waits for the boot run that this start triggers
$COMPOSE start gold >/dev/null 2>&1 || info "could not start the gold service again"
SIM_STOPPED=""
$COMPOSE start simulator >/dev/null 2>&1 || info "could not start the simulator again"
info "Task 5 quiet window over: simulator and gold service started again"

# T5-AC7 – bronze completeness in the quiet state: per table count = distinct = max - min + 1, min = log start offset,
# max + 1 = end offset (exact: nothing was written during the window); 0 quarantined rows
ac7_ok=1; ac7_msg=""
for t in $TABLES; do
    read -r n nd mn mx <<<"$(t5rows cnt | awk -F'\t' -v t="$t" '$1 == t {print $2, $3, $4, $5}')"
    qn=$(t5rows q | awk -F'\t' -v t="$t" '$1 == t {print $2}'); qn=${qn:-0}
    e=$(offset_of "$t5_ends" "shop.public.$t"); ls=$(offset_of "$t5_starts" "shop.public.$t")
    if [ -n "${n:-}" ] && [ "$n" = "$nd" ] && [ "$n" = "$((mx - mn + 1))" ] && [ "$mn" = "${ls:-x}" ] \
       && [ "$((mx + 1))" = "${e:-x}" ] && [ "$qn" = 0 ] 2>/dev/null; then
        ac7_msg="$ac7_msg $t:n=$n,offsets=$mn..$mx,end=$e,quarantine=$qn"
    else
        ac7_ok=0; ac7_msg="$ac7_msg $t:[n=${n:-} distinct=${nd:-} min=${mn:-} (log start $ls) max=${mx:-} end=$e quarantine=$qn]"
    fi
done
if [ "$ac7_ok" = 1 ]; then pass T5-AC7 "bronze = Kafka exactly (0 gaps, 0 duplicates):$ac7_msg"; else fail T5-AC7 "$ac7_msg"; fi

# T5-AC9 (+ AC10) – silver = Postgres exactly: counts, distinct PKs, PK sums, exact decimal sum, microsecond checksum,
# status mix, null cities; no order whose last event is a purge is left in silver
ac9_ok=1; ac9_msg=""
for k in o os c p; do
    s_val=$(t5rows "$k" | tr '\t' ' '); p_val=$(pgrow "$k")
    if [ -n "$s_val" ] && [ "$s_val" = "$p_val" ]; then
        ac9_msg="$ac9_msg | $k: $s_val"
    else
        ac9_ok=0; ac9_msg="$ac9_msg | $k: silver=[$s_val] pg=[$p_val]"
    fi
done
read -r so_n so_nd _ <<<"$(t5rows o | tr '\t' ' ')"
[ -n "${so_n:-}" ] && [ "$so_n" = "$so_nd" ] || ac9_ok=0
purged_left=$(t5rows purged_in_silver)
[ "$purged_left" = 0 ] || ac9_ok=0
if [ "$ac9_ok" = 1 ]; then
    pass T5-AC9 "silver = PG$ac9_msg | purged orders left in silver: $purged_left"
else
    fail T5-AC9 "${ac9_msg# | } | purged orders left in silver: ${purged_left:-<none>} (orders o=count,distinct,sum(id),sum(total),sum(micros))"
fi

# T5-AC11 – gold star schema integrity on the quiet silver: run ok, dims = silver + 1 unknown member, dim_date range,
# 0 orphans, 0 facts on the unknown member, fact = every order ever created (purged included)
read -r dc sc dp sp dcu dpu <<<"$(t5rows dims | tr '\t' ' ')"
date_row=$(t5rows date | tr '\t' ' '); orphans=$(t5rows orphans); unknown=$(t5rows unknown)
read -r fn fnd <<<"$(t5rows fact | tr '\t' ' ')"; created=$(t5rows created)
if [ "$gold_rc" = 0 ] && printf '%s' "$gold_line" | grep -q '^gold run status=ok' \
   && [ -n "${dc:-}" ] && [ "$dc" = "$(( ${sc:-0} + 1 ))" ] && [ "$dp" = "$(( ${sp:-0} + 1 ))" ] && [ "$dcu" = 1 ] && [ "$dpu" = 1 ] \
   && [ "$date_row" = "1461 20240101 20271231" ] && [ "$orphans" = 0 ] && [ "$unknown" = 0 ] \
   && [ -n "${fn:-}" ] && [ "$fn" = "$fnd" ] && [ "$fn" = "${created:-x}" ] 2>/dev/null; then
    pass T5-AC11 "gold one-shot rc=0 in ${gold_s}s | dim_customer=$dc (silver $sc + 1) dim_product=$dp (silver $sp + 1) | dim_date: $date_row | orphans=0 unknown-member facts=0 | fact=$fn = orders created=$created"
else
    fail T5-AC11 "gold rc=$gold_rc line=[${gold_line:-<none>}] dims=[$dc/$sc $dp/$sp unknown $dcu/$dpu] dim_date=[$date_row] orphans=$orphans unknown_facts=$unknown fact=[$fn distinct $fnd] created=$created | log: $(grep -E 'ERROR|Traceback|WARNING' "$TMP/gold.log" | head -n 3 | tr '\n' ' ' | cut -c1-300)"
fi

# T5-AC12 – gold KPIs reconcile: agg totals = fact totals; revenue = PG non-cancelled sum exactly; facts not purged =
# PG orders; orders_cnt total = PG orders + purged; cancellation_rate decimal(5,4); newest day identical in agg and fact
read -r ag_n ag_c ag_r <<<"$(t5rows agg | tr '\t' ' ')"
read -r fk_n fk_c fk_r fk_purged fk_live <<<"$(t5rows factk | tr '\t' ' ')"
read -r pg_n pg_rev <<<"$(pgrow rev)"
rate_type=$(t5rows rate_type); day_agg=$(t5rows day_agg | tr '\t' ' '); day_fact=$(t5rows day_fact | tr '\t' ' ')
if [ -n "${ag_n:-}" ] && [ "$ag_n" = "$fk_n" ] && [ "$ag_c" = "$fk_c" ] && [ "$ag_r" = "$fk_r" ] \
   && [ "$ag_r" = "${pg_rev:-x}" ] && [ "$fk_live" = "${pg_n:-x}" ] && [ "$ag_n" = "$(( ${pg_n:-0} + ${fk_purged:-0} ))" ] \
   && [ "$rate_type" = "decimal(5,4)" ] && [ -n "$day_agg" ] && [ "$day_agg" = "$day_fact" ] 2>/dev/null; then
    pass T5-AC12 "agg = fact: orders=$ag_n cancelled=$ag_c revenue=$ag_r = PG non-cancelled sum | not purged=$fk_live = PG orders, purged=$fk_purged | rate $rate_type | newest day: $day_agg"
else
    fail T5-AC12 "agg=[$ag_n $ag_c $ag_r] fact=[$fk_n $fk_c $fk_r purged=$fk_purged live=$fk_live] pg=[orders=$pg_n revenue=$pg_rev] rate_type=$rate_type day agg=[$day_agg] fact=[$day_fact]"
fi

# ---- T5-AC21 preparation: the memory sampler must cover >= SMOKE_GOLD_RUNS distinct gold runs (spec AC21) ----------
# A run = a stretch of consecutive `#sample` snapshots in which one gold container (the service `<p>-gold-1` or a
# one-shot `<p>-gold-run-<id>`) uses > 300 MiB (a gold JVM is running; the scheduler alone is ~30 MiB). Prints the count.
gold_runs_sampled() {
    python3 -c '
import sys, re
path, prefix = sys.argv[1], sys.argv[2]
UNIT = {"B": 1 / 2**20, "KiB": 1 / 1024, "kB": 1 / 1024, "MiB": 1, "MB": 1, "GiB": 1024, "GB": 1024}
def mib(text):
    m = re.match(r"([0-9.]+)\s*([A-Za-z]+)", text.strip())
    return float(m.group(1)) * UNIT.get(m.group(2), 1) if m else 0.0
gold_re = re.compile(re.escape(prefix) + r"-gold-(?:[0-9]+|run-[0-9a-f]+)")
samples, cur = [], None
for line in open(path):
    line = line.strip()
    if line.startswith("#sample"):
        cur = set(); samples.append(cur); continue
    parts = line.split(";")
    if len(parts) == 3 and cur is not None and gold_re.fullmatch(parts[0]) and mib(parts[1].split("/")[0]) > 300.0:
        cur.add(parts[0])
runs, prev = 0, set()
for active in samples:
    runs += len(active - prev)      # a container that was not active in the previous snapshot starts a new run
    prev = active
print(runs)' "$TMP/stats.txt" "$1" 2>/dev/null || echo 0
}
# Waits until the gold service logs a run result after $1 (RFC 3339), at most SMOKE_GOLD_WAIT_SEC. 0 = a run finished.
wait_gold_run() {
    local end=$(( $(date +%s) + SMOKE_GOLD_WAIT_SEC ))
    while [ "$(date +%s)" -lt "$end" ]; do
        $COMPOSE logs --no-log-prefix --since "$1" gold 2>/dev/null | grep -q 'gold run status=' && return 0
        sleep 5
    done
    return 1
}
# The gold service started a run right after the quiet window (it runs once at start). Let it finish (never stop a run
# midway), then, while fewer than SMOKE_GOLD_RUNS runs were sampled, restart the IDLE service: it runs again at once.
# Only the service writes gold here (single writer, ADR 0005 section 4). Cost: ~30-60 s per extra run, usually 0-1.
gold_prefix=$(docker inspect -f '{{.Name}}' "$($COMPOSE ps -q gold)" 2>/dev/null | sed 's|^/||; s|-gold-[0-9]*$||')
# If the boot run did not finish in time it may still be running: never restart gold then (review R2-1); T5-AC21
# below FAILs on the missing runs and names this reason.
gold_boot_timeout=""
if ! wait_gold_run "$gold_restart_ts"; then
    gold_boot_timeout=1
    info "T5-AC21: the gold boot run after the quiet window did not finish in ${SMOKE_GOLD_WAIT_SEC}s; extra gold runs skipped (a run may still be in progress, it is never restarted midway)"
fi
gold_extra=0
while [ -z "$gold_boot_timeout" ] && [ "$(gold_runs_sampled "$gold_prefix")" -lt "$SMOKE_GOLD_RUNS" ] && [ "$gold_extra" -lt "$SMOKE_GOLD_RUNS" ]; do
    gold_extra=$((gold_extra + 1))
    info "T5-AC21: $(gold_runs_sampled "$gold_prefix") gold run(s) sampled so far, restarting the idle gold service for one more run"
    GOLD_STOPPED=1
    $COMPOSE restart gold >/dev/null 2>&1
    GOLD_STOPPED=""
    since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    wait_gold_run "$since" || { info "T5-AC21: gold run did not finish in ${SMOKE_GOLD_WAIT_SEC}s"; break; }
done

# T3-AC20 – resources: peak memory over the whole test (sampler started at the top), explicit consumer limit,
# no OOM kill anywhere in the project.
stop_sampler
sr_name=$(docker inspect -f '{{.Name}}' "$($COMPOSE ps -q schema-registry)" 2>/dev/null | sed 's|^/||')
project_prefix="${sr_name%-schema-registry-*}"
cons_limit=$(docker inspect -f '{{.HostConfig.Memory}}' "$($COMPOSE ps -q consumer)" 2>/dev/null)
ooms=$(docker inspect -f '{{.Name}}={{.State.OOMKilled}}' $($COMPOSE ps -aq) 2>/dev/null | grep -c '=true$')
ac20=$(python3 -c '
import sys, re
path, sr, prefix = sys.argv[1], sys.argv[2], sys.argv[3]
UNIT = {"B": 1 / 2**20, "KiB": 1 / 1024, "kB": 1 / 1024, "MiB": 1, "MB": 1, "GiB": 1024, "GB": 1024}
def mib(text):
    m = re.match(r"([0-9.]+)\s*([A-Za-z]+)", text.strip())
    return float(m.group(1)) * UNIT.get(m.group(2), 1) if m else 0.0
sr_pct, sr_mib, cons_mib, samples = 0.0, 0.0, 0.0, 0
for line in open(path):
    parts = line.strip().split(";")
    if len(parts) != 3: continue
    name, usage, pct = parts
    if name == sr:
        samples += 1
        sr_pct = max(sr_pct, float(pct.rstrip("%") or 0)); sr_mib = max(sr_mib, mib(usage.split("/")[0]))
    elif name.startswith(prefix + "-consumer-") or name.startswith("t3-latency-"):  # service, `compose run`, T3-AC11
        cons_mib = max(cons_mib, mib(usage.split("/")[0]))
print("%.1f %.0f %.1f %d" % (sr_pct, sr_mib, cons_mib, samples))' "$TMP/stats.txt" "$sr_name" "$project_prefix" 2>/dev/null)
read -r sr_pct sr_mib cons_mib n_samples <<<"${ac20:-0 0 0 0}"
if [ "${n_samples:-0}" -gt 0 ] && python3 -c 'import sys; sys.exit(0 if float(sys.argv[1]) < 90 and float(sys.argv[2]) < 200 else 1)' "$sr_pct" "$cons_mib" \
   && [ "${cons_limit:-0}" -gt 0 ] && [ "$ooms" = 0 ]; then
    pass T3-AC20 "schema-registry peak ${sr_mib}MiB = ${sr_pct}% (< 90%) | consumer peak ${cons_mib}MiB (< 200), mem_limit=$((cons_limit / 1048576))MiB | OOMKilled=0 | $n_samples samples"
else
    fail T3-AC20 "schema-registry peak ${sr_mib}MiB = ${sr_pct}% | consumer peak ${cons_mib}MiB mem_limit=${cons_limit:-<none>} | OOMKilled containers=$ooms | samples=${n_samples:-0}"
fi

# B3 memory rule (spec task-6 AC10, ADR 0006 section 7): `docker stats` includes reclaimable page cache and slab, so
# a peak >= 90 % of mem_limit alone is not a failure (minio fills its limit with page cache, spark with slab). Then the
# service passes if its NON-reclaimable memory (cgroup v2 memory.stat: anon + kernel - slab_reclaimable), read right
# after the run, is < 90 % of the limit and memory.events oom_kill = 0. Prints "<pct> <oom_kill>", nothing if unreadable.
nonrecl() {
    local id d
    id=$(docker inspect -f '{{.Id}}' "$($COMPOSE ps -q "$1")" 2>/dev/null) || return 0
    for d in "/sys/fs/cgroup/system.slice/docker-$id.scope" "/sys/fs/cgroup/docker/$id"; do
        [ -r "$d/memory.stat" ] || continue
        awk -v lim="$(cat "$d/memory.max" 2>/dev/null)" -v oom="$(awk '$1 == "oom_kill" {print $2}' "$d/memory.events" 2>/dev/null)" \
            '$1 == "anon" {a = $2} $1 == "kernel" {k = $2} $1 == "slab_reclaimable" {s = $2}
             END {if (lim + 0 > 0) printf "%.1f %d\n", 100 * (a + k - s) / lim, oom + 0}' "$d/memory.stat"
        return 0
    done
}
# effpct <service> <docker-stats peak pct>: sets EFF = the pct the < 90 % rule is applied to (see nonrecl) and B3_NOTE.
# Called directly (not in $(...)), so both variables reach the caller.
effpct() {
    B3_NOTE=""
    if python3 -c 'import sys; sys.exit(0 if float(sys.argv[1]) >= 90 else 1)' "$2"; then
        local nr oom
        read -r nr oom <<<"$(nonrecl "$1")"
        if [ -n "${nr:-}" ] && [ "${oom:-1}" = 0 ]; then
            B3_NOTE=" (docker stats ${2}%, non-reclaimable ${nr}%, oom_kill=0)"; EFF=$nr; return
        fi
        B3_NOTE=" (non-reclaimable ${nr:-unreadable}%, oom_kill=${oom:-?})"
    fi
    EFF=$2
}

# T4-AC17 – resources: spark peak < 90 % of its explicit mem_limit, whole-stack peak (sum of per-container peaks of
# the project's long-running services) <= 6 GiB, no OOM kill (sampler data of the whole test run)
spark_name=$(docker inspect -f '{{.Name}}' "$($COMPOSE ps -q spark)" 2>/dev/null | sed 's|^/||')
spark_limit=$(docker inspect -f '{{.HostConfig.Memory}}' "$($COMPOSE ps -q spark)" 2>/dev/null)
ac17=$(python3 -c '
import sys, re, collections
path, spark, prefix = sys.argv[1], sys.argv[2], sys.argv[3]
UNIT = {"B": 1 / 2**20, "KiB": 1 / 1024, "kB": 1 / 1024, "MiB": 1, "MB": 1, "GiB": 1024, "GB": 1024}
def mib(text):
    m = re.match(r"([0-9.]+)\s*([A-Za-z]+)", text.strip())
    return float(m.group(1)) * UNIT.get(m.group(2), 1) if m else 0.0
peak, pct = collections.defaultdict(float), 0.0
for line in open(path):
    parts = line.strip().split(";")
    if len(parts) != 3 or not parts[0].startswith(prefix + "-"): continue
    name, usage, p = parts
    peak[name] = max(peak[name], mib(usage.split("/")[0]))
    if name == spark: pct = max(pct, float(p.rstrip("%") or 0))
# Services only (name-<service>-<n>); one-shot `compose run` containers come and go and are not part of the stack.
svc = {n: v for n, v in peak.items() if re.fullmatch(re.escape(prefix) + r"-[a-z-]+-[0-9]+", n)}
print("%.1f %.0f %.0f %d" % (pct, peak.get(spark, 0), sum(svc.values()), len(svc)))' \
    "$TMP/stats.txt" "$spark_name" "${spark_name%-spark-*}" 2>/dev/null)
read -r sp_pct sp_mib stack_mib n_svc <<<"${ac17:-0 0 0 0}"
effpct spark "$sp_pct"; sp_eff=$EFF; sp_note=$B3_NOTE
if [ "${spark_limit:-0}" -gt 0 ] && [ "${sp_mib%.*}" -gt 0 ] && python3 -c 'import sys; sys.exit(0 if float(sys.argv[1]) < 90 and float(sys.argv[2]) <= 6144 else 1)' "$sp_eff" "$stack_mib" \
   && [ "$ooms" = 0 ]; then
    pass T4-AC17 "spark peak ${sp_mib}MiB = ${sp_pct}% of mem_limit $((spark_limit / 1048576))MiB${sp_note} (< 90%) | stack peak ${stack_mib}MiB over $n_svc services (<= 6144) | OOMKilled=0"
else
    fail T4-AC17 "spark peak ${sp_mib}MiB = ${sp_pct}%${sp_note} mem_limit=${spark_limit:-<none>} | stack peak ${stack_mib}MiB over $n_svc services | OOMKilled containers=$ooms"
fi

# T5-AC21 – resources with the lake (ADR 0005 section 7): spark, minio and gold peaks < 90 % of their own mem_limit
# (since Task 6 with the B3 rule above: a docker-stats peak >= 90 % passes on non-reclaimable < 90 % and oom_kill = 0)
# (docker's MemPerc is relative to the container limit), >= SMOKE_GOLD_RUNS distinct gold JVM runs were sampled (gold
# > 300 MiB, the scheduler alone is ~30 MiB; see gold_runs_sampled), and the whole stack's SIMULTANEOUS usage (sum per `#sample` snapshot over the services
# plus the gold one-shot container) stays <= 6 GiB, also while a gold run is active. No OOM kill.
ac21=$(python3 -c '
import sys, re, collections
path, prefix = sys.argv[1], sys.argv[2]
UNIT = {"B": 1 / 2**20, "KiB": 1 / 1024, "kB": 1 / 1024, "MiB": 1, "MB": 1, "GiB": 1024, "GB": 1024}
def mib(text):
    m = re.match(r"([0-9.]+)\s*([A-Za-z]+)", text.strip())
    return float(m.group(1)) * UNIT.get(m.group(2), 1) if m else 0.0
svc_re = re.compile(re.escape(prefix) + r"-([a-z-]+?)-[0-9]+")
gold_run_re = re.compile(re.escape(prefix) + r"-gold-run-[0-9a-f]+")
pct = collections.defaultdict(float); peak = collections.defaultdict(float)
samples, cur = [], None
for line in open(path):
    line = line.strip()
    if line.startswith("#sample"):
        cur = {}; samples.append(cur); continue
    parts = line.split(";")
    if len(parts) != 3 or cur is None: continue
    name, usage, p = parts
    m = svc_re.fullmatch(name)
    role = m.group(1) if m else ("gold" if gold_run_re.fullmatch(name) else None)
    if role is None: continue          # other one-shots (spark-sql, consumer, mc) are test tooling, not the stack
    used = mib(usage.split("/")[0])
    cur[name] = used
    peak[role] = max(peak[role], used); pct[role] = max(pct[role], float(p.rstrip("%") or 0))
GOLD_ACTIVE = 300.0
sim = max((sum(s.values()) for s in samples), default=0.0)
gold_samples = [s for s in samples if any(("-gold-" in n) and v > GOLD_ACTIVE for n, v in s.items())]
sim_gold = max((sum(s.values()) for s in gold_samples), default=0.0)
print("%.1f %.0f %.1f %.0f %.1f %.0f %.0f %.0f %d %d" % (pct["spark"], peak["spark"], pct["minio"], peak["minio"],
      pct["gold"], peak["gold"], sim, sim_gold, len(gold_samples), len(samples)))' \
    "$TMP/stats.txt" "${spark_name%-spark-*}" 2>/dev/null)
read -r a_sp_pct a_sp a_mi_pct a_mi a_go_pct a_go a_sim a_sim_gold a_gold_n a_n <<<"${ac21:-0 0 0 0 0 0 0 0 0 0}"
a_runs=$(gold_runs_sampled "${spark_name%-spark-*}")
minio_limit=$(docker inspect -f '{{.HostConfig.Memory}}' "$($COMPOSE ps -q minio)" 2>/dev/null)
gold_limit=$(docker inspect -f '{{.HostConfig.Memory}}' "$($COMPOSE ps -q gold)" 2>/dev/null)
effpct spark "$a_sp_pct"; a_sp_eff=$EFF; a_sp_note=$B3_NOTE
effpct minio "$a_mi_pct"; a_mi_eff=$EFF; a_mi_note=$B3_NOTE
effpct gold "$a_go_pct"; a_go_eff=$EFF; a_go_note=$B3_NOTE
if [ -z "$gold_boot_timeout" ] && [ "${a_gold_n:-0}" -gt 0 ] && [ "${a_runs:-0}" -ge "$SMOKE_GOLD_RUNS" ] && [ "${minio_limit:-0}" -gt 0 ] && [ "${gold_limit:-0}" -gt 0 ] && [ "$ooms" = 0 ] \
   && python3 -c 'import sys; a = [float(x) for x in sys.argv[1:]]; sys.exit(0 if max(a[:3]) < 90 and a[3] <= 6144 else 1)' \
        "$a_sp_eff" "$a_mi_eff" "$a_go_eff" "$a_sim"; then
    pass T5-AC21 "spark ${a_sp}MiB=${a_sp_pct}%${a_sp_note} | minio ${a_mi}MiB=${a_mi_pct}%${a_mi_note} | gold ${a_go}MiB=${a_go_pct}%${a_go_note} (< 90% each) | stack simultaneous max ${a_sim}MiB, with a gold run active ${a_sim_gold}MiB (<= 6144) over $a_gold_n gold-active of $a_n samples = $a_runs distinct gold runs (>= $SMOKE_GOLD_RUNS) | OOMKilled=0"
else
    fail T5-AC21 "spark ${a_sp}MiB=${a_sp_pct}%${a_sp_note} minio ${a_mi}MiB=${a_mi_pct}%${a_mi_note} (limit ${minio_limit:-<none>}) gold ${a_go}MiB=${a_go_pct}%${a_go_note} (limit ${gold_limit:-<none>}) | simultaneous max ${a_sim}MiB, gold-active ${a_sim_gold}MiB | gold-active samples=${a_gold_n:-0} (need > 0), distinct gold runs=${a_runs:-0} (need >= $SMOKE_GOLD_RUNS)${gold_boot_timeout:+ | gold boot run after the quiet window not finished in ${SMOKE_GOLD_WAIT_SEC}s, extra runs skipped (no restart mid-run)} | OOMKilled containers=$ooms"
fi

# T5-AC22 – no secret and no customer PII in the logs of spark, gold, minio, minio-init. The secrets are read into shell
# variables (printenv in the containers; not a JVM) and never printed. git grep: a secret found in the repo means the
# .env.example placeholder is still in use (or the secret was committed) – both are a FAIL.
# shellcheck disable=SC2034  # read indirectly via ${!v} below
s_root=$($COMPOSE exec -T minio printenv MINIO_ROOT_PASSWORD 2>/dev/null | tr -d '\r')
# shellcheck disable=SC2034
s_spark=$($COMPOSE exec -T spark printenv AWS_SECRET_ACCESS_KEY 2>/dev/null | tr -d '\r')
$COMPOSE logs --no-log-prefix spark gold minio minio-init >"$TMP/t5-logs.txt" 2>/dev/null
ac22_ok=1; ac22_msg=""
for v in s_root s_spark; do
    val=${!v}
    if [ -z "$val" ]; then ac22_ok=0; ac22_msg="$ac22_msg $v=<could not read>"; continue; fi
    in_logs=$(grep -cF -- "$val" "$TMP/t5-logs.txt")
    in_git=$(git -C "$(dirname "$0")/.." grep -lF -- "$val" 2>/dev/null | wc -l)
    [ "$in_logs" = 0 ] && [ "$in_git" = 0 ] || ac22_ok=0
    ac22_msg="$ac22_msg ${v#s_}_secret: logs=$in_logs git_files=$in_git;"
done
emails=$(grep -c '@example.com' "$TMP/t5-logs.txt")
[ "$emails" = 0 ] || ac22_ok=0
names=""
while read -r n; do
    [ -n "$n" ] || continue
    c=$(grep -cwF -- "$n" "$TMP/t5-logs.txt"); names="$names $n=$c"
    [ "$c" = 0 ] || ac22_ok=0
done <<<"$(echo "SELECT DISTINCT last_name FROM customers ORDER BY 1 LIMIT 5" | PSQL 2>/dev/null)"
[ "$(printf '%s' "$names" | wc -w)" = 5 ] || ac22_ok=0
if [ "$ac22_ok" = 1 ]; then
    pass T5-AC22 "$ac22_msg @example.com=0 | surnames:$names (spark gold minio minio-init logs)"
else
    fail T5-AC22 "$ac22_msg @example.com=$emails | surnames:${names:- <none read>}"
fi

# ==== 7. Task 7 checks (spec task-7 T7-AC16: T7-AC1, T7-AC2, T7-AC4..T7-AC8, T7-AC11, T7-AC12; ADR 0007 section 9) ====
# The probe and the V7 SQL ran inside the Task 5 quiet window above. Everything here is read-only: one-shot containers
# of the dashboard / MinIO image (`compose run`), never `exec` of Python in the server (ADR 0007 O8); `exec` only for
# `env` / `printenv` (no Python, a few KiB).
info "Task 7 checks (dashboard)"
DASHBOARD_IMAGE=mini-data-platform-dashboard:1.1.0

# T7-AC1 – service up and healthy, Streamlit's health endpoint answers `ok` on the published (loopback) port. The port
# comes from `compose port`, so a second project with another DASHBOARD_HOST_PORT works too; python, not curl (host tools).
t7_ps=$($COMPOSE ps --format '{{.State}}/{{.Health}}' dashboard 2>/dev/null)
t7_port=$($COMPOSE port dashboard 8501 2>/dev/null | head -n 1)
t7_health=$(python3 -c 'import sys, urllib.request as u; print(u.urlopen("http://" + sys.argv[1] + "/_stcore/health", timeout=5).read().decode())' \
    "$t7_port" 2>/dev/null)
if [ "$t7_ps" = "running/healthy" ] && [ "$t7_health" = ok ]; then
    pass T7-AC1 "dashboard $t7_ps | GET http://$t7_port/_stcore/health = $t7_health"
else
    fail T7-AC1 "ps=[$t7_ps] port=[$t7_port] health=[$t7_health]"
fi

# T7-AC2 – loopback only, pinned image + hashed lock, no telemetry, no external-IP lookup at start-up.
t7_img=$($COMPOSE config --images 2>/dev/null | grep -c "^$DASHBOARD_IMAGE\$")
t7_req_root="$(dirname "$0")/../dashboard/requirements.txt"
# Every requirement line (not a comment, not a `--hash` continuation) must be `name==version`.
t7_req_n=$(grep -cE '^[A-Za-z0-9]' "$t7_req_root" 2>/dev/null)
t7_req_pinned=$(grep -cE '^[A-Za-z0-9][A-Za-z0-9_.-]*==[^ ]+ \\$' "$t7_req_root" 2>/dev/null)
t7_ext=$($COMPOSE logs --no-log-prefix dashboard 2>/dev/null | grep -c 'External URL')
t7_stats=$($COMPOSE run --rm --no-deps -T --entrypoint python dashboard -c \
    'from streamlit import config as c; c.get_config_options(); print(c.get_option("browser.gatherUsageStats"), c.get_option("browser.serverAddress"))' 2>/dev/null | tail -n 1)
if printf '%s' "$t7_port" | grep -qE '^127\.0\.0\.1:[0-9]+$' && [ "$t7_img" = 1 ] && [ "${t7_req_n:-0}" -gt 0 ] \
   && [ "$t7_req_n" = "$t7_req_pinned" ] && [ "$t7_ext" = 0 ] && [ "$t7_stats" = "False localhost" ]; then
    pass T7-AC2 "port $t7_port (loopback) | image $DASHBOARD_IMAGE | $t7_req_pinned/$t7_req_n requirements pinned == with hashes | 'External URL' in log=0 | gatherUsageStats serverAddress = $t7_stats"
else
    fail T7-AC2 "port=[$t7_port] image_in_config=$t7_img pinned=$t7_req_pinned/$t7_req_n External_URL=$t7_ext usage_stats=[$t7_stats]"
fi

# T7-AC4 – the dashboard key is read-only and gold-only. ONE container of the MinIO image (it has the key in its env and
# a /tmp tmpfs for the mc config) runs every check and prints `<name> <rc> <denied>` per check; `denied` = mc said
# "Access Denied" or "Insufficient permissions" (mc words the same 403 differently for ls/rm vs. cat/pipe).
# The commit files of version 0 exist for every table (Delta never rewrites a commit; log cleanup only after 30 days).
# shellcheck disable=SC2016  # expansion must happen in the container
t7_ro=$($COMPOSE run --rm --no-deps -T --entrypoint sh minio-init -c '
b=ro/'"$BUCKET"'
c() { n=$1; shift; out=$(sh -c "$*" 2>&1); rc=$?; d=$(printf "%s" "$out" | grep -ciE "access denied|insufficient permissions"); echo "$n $rc $d"; }
mc alias set ro "$MINIO_URL" "$DASHBOARD_S3_ACCESS_KEY" "$DASHBOARD_S3_SECRET_KEY" >/dev/null 2>&1 || { echo "alias 1 0"; exit 0; }
c ls_gold "mc ls $b/gold/ >/dev/null"
c ls_gold_log "mc ls $b/gold/fact_orders/_delta_log/ >/dev/null"
c cat_gold "mc cat $b/gold/fact_orders/_delta_log/00000000000000000000.json >/dev/null"
c write_gold "echo x | mc pipe $b/gold/t7-write-test"
c delete_gold "mc rm $b/gold/fact_orders/_delta_log/00000000000000000000.json"
c ls_root "mc ls $b/"
c ls_silver "mc ls $b/silver/"
c ls_bronze "mc ls $b/bronze/"
c cat_silver "mc cat $b/silver/customers/_delta_log/00000000000000000000.json"
c make_bucket "mc mb ro/t7-test-bucket"
c admin "mc admin info ro"
' 2>/dev/null | tr -d '\r')
# Root alias afterwards: the write test left nothing, the gold commit is still there.
t7_after=$(MCSH "mc ls local/$BUCKET/gold/t7-write-test 2>/dev/null | wc -l; mc stat local/$BUCKET/gold/fact_orders/_delta_log/00000000000000000000.json >/dev/null 2>&1 && echo kept || echo GONE" 2>/dev/null | tr -d '\r' | tr '\n' ' ')
t7_ro_ok=1; t7_ro_msg=""
for chk in ls_gold ls_gold_log cat_gold; do
    read -r _ rc _ <<<"$(printf '%s\n' "$t7_ro" | awk -v n="$chk" '$1 == n')"
    [ "${rc:-x}" = 0 ] && t7_ro_msg="$t7_ro_msg $chk=allowed" || { t7_ro_ok=0; t7_ro_msg="$t7_ro_msg $chk=FAILED(rc=${rc:-none})"; }
done
for chk in write_gold delete_gold ls_root ls_silver ls_bronze cat_silver make_bucket admin; do
    read -r _ rc den <<<"$(printf '%s\n' "$t7_ro" | awk -v n="$chk" '$1 == n')"
    if [ -n "${rc:-}" ] && [ "$rc" != 0 ] && [ "${den:-0}" -gt 0 ]; then t7_ro_msg="$t7_ro_msg $chk=denied"
    else t7_ro_ok=0; t7_ro_msg="$t7_ro_msg $chk=NOT-DENIED(rc=${rc:-none},denied=${den:-})"; fi
done
[ "$t7_after" = "0 kept " ] || t7_ro_ok=0
if [ "$t7_ro_ok" = 1 ]; then
    pass T7-AC4 "dashboard key:$t7_ro_msg | root: gold/t7-write-test absent, gold commit kept"
else
    fail T7-AC4 "${t7_ro_msg# } | root after: [$t7_after] (want '0 kept')"
fi

# T7-AC5 – only the dashboard key in the container: no root / Spark variables, the key ID is the configured dashboard
# key (compared by hash inside the shell, never printed), and MinIO lists only the read-only policy for it.
t7_env=$($COMPOSE exec -T dashboard env 2>/dev/null | cut -d= -f1 | tr -d '\r')
t7_forbidden=$(printf '%s\n' "$t7_env" | grep -cE '^(MINIO_ROOT_|SPARK_S3_)')
# shellcheck disable=SC2016
t7_key_cfg=$(MCSH 'printf "%s" "$DASHBOARD_S3_ACCESS_KEY" | sha256sum | cut -c1-16; mc admin user info local "$DASHBOARD_S3_ACCESS_KEY" | sed -n "s/^PolicyName: *//p"' 2>/dev/null | tr -d '\r')
t7_key_hash=$(printf '%s\n' "$t7_key_cfg" | sed -n 1p); t7_key_policy=$(printf '%s\n' "$t7_key_cfg" | sed -n 2p)
t7_svc_hash=$(printf '%s' "$($COMPOSE exec -T dashboard printenv AWS_ACCESS_KEY_ID 2>/dev/null | tr -d '\r')" | sha256sum | cut -c1-16)
if [ "$t7_forbidden" = 0 ] && [ -n "$t7_key_hash" ] && [ "$t7_svc_hash" = "$t7_key_hash" ] && [ "$t7_key_policy" = lake-gold-ro ]; then
    pass T7-AC5 "no MINIO_ROOT_*/SPARK_S3_* in the container | AWS_ACCESS_KEY_ID = DASHBOARD_S3_ACCESS_KEY (by hash) | its MinIO policy: $t7_key_policy"
else
    fail T7-AC5 "forbidden vars=$t7_forbidden key_match=$([ "$t7_svc_hash" = "$t7_key_hash" ] && echo yes || echo no) policy=[$t7_key_policy]"
fi

# T7-AC6 – minio-init created the dashboard user and policy (the final line names both; an old image would not).
t7_init=$($COMPOSE logs --no-log-prefix minio-init 2>/dev/null)
t7_init_last=$(printf '%s\n' "$t7_init" | tail -n 1)
if printf '%s' "$t7_init_last" | grep -qE "^minio-init ok bucket=$BUCKET .* dashboard_user=[^ ]+ dashboard_policy=lake-gold-ro\$" \
   && printf '%s\n' "$t7_init" | grep -q '^minio-init policy lake-gold-ro created/updated' \
   && printf '%s\n' "$t7_init" | grep -qE '^minio-init policy lake-gold-ro (already )?attached to '; then
    pass T7-AC6 "minio-init: policy lake-gold-ro created/updated, user created/updated, attached | last line: $(printf '%s' "$t7_init_last" | sed -E -e 's/spark_user=[^ ]+/spark_user=<masked>/' -e 's/dashboard_user=[^ ]+/dashboard_user=<masked>/')"
else
    fail T7-AC6 "last line: [$(printf '%s' "$t7_init_last" | sed -E -e 's/spark_user=[^ ]+/spark_user=<masked>/' -e 's/dashboard_user=[^ ]+/dashboard_user=<masked>/')] (image rebuilt? docker compose up -d --build)"
fi

# T7-AC7 – the numbers reconcile: the probe of the quiet window = the V7 Spark SQL on the same pinned gold versions
# (spec V7). Exact: decimals compared as Decimal (to the cent / 4 dp), timestamps as epoch microseconds.
t7_ac7=$(python3 - "$TMP/t7-probe.json" "$TMP/t5.tsv" "$t7_sql" <<'PY' 2>&1
import json, sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal

probe_path, tsv_path, sql_ran = sys.argv[1], sys.argv[2], sys.argv[3]
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
bad = []


def check(ok, what):
    if not ok:
        bad.append(what)


def rows(label):
    out = []
    for line in open(tsv_path, encoding="utf-8"):
        parts = line.rstrip("\n").split("\t")
        if parts[0] == label:
            out.append([None if v == "NULL" else v for v in parts[1:]])
    return out


def dec(v):
    return None if v is None else Decimal(v)


def epoch(ts, unit):
    return None if ts is None else (datetime.fromisoformat(ts.replace("Z", "+00:00")) - EPOCH) // unit


try:
    j = json.load(open(probe_path, encoding="utf-8"))
except Exception as exc:  # no JSON = the probe failed; its stderr is printed by the caller
    print("BAD probe output is not JSON (%s)" % type(exc).__name__)
    sys.exit(0)
if sql_ran != "1":
    print("BAD V7 SQL not run (probe status=%s, a table version missing)" % j.get("status"))
    sys.exit(0)
check(j.get("status") == "ok", "status=%s" % j.get("status"))
k = j.get("kpis") or {}
m = (rows("t7k") or [[None] * 6])[0]
m1 = dec(m[0])
check(dec(k.get("revenue")) == m1, "M1 revenue")
check(k.get("orders") == int(m[1] or -1), "M2 orders")
check(k.get("non_cancelled_orders") == int(m[2] or -1), "non_cancelled_orders")
check(k.get("cancelled_orders") == int(m[3] or -1), "cancelled_orders")
check(dec(k.get("avg_order_value")) == dec(m[4]), "M3 avg_order_value")
check(dec(k.get("cancellation_rate")) == dec(m[5]), "M4 cancellation_rate")
# M5: every day with orders equal, every other axis day 0, axis length = dim_date days in [min, max], sum = M1
sql_days = {int(r[0]): (dec(r[1]), int(r[2])) for r in rows("t7day")}
pdays = j.get("revenue_by_day") or []
axis = int((rows("t7axis") or [["-1"]])[0][0])
check(len(pdays) == axis, "M5 axis %d != dim_date %d" % (len(pdays), axis))
for d in pdays:
    want = sql_days.get(d["date_key"], (Decimal(0), 0))
    check((dec(d["revenue"]), d["orders"]) == want, "M5 day %s" % d["date_key"])
check(set(sql_days) <= {d["date_key"] for d in pdays}, "M5 SQL days missing in the probe")
check(sum((dec(d["revenue"]) for d in pdays), Decimal(0)) == m1, "M5 sum != M1")
cross = int((rows("t7cross") or [["-1"]])[0][0])
check(cross == 0 and (j.get("cross_check") or {}).get("daily_sales_diff_days") == 0,
      "M5 cross-check agg_daily_sales sql=%d probe=%s" % (cross, (j.get("cross_check") or {}).get("daily_sales_diff_days")))
# M6 / M7: same labels, sums and counts; sum = M1
for name, label in (("revenue_by_category", "t7cat"), ("revenue_by_country", "t7cty")):
    sql = {r[0]: (dec(r[1]), int(r[2])) for r in rows(label)}
    got = {g["label"]: (dec(g["revenue"]), g["orders"]) for g in (j.get(name) or [])}
    check(bool(sql) and got == sql, "%s groups differ (%d vs %d)" % (name, len(got), len(sql)))
    check(sum((v[0] for v in got.values()), Decimal(0)) == m1, "%s sum != M1" % name)
u = (rows("t7unk") or [[None, None]])[0]
check([j.get("unknown_product_rows"), j.get("unknown_customer_rows")] == [int(u[0] or -1), int(u[1] or -1)], "unknown rows")
# M10: counts and shares per status; statuses absent in SQL are 0 in the probe; sum = M2
sql_st = {r[0]: (int(r[1]), dec(r[2])) for r in rows("t7st")}
pst = j.get("status_distribution") or []
for s in pst:
    if s["status"] in sql_st:
        check((s["orders"], dec(s["share"])) == sql_st[s["status"]], "M10 %s" % s["status"])
    else:
        check(s["orders"] == 0, "M10 %s not in SQL but %s" % (s["status"], s["orders"]))
check(set(sql_st) <= {s["status"] for s in pst}, "M10 SQL status missing in the probe")
check(sum(s["orders"] for s in pst) == k.get("orders"), "M10 sum != M2")
# M11: date range to the microsecond
dr = j.get("date_range") or {}
r = (rows("t7dr") or [[None] * 4])[0]
us = timedelta(microseconds=1)
check([epoch(dr.get("from_ts"), us), epoch(dr.get("to_ts"), us), epoch(dr.get("data_time"), us), dr.get("order_days")]
      == [int(r[0] or -1), int(r[1] or -1), int(r[2] or -1), int(r[3] or -1)], "M11 date range")
# M9: SQL rows = probe minutes with filled=false; every other minute filled=true with 0 counters; minute count
flow = j.get("order_flow") or {}
ms = timedelta(milliseconds=1)
CNT = ("new_orders_cnt", "to_paid_cnt", "to_shipped_cnt", "to_delivered_cnt", "to_cancelled_cnt", "purged_cnt", "events_cnt")
mins = flow.get("minutes") or []
n_real = 0
if flow.get("flow_to") is None:
    check(not mins and not rows("t7flow"), "M9 no closed window but minutes/rows present")
else:
    sql_f = {int(x[0]): (int(x[1]), dec(x[2]), int(x[3]), int(x[4]), int(x[5]), int(x[6]), int(x[7]), int(x[8]))
             for x in rows("t7flow")}
    n_real = len(sql_f)
    for mm in mins:
        key = epoch(mm["window_start"], ms)
        got = (mm["new_orders_cnt"], dec(mm["new_orders_amount"])) + tuple(mm[c] for c in CNT[1:])
        if mm["filled"]:
            check(key not in sql_f and all(mm[c] == 0 for c in CNT) and dec(mm["new_orders_amount"]) == 0,
                  "M9 filled minute %s" % mm["window_start"])
        else:
            check(sql_f.get(key) == got, "M9 minute %s" % mm["window_start"])
    check(set(sql_f) <= {epoch(mm["window_start"], ms) for mm in mins}, "M9 SQL window missing in the probe")
    span = (epoch(flow["flow_to"], ms) - epoch(flow["flow_from"], ms)) // 60000 + 1
    check(len(mins) == span, "M9 minute count %d != %d" % (len(mins), span))
lt = (rows("t7latest") or [[None, None]])[0]
check([int(lt[0] or -1), dec(lt[1])] == [k.get("orders"), m1], "latest fact_orders != probe version (a commit since?)")
v = ",".join("%s:%s" % (t, (j.get("tables") or {}).get(t, {}).get("version")) for t in
             ("fact_orders", "dim_product", "dim_customer", "dim_date", "agg_daily_sales", "agg_order_flow_1m"))
summary = ("M1=%s M2=%s M3=%s M4=%s | days=%d (axis) M6 groups=%d M7 groups=%d M10 sum=%d | M11 %s..%s data_time=%s | "
           "M9 %d minutes (%d real) | unknown=%s/%s cross_check=0 | versions %s"
           % (k.get("revenue"), k.get("orders"), k.get("avg_order_value"), k.get("cancellation_rate"), len(pdays),
              len(j.get("revenue_by_category") or []), len(j.get("revenue_by_country") or []),
              sum(s["orders"] for s in pst), dr.get("from_ts"), dr.get("to_ts"), dr.get("data_time"), len(mins), n_real,
              j.get("unknown_product_rows"), j.get("unknown_customer_rows"), v))
print(("OK " if not bad else "BAD " + "; ".join(bad[:8]) + " | ") + summary)
PY
)
if [ "$t7_probe_rc" = 0 ] && [ "${t7_ac7%% *}" = OK ]; then
    pass T7-AC7 "probe = gold SQL on the quiet stack (probe rc=0, ${t7_probe_ms} ms): ${t7_ac7#OK }"
else
    fail T7-AC7 "probe rc=$t7_probe_rc: ${t7_ac7#BAD } | probe stderr: $(tail -n 3 "$TMP/t7-probe.err" 2>/dev/null | tr '\n' ' ' | cut -c1-300)"
fi

# T7-AC8 – every panel present: headless AppTest render of the real page on the live lake (dashboard.apptest_check
# asserts tiles, the 6 panel titles, no "funnel", no exception, tiles = its own snapshot; exit 0/1 + one summary line).
$COMPOSE run --rm --no-deps -T --entrypoint python dashboard -m dashboard.apptest_check >"$TMP/t7-apptest.out" 2>"$TMP/t7-apptest.err"
t7_at_rc=$?
t7_at_line=$(grep -v '^[[:space:]]*$' "$TMP/t7-apptest.out" | tail -n 1 | cut -c1-400)
if [ "$t7_at_rc" = 0 ]; then
    pass T7-AC8 "AppTest render: $t7_at_line"
else
    fail T7-AC8 "apptest rc=$t7_at_rc: ${t7_at_line:-<no output>} | stderr: $(tail -n 3 "$TMP/t7-apptest.err" 2>/dev/null | tr '\n' ' ' | cut -c1-300)"
fi

# T7-AC11 – load time and memory: the probe's own refresh duration (a full first read of all 6 tables, N2: first render
# <= 10 s) and the peak of the dashboard server and of its one-shot containers (probe/AppTest) < 90 % of mem_limit
# (B3 rule for the service, like T5-AC21). The sampler data covers the whole test run.
t7_dur=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1])).get("duration_ms", ""))' "$TMP/t7-probe.json" 2>/dev/null)
dash_limit=$(docker inspect -f '{{.HostConfig.Memory}}' "$($COMPOSE ps -q dashboard)" 2>/dev/null)
read -r t7_srv_pct t7_srv_mib t7_run_mib <<<"$(python3 -c '
import sys, re
path, prefix = sys.argv[1], sys.argv[2]
UNIT = {"B": 1 / 2**20, "KiB": 1 / 1024, "kB": 1 / 1024, "MiB": 1, "MB": 1, "GiB": 1024, "GB": 1024}
def mib(text):
    m = re.match(r"([0-9.]+)\s*([A-Za-z]+)", text.strip())
    return float(m.group(1)) * UNIT.get(m.group(2), 1) if m else 0.0
pct = srv = run = 0.0
for line in open(path):
    parts = line.strip().split(";")
    if len(parts) != 3: continue
    name, usage, p = parts
    if re.fullmatch(re.escape(prefix) + r"-dashboard-[0-9]+", name):
        srv = max(srv, mib(usage.split("/")[0])); pct = max(pct, float(p.rstrip("%") or 0))
    elif name.startswith(prefix + "-dashboard-run-"):
        run = max(run, mib(usage.split("/")[0]))
print("%.1f %.0f %.0f" % (pct, srv, run))' "$TMP/stats.txt" "${spark_name%-spark-*}" 2>/dev/null)"
effpct dashboard "${t7_srv_pct:-0}"; t7_srv_eff=$EFF; t7_srv_note=$B3_NOTE
# The probe/AppTest one-shots usually finish within one 2-s sampler interval: then they were never sampled, and the
# line says so instead of printing a peak of 0 (their memory is measured in the release, ADR 0007 P8).
if [ "${t7_run_mib:-0}" -gt 0 ] 2>/dev/null; then t7_run_txt="${t7_run_mib}MiB (< 90%)"; else t7_run_txt="not sampled (shorter than the 2 s sampler)"; fi
if [ -n "$t7_dur" ] && [ "$t7_dur" -le 10000 ] 2>/dev/null && [ "${dash_limit:-0}" -gt 0 ] && [ "${t7_srv_mib:-0}" -gt 0 ] \
   && python3 -c 'import sys; a = [float(x) for x in sys.argv[1:]]; sys.exit(0 if a[0] < 90 and a[1] < 0.9 * a[2] else 1)' \
        "$t7_srv_eff" "${t7_run_mib:-0}" "$(( dash_limit / 1048576 ))"; then
    pass T7-AC11 "probe refresh ${t7_dur} ms (<= 10000) | server peak ${t7_srv_mib}MiB = ${t7_srv_pct}%${t7_srv_note} of $(( dash_limit / 1048576 ))MiB | one-shot (probe/AppTest) peak $t7_run_txt"
else
    fail T7-AC11 "probe duration_ms=[$t7_dur] server peak ${t7_srv_mib:-?}MiB=${t7_srv_pct:-?}%${t7_srv_note} one-shot peak ${t7_run_mib:-?}MiB limit=${dash_limit:-<none>}"
fi

# T7-AC12 – no secret and no PII in the dashboard + minio-init logs, the probe JSON and the AppTest output (T5-AC22
# method). The secrets are read into shell variables (printenv) and never printed; git grep of the dashboard secret.
# shellcheck disable=SC2034  # read indirectly via ${!v} below
s_dash=$($COMPOSE exec -T dashboard printenv AWS_SECRET_ACCESS_KEY 2>/dev/null | tr -d '\r')
{ $COMPOSE logs --no-log-prefix dashboard minio-init 2>/dev/null; cat "$TMP/t7-probe.out" "$TMP/t7-probe.err" \
    "$TMP/t7-apptest.out" "$TMP/t7-apptest.err" 2>/dev/null; } >"$TMP/t7-logs.txt"
ac12_ok=1; ac12_msg=""
for v in s_dash s_root s_spark; do
    val=${!v:-}
    if [ -z "$val" ]; then ac12_ok=0; ac12_msg="$ac12_msg ${v#s_}_secret=<could not read>;"; continue; fi
    in_logs=$(grep -cF -- "$val" "$TMP/t7-logs.txt")
    [ "$in_logs" = 0 ] || ac12_ok=0
    if [ "$v" = s_dash ]; then
        in_git=$(git -C "$(dirname "$0")/.." grep -lF -- "$val" 2>/dev/null | wc -l)
        [ "$in_git" = 0 ] || ac12_ok=0
        ac12_msg="$ac12_msg dash_secret: logs=$in_logs git_files=$in_git;"
    else
        ac12_msg="$ac12_msg ${v#s_}_secret: logs=$in_logs;"
    fi
done
t7_emails=$(grep -c '@example.com' "$TMP/t7-logs.txt")
[ "$t7_emails" = 0 ] || ac12_ok=0
t7_names=""
while read -r n; do
    [ -n "$n" ] || continue
    c=$(grep -cwF -- "$n" "$TMP/t7-logs.txt"); t7_names="$t7_names $n=$c"
    [ "$c" = 0 ] || ac12_ok=0
done <<<"$(echo "SELECT DISTINCT last_name FROM customers ORDER BY 1 LIMIT 5" | PSQL 2>/dev/null)"
[ "$(printf '%s' "$t7_names" | wc -w)" = 5 ] || ac12_ok=0
if [ "$ac12_ok" = 1 ]; then
    pass T7-AC12 "$ac12_msg @example.com=0 | surnames:$t7_names (dashboard + minio-init logs, probe JSON, AppTest output)"
else
    fail T7-AC12 "$ac12_msg @example.com=$t7_emails | surnames:${t7_names:- <none read>}"
fi
unset s_dash

echo
if [ "$FAILS" -eq 0 ]; then
    echo "SMOKE TEST: ALL PASS"
    exit 0
fi
echo "SMOKE TEST: $FAILS FAILED"
exit 1
