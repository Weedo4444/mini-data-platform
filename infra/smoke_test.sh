#!/usr/bin/env bash
# infra/smoke_test.sh – `make test`: non-interactive smoke test of the CDC pipeline (spec task-2 AC21, ADR 0002 §8).
#
# Order of work:
#   0. preflight: wait until the connector is RUNNING and the orders topic exists (so `make clean-start && make test`
#      works without guessing a sleep)
#   1. fixture: the six AC9 statements (insert -> update -> delete of one customer and one product). They clean up
#      after themselves, and without them customers/products have no c/d events and AC22 cannot pass (ADR R1)
#   2. wait until the stream has run for SMOKE_MIN_STREAM_SEC (orders need time to produce u and purge d events)
#   3. checks AC2-AC8, AC9 (fixture result), AC10, AC11, AC22 – one PASS/FAIL line each
# It never stops services or resets data (AC12-AC18/AC23 are manual on purpose).
#
# Environment:
#   COMPOSE                 default "docker compose" (same override as the Makefile, e.g. "docker compose -p test")
#   SMOKE_MIN_STREAM_SEC    default 300 – minimum streaming time since the snapshot before AC7/AC22 (demo mode: lower)
#   SMOKE_READY_SEC         default 300 – how long the preflight waits for the connector and topics
# Needs on the host: bash, docker compose, python3 (no jq, no host ports: everything runs through `compose exec`,
# so the test also works for a second project whose host ports differ).
set -u

COMPOSE="${COMPOSE:-docker compose}"
SMOKE_MIN_STREAM_SEC="${SMOKE_MIN_STREAM_SEC:-300}"
SMOKE_READY_SEC="${SMOKE_READY_SEC:-300}"
CONNECTOR=shop-postgres-cdc
TABLES="customers products orders"

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

FAILS=0
pass() { echo "PASS $1 $2"; }
fail() { echo "FAIL $1 $2"; FAILS=$((FAILS + 1)); }
info() { echo "---- $*"; }

# ---- spec helpers (docs/specs/task-2.md, block 5), verbatim except `docker compose` -> $COMPOSE -------------------
# SQL on stdin; the variables expand inside the container, so no credentials appear on the host.
# shellcheck disable=SC2016  # single quotes on purpose: expansion must happen in the container, not here
PSQL() { $COMPOSE exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tA -v ON_ERROR_STOP=1'; }

# All events of a topic as JSON lines, read for at most $2 seconds (default 30).
AVRO() { $COMPOSE exec -T schema-registry timeout "${2:-30}" kafka-avro-console-consumer \
  --bootstrap-server kafka:29092 --property schema.registry.url=http://localhost:8081 \
  --topic "$1" --from-beginning 2>/dev/null; }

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

# AC7 + AC11 – orders: r/c/u/d all present, before images, purged rows were CANCELLED, p95 latency
ostat=$(CDCSTAT <"$TMP/orders.json")
if [ -n "$ostat" ] && [ "$(statval "$ostat" r)" -gt 0 ] && [ "$(statval "$ostat" c)" -gt 0 ] \
   && [ "$(statval "$ostat" u)" -gt 0 ] && [ "$(statval "$ostat" d)" -gt 0 ] \
   && [ "$(statval "$ostat" before_null_on_u_d)" = 0 ] && [ "$(statval "$ostat" d_not_cancelled)" = 0 ]; then
    pass AC7 "orders: $ostat"
else
    fail AC7 "orders: ${ostat:-<no events>}"
fi
p95=$( [ -n "$ostat" ] && statval "$ostat" latency_p95_ms || echo None)
if [ "$p95" != None ] && [ "$p95" -le 5000 ]; then
    pass AC11 "latency_p95_ms=$p95 (<= 5000)"
else
    fail AC11 "latency_p95_ms=$p95"
fi

# AC8 – master data: snapshot sizes and streamed updates
AVRO shop.public.customers 20 >"$TMP/customers.json"
AVRO shop.public.products 20 >"$TMP/products.json"
cstat=$(CDCSTAT <"$TMP/customers.json")
pstat=$(CDCSTAT <"$TMP/products.json")
if [ -n "$cstat" ] && [ -n "$pstat" ] \
   && [ "$(statval "$cstat" r)" -eq 60 ] && [ "$(statval "$cstat" u)" -gt 0 ] \
   && [ "$(statval "$pstat" r)" -eq 40 ] && [ "$(statval "$pstat" u)" -gt 0 ] \
   && [ "$(statval "$cstat" before_null_on_u_d)" = 0 ] && [ "$(statval "$pstat" before_null_on_u_d)" = 0 ]; then
    pass AC8 "customers: $cstat | products: $pstat"
else
    fail AC8 "customers: ${cstat:-<no events>} | products: ${pstat:-<no events>}"
fi

# AC9 (fixture result) – the last test-row events are c, u, d in this order; price before/after; row counts back
c_ops=$(grep 'cdc-test@example.com' "$TMP/customers.json" | grep -o '"op":"[a-z]"' | tail -n 3 | tr -d '\n')
p_ops=$(grep 'SKU-9999' "$TMP/products.json" | grep -o '"op":"[a-z]"' | tail -n 3 | tr -d '\n')
p_u=$(grep 'SKU-9999' "$TMP/products.json" | grep '"op":"u"' | tail -n 1)
price_ok=$(printf '%s' "$p_u" | python3 -c '
import sys, json
un = lambda v: next(iter(v.values())) if isinstance(v, dict) and len(v) == 1 else v
try:
    e = json.loads(sys.stdin.read()); print(un(e["before"])["unit_price"] == "1.23" and un(e["after"])["unit_price"] == "2.34")
except Exception: print(False)')
counts=$(echo "SELECT (SELECT count(*) FROM customers),(SELECT count(*) FROM products)" | PSQL 2>&1)
want='"op":"c""op":"u""op":"d"'
if [ "$FIXTURE_OK" = 1 ] && [ "$c_ops" = "$want" ] && [ "$p_ops" = "$want" ] && [ "$price_ok" = True ] \
   && [ "$counts" = "60|40" ]; then
    pass AC9 "customers ops=$c_ops products ops=$p_ops unit_price 1.23->2.34 counts=$counts"
else
    fail AC9 "fixture_ok=$FIXTURE_OK customers ops=$c_ops products ops=$p_ops price_ok=$price_ok counts=$counts"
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

# AC22 – written out without helpers, as the spec requires: decoded c/u/d for every table, readable sample lines
for t in $TABLES; do
    $COMPOSE exec -T schema-registry timeout 40 kafka-avro-console-consumer \
        --bootstrap-server kafka:29092 --property schema.registry.url=http://localhost:8081 \
        --property print.key=true --topic "shop.public.$t" --from-beginning 2>/dev/null >"$TMP/ac22-$t.txt"
    ops=$(grep -oE '"op":"[cud]"' "$TMP/ac22-$t.txt" | sort | uniq -c | tr -s ' ' | tr '\n' ' ')
    sample=$(grep '"op":"u"' "$TMP/ac22-$t.txt" | head -n 1)
    case "$t" in
        customers) pk=customer_id ;;
        products)  pk=product_id ;;
        orders)    pk=order_id ;;
    esac
    ok=1
    for op in c d u; do
        printf '%s' "$ops" | grep -qE "[1-9][0-9]* \"op\":\"$op\"" || ok=0
    done
    printf '%s' "$sample" | grep -qE "^\{\"$pk\":[0-9]+\}" || ok=0                    # decoded key
    printf '%s' "$sample" | grep -q "\"before\":{\"shop.public.$t.Value\":{\"$pk\":" || ok=0  # named row fields
    if [ "$t" != customers ]; then
        printf '%s' "$sample" | grep -qE '"unit_price":"[0-9]+\.[0-9]{2}"' || ok=0     # decimals as strings
    fi
    if grep -qE 'Unknown magic byte|Schema .* not found|SerializationException' "$TMP/ac22-$t.txt"; then ok=0; fi
    if [ "$ok" = 1 ]; then
        pass AC22 "$t: $ops| sample: $(printf '%s' "$sample" | cut -c1-160)..."
    else
        fail AC22 "$t: ops=[$ops] sample: $(printf '%s' "$sample" | cut -c1-300)"
    fi
done

echo
if [ "$FAILS" -eq 0 ]; then
    echo "SMOKE TEST: ALL PASS"
    exit 0
fi
echo "SMOKE TEST: $FAILS FAILED"
exit 1
