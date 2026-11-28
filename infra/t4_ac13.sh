#!/usr/bin/env bash
# infra/t4_ac13.sh – Task 4 AC13 (spec task-4 block 5, modeler issue I4, ADR 0004 sections 3 and 6): schema evolution,
# a bad message and a tombstone through the REAL Spark job, on a scratch topic and a scratch output root.
#
# Produces to `t4test.public.orders` (never a shop.* topic; the last segment `orders` selects the S5 type map entry):
#   offsets 0-1  Debezium `c` envelopes, schema v1 = exact copy of shop.public.orders-value   -> schema id A
#   offset  2    same with schema v2 = v1 + nullable `note` at the end of the Value record    -> schema id B != A
#   offset  3    raw text value "not-avro" (key k0)                                          -> quarantine magic_byte
#   offset  4    tombstone (key k1, value null)                                              -> counted, dropped
# then runs the job once (`compose run`, SPARK_TRIGGER=availableNow, LAKE_ROOT/CHECKPOINT_ROOT under the scratch prefix
# s3a://<bucket>/t5test/, so the service's tables and checkpoints are never touched) and checks rows, quarantine and
# log lines. Task 5 AC24: the output is Delta on MinIO, so this also proves schema evolution on a Delta append
# (bronze `note` column via mergeSchema).
# Cleanup (always, also on failure): topic, subject (soft + permanent), the scratch prefix t5test/ in MinIO.
# Not part of `make test`: it creates and deletes a topic and a subject (`make test-ac13`).
# One-shot containers only (AVRO producer from the SR image, spark-sql from the spark image, mc from the MinIO image),
# never `exec` into a running JVM service (Task 3 F10 / spec R12).
#
# Environment: COMPOSE (default "docker compose"), BUCKET (default: S3_BUCKET from the environment, else the S3_BUCKET
# line of .env, else lake – the same precedence as infra/smoke_test.sh and compose). Run from the repo root. Needs bash,
# docker compose, python3 on the host.
set -u

COMPOSE="${COMPOSE:-docker compose}"
# Only the S3_BUCKET line of .env is read (the file holds secrets); quotes, CR, ` # comment` stripped like compose does.
env_bucket() {
    [ -f .env ] || return 0
    sed -n 's/^[[:space:]]*S3_BUCKET[[:space:]]*=[[:space:]]*//p' .env | tail -n 1 \
        | sed -e 's/[[:space:]]#.*$//' -e 's/[[:space:]]*$//' | tr -d "\r\"'"
}
BUCKET="${BUCKET:-${S3_BUCKET:-$(env_bucket)}}"
BUCKET="${BUCKET:-lake}"
TOPIC=t4test.public.orders
SUBJECT=$TOPIC-value
SCRATCH="t5test"
ROOT="s3a://$BUCKET/$SCRATCH/lake"
TMP=$(mktemp -d)

KCLI() { local tool=$1; shift; $COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/$tool --bootstrap-server kafka:29092 "$@"; }
SR() { $COMPOSE exec -T schema-registry curl -sS --max-time 10 "$@"; }
AVRO_PRODUCE() { $COMPOSE run --rm --no-deps -T --entrypoint kafka-avro-console-producer schema-registry \
  --bootstrap-server kafka:29092 --topic "$TOPIC" --property schema.registry.url=http://schema-registry:8081 \
  --property value.schema="$1"; }
SQL() { $COMPOSE run --rm --no-deps -T --entrypoint /opt/spark/bin/spark-sql spark \
  --master 'local[1]' --driver-memory 512m --conf spark.ui.enabled=false \
  --conf spark.sql.session.timeZone=UTC -S -e "$1" 2>/dev/null; }
# Spec helper MC (ADR 0005 section 2): mc in a one-shot container of the MinIO image, root login from its env.
MC() { $COMPOSE run --rm --no-deps -T --entrypoint mc-local minio-init "$@"; }

topic_exists() { KCLI kafka-topics.sh --list 2>/dev/null | grep -qx "$TOPIC"; }

cleanup() {
    KCLI kafka-topics.sh --delete --topic "$TOPIC" >/dev/null 2>&1
    SR -X DELETE "http://localhost:8081/subjects/$SUBJECT" >/dev/null 2>&1
    SR -X DELETE "http://localhost:8081/subjects/$SUBJECT?permanent=true" >/dev/null 2>&1
    # Only the scratch prefix; the lake tables (bronze/ silver/ gold/ _checkpoints/) are never touched.
    MC rm --recursive --force "local/$BUCKET/$SCRATCH/" >/dev/null 2>&1
}
finish() {
    cleanup
    sleep 3
    left_topics=$(KCLI kafka-topics.sh --list 2>/dev/null | grep -c '^t4test' || true)
    left_subjects=$(SR http://localhost:8081/subjects 2>/dev/null | grep -o '"t4test[^"]*"' | wc -l)
    left_objects=$(MC ls --recursive "local/$BUCKET/$SCRATCH/" 2>/dev/null | wc -l)
    echo "cleanup: t4test topics left=$left_topics, t4test subjects left=$left_subjects, objects left under $BUCKET/$SCRATCH/=$left_objects"
    rm -rf "$TMP"
    # A leftover is a FAIL even after a PASS verdict: it would shift the offsets of the next run and pollute
    # `make topics` / `make subjects` / the lake (spec AC13/AC24 expect no t4test/t5test entry after cleanup).
    if [ "$left_topics" != 0 ] || [ "$left_subjects" != 0 ] || [ "$left_objects" != 0 ]; then
        echo "FAIL AC13 cleanup incomplete"
        exit 1
    fi
}
trap finish EXIT

# A leftover from an interrupted run would shift the offsets and keep old output: remove it first.
if topic_exists; then
    echo "---- removing leftover $TOPIC"
fi
cleanup
for _ in $(seq 1 20); do topic_exists || break; sleep 1; done

echo "---- 1. create $TOPIC"
KCLI kafka-topics.sh --create --topic "$TOPIC" --partitions 1 --replication-factor 1 || exit 1

echo "---- 2. schemas: v1 = live shop.public.orders-value, v2 = v1 + note"
SR http://localhost:8081/subjects/shop.public.orders-value/versions/latest/schema >"$TMP/v1.avsc" || exit 1
NOW_MS=$(date -u +%s%3N)
# Builds v2 and the three AVRO-JSON records (unions tagged with the branch type name, as the console producer needs).
python3 - "$TMP" "$NOW_MS" <<'PY' || exit 1
import copy, json, sys
tmp, now = sys.argv[1], int(sys.argv[2])
v1 = json.load(open(tmp + "/v1.avsc"))
v2 = copy.deepcopy(v1)
value = v2["fields"][0]["type"][1]
value["fields"].append({"name": "note", "type": ["null", "string"], "default": None})
json.dump(v1, open(tmp + "/v1.json", "w"), separators=(",", ":"))
json.dump(v2, open(tmp + "/v2.json", "w"), separators=(",", ":"))
vname = value.get("namespace", v1["namespace"]) + "." + value["name"]
ts = ["2026-11-26T10:00:00Z", "2026-11-26T10:00:00.5Z", "2026-11-26T10:00:00.123456Z"]
def rec(i, note):
    after = {"order_id": i, "customer_id": 1, "product_id": 1, "quantity": 2, "unit_price": "10.00",
             "total_amount": "20.00", "status": "NEW", "payment_method": "card", "is_gift": False,
             "order_ts": ts[i - 1], "updated_ts": ts[i - 1]}
    if note is not None:
        after["note"] = {"string": note}
    source = {"version": "2.7.3.Final", "connector": "postgresql", "name": "t4test", "ts_ms": now,
              "snapshot": {"string": "false"}, "db": "shop", "sequence": None, "ts_us": {"long": now * 1000},
              "ts_ns": {"long": now * 1000000}, "schema": "public", "table": "orders", "txId": {"long": i},
              "lsn": {"long": i}, "xmin": None}
    return {"before": None, "after": {vname: after}, "source": source, "transaction": None, "op": "c",
            "ts_ms": {"long": now}, "ts_us": None, "ts_ns": None}
open(tmp + "/r1.jsonl", "w").write(json.dumps(rec(1, None)) + "\n" + json.dumps(rec(2, None)) + "\n")
open(tmp + "/r2.jsonl", "w").write(json.dumps(rec(3, "x")) + "\n")
PY

echo "---- 3. produce v1 x2, v2 x1 (AVRO, one-shot SR-image container)"
AVRO_PRODUCE "$(cat "$TMP/v1.json")" <"$TMP/r1.jsonl" >"$TMP/p1.log" 2>&1 || { tail -n 20 "$TMP/p1.log"; exit 1; }
AVRO_PRODUCE "$(cat "$TMP/v2.json")" <"$TMP/r2.jsonl" >"$TMP/p2.log" 2>&1 || { tail -n 20 "$TMP/p2.log"; exit 1; }

echo "---- 4. produce a raw text value and a tombstone"
printf 'k0|not-avro\nk1|NULL\n' | $COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:29092 --topic "$TOPIC" \
    --property parse.key=true --property 'key.separator=|' --property null.marker=NULL || exit 1

echo "---- 5. one-shot availableNow run of the job on the scratch topic and a fresh root"
$COMPOSE run --rm --no-deps -T -e SPARK_TOPICS=$TOPIC -e LAKE_ROOT="$ROOT" \
    -e CHECKPOINT_ROOT="s3a://$BUCKET/$SCRATCH/cp" -e SPARK_TRIGGER=availableNow -e SPARK_DRIVER_MEMORY=512m \
    spark >"$TMP/t4-ac13.log" 2>&1
rc=$?
echo "rc=$rc"
grep -E ' (INFO|WARNING|ERROR) ' "$TMP/t4-ac13.log" | cut -c1-220

echo "---- 6. outputs (Delta on MinIO: $ROOT)"
SQL "SELECT kafka_offset, order_id, note, typeof(note), kafka_value_schema_id, cdc_op, is_amount_ok, unix_micros(order_ts) FROM delta.\`$ROOT/bronze/orders\` ORDER BY 1" >"$TMP/changes.tsv"
SQL "SELECT kafka_offset, quarantine_reason_code, quarantine_reason FROM delta.\`$ROOT/bronze/quarantine/orders\` ORDER BY 1" >"$TMP/quarantine.tsv"
echo "-- changes:"; cat "$TMP/changes.tsv"
echo "-- quarantine:"; cat "$TMP/quarantine.tsv"
echo "-- log lines:"; grep -E 'unmapped column|tombstones' "$TMP/t4-ac13.log" | cut -c1-200

echo "---- 7. verdict"
python3 - "$TMP/changes.tsv" "$TMP/quarantine.tsv" "$TMP/t4-ac13.log" "$rc" <<'PY'
import re, sys
changes = [l.rstrip("\n").split("\t") for l in open(sys.argv[1]) if l.strip()]
quar = [l.rstrip("\n").split("\t") for l in open(sys.argv[2]) if l.strip()]
log = open(sys.argv[3]).read()
problems = []
if sys.argv[4] != "0": problems.append("rc=%s" % sys.argv[4])
if [c[:2] for c in changes] != [["0", "1"], ["1", "2"], ["2", "3"]]:
    problems.append("changes offsets/order_id %s" % [c[:2] for c in changes])
else:
    if [c[2] for c in changes] != ["NULL", "NULL", "x"]: problems.append("note %s" % [c[2] for c in changes])
    if {c[3] for c in changes} != {"string"}: problems.append("typeof(note) %s" % [c[3] for c in changes])
    a, a2, b = (c[4] for c in changes)
    if not (a == a2 and a != b): problems.append("schema ids %s,%s,%s (need A,A,B with A != B)" % (a, a2, b))
    if {c[5] for c in changes} != {"c"} or {c[6] for c in changes} != {"true"}:
        problems.append("cdc_op/is_amount_ok %s" % [c[5:7] for c in changes])
    base = 1795687200 * 10**6  # 2026-11-26T10:00:00Z: the three ZonedTimestamp forms keep their microseconds
    if [int(c[7]) - base for c in changes] != [0, 500000, 123456]:
        problems.append("order_ts micros %s" % [c[7] for c in changes])
if quar != [["3", "magic_byte", "magic byte 110 != 0"]]: problems.append("quarantine %s" % quar)
if len(re.findall(r"WARNING unmapped column orders\.note kept as string", log)) != 1:
    problems.append("expected exactly one 'WARNING unmapped column orders.note kept as string'")
if not re.search(r"tombstones query=changes_orders batch=\d+ count=1|progress query=changes_orders .*tombstones=1 ", log):
    problems.append("tombstone not counted once")
if re.search(r" ERROR |Traceback", log): problems.append("ERROR/Traceback in the job log")
ids = (changes[0][4], changes[2][4]) if len(changes) == 3 else ("?", "?")
print("PASS AC13 A=%s B=%s" % ids if not problems else "FAIL AC13 " + "; ".join(problems))
sys.exit(1 if problems else 0)
PY
