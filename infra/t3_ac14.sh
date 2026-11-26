#!/usr/bin/env bash
# infra/t3_ac14.sh – Task 3 AC14 (spec task-3 block 5, K9): consumer robustness on a scratch topic.
#
# Produces to `t3test.events` (never a shop.* topic):
#   offsets 0-1  AVRO schema v1 {id:int}                         -> records, value_schema_id A
#   offset  2    AVRO schema v2 {id:int, note:[null,string]}     -> record, value_schema_id B != A, no restart
#   offset  3    raw text value "not-avro" (key k0)              -> no record, ERROR "magic byte 110 != 0"
#   offset  4    tombstone (key k1, value null)                  -> tombstone record with raw key "k1"
# then reads it with the Python consumer (on-demand, exit at end) and checks output and stderr.
# Cleanup (always, also on failure): delete the topic and the subject (soft + permanent). Not part of `make test`
# (AC19 lists AC2-AC8, AC11, AC20) because it creates and deletes a topic and a subject.
# The AVRO producer runs as a one-shot container from the SR image, never `exec` in the registry (ADR 0003 s. 7).
#
# Environment: COMPOSE (default "docker compose"). Needs bash, docker compose, python3 on the host.
set -u

COMPOSE="${COMPOSE:-docker compose}"
TOPIC=t3test.events
SUBJECT=$TOPIC-value
TMP=$(mktemp -d)

KCLI() { local tool=$1; shift; $COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/$tool --bootstrap-server kafka:29092 "$@"; }
SR() { $COMPOSE exec -T schema-registry curl -sS --max-time 10 "$@"; }
CONSUME() { $COMPOSE run --rm --no-deps -T -e CONSUMER_OUTPUT=json -e CONSUMER_FROM_BEGINNING=true \
  -e CONSUMER_EXIT_AT_END=true ${1:+-e CONSUMER_TOPIC_PATTERN="$1"} consumer; }
AVRO_PRODUCE() { $COMPOSE run --rm --no-deps -T --entrypoint kafka-avro-console-producer schema-registry \
  --bootstrap-server kafka:29092 --topic "$TOPIC" --property schema.registry.url=http://schema-registry:8081 \
  --property value.schema="$1"; }

topic_exists() { KCLI kafka-topics.sh --list 2>/dev/null | grep -qx "$TOPIC"; }

cleanup() {
    KCLI kafka-topics.sh --delete --topic "$TOPIC" >/dev/null 2>&1
    SR -X DELETE "http://localhost:8081/subjects/$SUBJECT" >/dev/null 2>&1
    SR -X DELETE "http://localhost:8081/subjects/$SUBJECT?permanent=true" >/dev/null 2>&1
}
finish() {
    cleanup
    sleep 3
    left_topics=$(KCLI kafka-topics.sh --list 2>/dev/null | grep -c '^t3test' || true)
    left_subjects=$(SR http://localhost:8081/subjects 2>/dev/null | grep -o '"t3test[^"]*"' | wc -l)
    echo "cleanup: t3test topics left=$left_topics, t3test subjects left=$left_subjects"
    rm -rf "$TMP"
}
trap finish EXIT

# A leftover from an interrupted run would shift the offsets: remove it and wait until the broker forgot it.
if topic_exists; then
    echo "---- removing leftover $TOPIC"
    cleanup
    for _ in $(seq 1 20); do topic_exists || break; sleep 1; done
fi

echo "---- 1. create $TOPIC"
KCLI kafka-topics.sh --create --topic "$TOPIC" --partitions 1 --replication-factor 1 || exit 1

echo "---- 2. produce v1 x2, v2 x1 (AVRO, one-shot SR-image container)"
V1='{"type":"record","name":"Evt","fields":[{"name":"id","type":"int"}]}'
V2='{"type":"record","name":"Evt","fields":[{"name":"id","type":"int"},{"name":"note","type":["null","string"],"default":null}]}'
printf '{"id":1}\n{"id":2}\n' | AVRO_PRODUCE "$V1" >"$TMP/p1.log" 2>&1 || { tail -n 20 "$TMP/p1.log"; exit 1; }
printf '{"id":3,"note":{"string":"x"}}\n' | AVRO_PRODUCE "$V2" >"$TMP/p2.log" 2>&1 || { tail -n 20 "$TMP/p2.log"; exit 1; }

echo "---- 3. produce a raw text value and a tombstone"
printf 'k0|not-avro\nk1|NULL\n' | $COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:29092 --topic "$TOPIC" \
    --property parse.key=true --property 'key.separator=|' --property null.marker=NULL || exit 1

echo "---- 4. consume with the Python consumer"
CONSUME '^t3test\.' >"$TMP/evo.jsonl" 2>"$TMP/evo.err"; rc=$?
echo "rc=$rc"
echo "-- stdout (json records):"; cat "$TMP/evo.jsonl"
echo "-- stderr (without the start-up lines):"; grep -vE ' INFO (config|versions|on-demand|exit at end)|Container ' "$TMP/evo.err"

echo "---- 5. verdict"
python3 - "$TMP/evo.jsonl" "$TMP/evo.err" "$rc" <<'PY'
import json, re, sys
recs = {r["offset"]: r for r in map(json.loads, open(sys.argv[1]))}
err = open(sys.argv[2]).read()
problems = []
if sys.argv[3] != "0": problems.append("rc=%s" % sys.argv[3])
if sorted(recs) != [0, 1, 2, 4]: problems.append("offsets %s != [0, 1, 2, 4]" % sorted(recs))
a = recs.get(0, {}).get("value_schema_id"); b = recs.get(2, {}).get("value_schema_id")
for o, want in ((0, {"id": 1}), (1, {"id": 2}), (2, {"id": 3, "note": "x"})):
    r = recs.get(o, {})
    if r.get("value_format") != "avro" or r.get("value") != want: problems.append("offset %d: %s" % (o, r))
if recs.get(1, {}).get("value_schema_id") != a or a is None or b is None or a == b:
    problems.append("schema ids A=%s B=%s (need A for 0-1, B != A for 2)" % (a, b))
t = recs.get(4, {})
if not (t.get("tombstone") is True and t.get("key_format") == "raw_utf8" and t.get("key") == "k1"):
    problems.append("offset 4 not a tombstone with raw key k1: %s" % t)
checks = [
    "INFO schema change on t3test.events: value schema id %s -> %s" % (a, b),
    "ERROR decode error topic=t3test.events partition=0 offset=3 part=value reason=magic byte 110 != 0",
]
problems += ["missing stderr line: " + c for c in checks if c not in err]
if not re.search(r"summary consumed=5 printed=4 errors=1 tombstones=1 ", err): problems.append("summary line")
print("PASS AC14 A=%s B=%s" % (a, b) if not problems else "FAIL AC14 " + "; ".join(problems))
sys.exit(1 if problems else 0)
PY
