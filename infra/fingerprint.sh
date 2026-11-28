#!/usr/bin/env bash
# fingerprint.sh – structure-only fingerprint of the frozen data contracts C1..C8 (Task 6 spec `## Data model` D1,
# ADR 0006 section 12 step 0). Used for AC15: B0 (Task 5 stack) vs. B1 (Task 6 stack) must be byte-identical:
#   diff -r docs/handovers/task-6-evidence/b0 docs/handovers/task-6-evidence/b1
#
#   usage: infra/fingerprint.sh <outdir>
#   env:   COMPOSE (default "docker compose"), e.g. COMPOSE="docker compose -p other" for another project
#
# Output: <outdir>/C1_postgres.txt .. C8_end_to_end.txt + SUMMARY.sha256 (sha256sum of the eight files).
#
# Rules, and WHY:
# - READ-ONLY. Every probe is a catalog SELECT, a REST GET, a Kafka `--describe`, an `mc ls`, a file hash inside a
#   running container, or a Delta READ in a throwaway spark container. Nothing is started, stopped or recreated
#   (`run --no-deps`, `exec`), no consumer group is joined, nothing is written to Postgres, Kafka, SR or the lake. A
#   Delta read never commits, so it is not a second writer on the live tables.
# - STRUCTURE ONLY. Names, types, counts, configs and hashes; never a row value, a message value, a Delta `add` action
#   (its `stats` hold column min/max values = PII on silver/customers) or an environment value that could be a secret.
#   The connector config is compared with the repo file inside the container; only "equal" and the differing key
#   NAMES leave it (a hash of the REST answer would be a hash over a possibly resolved password).
# - DETERMINISTIC. No timestamps, sizes, offsets, LSNs, ids (TopicId, schema id, Delta table id), batch numbers or
#   partition VALUES; every list is sorted with LC_ALL=C. Two runs on an unchanged stack give identical bytes, so the
#   run metadata (time, images) goes to stdout only, never into <outdir>.
# - Credentials stay in the containers: psql uses the postgres container's own env, mc the minio-init env (exactly
#   like `mc-local`), Spark its AWS_* env. `.env` is never read here.
set -euo pipefail
export LC_ALL=C

OUT="${1:-}"
[ -n "$OUT" ] || { echo "usage: $0 <outdir>" >&2; exit 2; }
COMPOSE="${COMPOSE:-docker compose}"
REPO="$(cd "$(dirname "$0")/.." && pwd)"
CONNECTOR_JSON="$REPO/connect/shop-postgres-cdc.json"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

log() { echo "fingerprint: $*" >&2; }

# Runs a probe, keeps its stderr in a file and shows it only on failure: compose prints "Container ... Creating"
# lines and Spark its start-up log on stderr, which are noise unless something broke.
probe() {
    local name="$1"; shift
    if ! "$@" 2>"$TMP/$name.err"; then
        log "probe $name FAILED:"; sed 's/^/  /' "$TMP/$name.err" >&2
        exit 1
    fi
}

# ---------------------------------------------------------------------------------------------------------------
# C1 PostgreSQL catalog of the 3 simulator tables + publication + slot (no row values, no sequence positions).
c1() {
    $COMPOSE exec -T postgres sh -c 'psql -X -q -At -F "|" -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
\echo '# C1 PostgreSQL catalog: shop tables, constraints, indexes, identity, replica identity, publication, slot'
\echo '## columns: table|ordinal|name|data_type|precision|scale|char_len|datetime_precision|nullable|is_identity|identity_generation|default'
SELECT table_name, ordinal_position, column_name, data_type, numeric_precision, numeric_scale,
       character_maximum_length, datetime_precision, is_nullable, is_identity, identity_generation, column_default
FROM information_schema.columns
WHERE table_schema = 'public' AND table_name IN ('customers', 'products', 'orders')
ORDER BY table_name COLLATE "C", ordinal_position;
\echo '## constraints: table|name|type|definition'
SELECT c.relname, k.conname, k.contype, pg_get_constraintdef(k.oid)
FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid
WHERE c.relnamespace = 'public'::regnamespace AND c.relname IN ('customers', 'products', 'orders')
ORDER BY c.relname COLLATE "C", k.conname COLLATE "C";
\echo '## indexes: table|name|definition'
SELECT tablename, indexname, indexdef FROM pg_indexes
WHERE schemaname = 'public' AND tablename IN ('customers', 'products', 'orders')
ORDER BY tablename COLLATE "C", indexname COLLATE "C";
\echo '## identity sequences (definition only, never last_value): sequence|table|column|type|start|min|max|increment|cycle|cache'
SELECT s.sequencename, c.relname, a.attname, s.data_type, s.start_value, s.min_value, s.max_value,
       s.increment_by, s.cycle, s.cache_size
FROM pg_sequences s
JOIN pg_class sc ON sc.relname = s.sequencename AND sc.relnamespace = 'public'::regnamespace
JOIN pg_depend d ON d.objid = sc.oid AND d.deptype IN ('a', 'i')
JOIN pg_class c ON c.oid = d.refobjid
JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
WHERE s.schemaname = 'public' AND c.relname IN ('customers', 'products', 'orders')
ORDER BY s.sequencename COLLATE "C";
\echo '## replica identity (f = FULL): table|relreplident'
SELECT relname, relreplident FROM pg_class
WHERE relnamespace = 'public'::regnamespace AND relkind = 'r' AND relname IN ('customers', 'products', 'orders')
ORDER BY relname COLLATE "C";
\echo '## publications: name|all_tables|insert|update|delete|truncate|via_root'
SELECT pubname, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate, pubviaroot
FROM pg_publication ORDER BY pubname COLLATE "C";
\echo '## publication tables: publication|schema|table'
SELECT pubname, schemaname, tablename FROM pg_publication_tables
ORDER BY pubname COLLATE "C", schemaname COLLATE "C", tablename COLLATE "C";
\echo '## replication slots (no LSN, no active flag): name|plugin|type|database|temporary|two_phase'
SELECT slot_name, plugin, slot_type, database, temporary, two_phase
FROM pg_replication_slots ORDER BY slot_name COLLATE "C";
SQL
}

# ---------------------------------------------------------------------------------------------------------------
# C2 Kafka topics. One exec, three admin calls; small heap because exec inherits the broker's -Xms512m (Makefile).
# TopicId is per creation (volatile) and dropped; `--describe` lists topics in random order, so everything is sorted.
c2_raw() {
    $COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka sh -c '
        set -e; B=kafka:29092; K=/opt/kafka/bin
        echo "@@LIST"; $K/kafka-topics.sh --bootstrap-server $B --list
        echo "@@DESCRIBE"; $K/kafka-topics.sh --bootstrap-server $B --describe \
            --topic "shop\.public\.(customers|products|orders)|__debezium-heartbeat\.shop"
        echo "@@CONFIGS"; $K/kafka-configs.sh --bootstrap-server $B --describe --entity-type topics'
}
c2_format() {
    awk -v want='^(shop\\.public\\.(customers|products|orders)|__debezium-heartbeat\\.shop)$' '
        /^@@/ { sec = $1; next }
        sec == "@@LIST" && NF { print "topic " $1; next }
        sec == "@@DESCRIBE" && /^Topic:/ && /PartitionCount:/ {
            t = ""; pc = ""; rf = ""; cfg = ""
            for (i = 1; i <= NF; i++) {
                if ($i == "Topic:") t = $(i + 1)
                if ($i == "PartitionCount:") pc = $(i + 1)
                if ($i == "ReplicationFactor:") rf = $(i + 1)
                if ($i == "Configs:") cfg = $(i + 1)
            }
            n = split(cfg, a, ","); line = ""
            # insertion sort: keeps awk POSIX (no asort)
            for (i = 2; i <= n; i++) { v = a[i]; j = i - 1; while (j > 0 && a[j] > v) { a[j + 1] = a[j]; j-- } a[j + 1] = v }
            for (i = 1; i <= n; i++) line = line (i > 1 ? "," : "") a[i]
            print "describe " t " partitions=" pc " replication_factor=" rf " configs=" line; next
        }
        sec == "@@DESCRIBE" && /Partition:/ {
            for (i = 1; i <= NF; i++) {
                if ($i == "Topic:") t = $(i + 1); if ($i == "Partition:") p = $(i + 1)
                if ($i == "Leader:") l = $(i + 1); if ($i == "Replicas:") r = $(i + 1); if ($i == "Isr:") s = $(i + 1)
            }
            print "partition " t " " p " leader=" l " replicas=" r " isr=" s; next
        }
        sec == "@@CONFIGS" && /^Dynamic configs for topic / { t = $5; next }
        sec == "@@CONFIGS" && /^  / && t ~ want { sub(/^ +/, ""); print "config " t " " $0; next }
    ' | sort
}
c2() {
    echo "# C2 Kafka: all topic names; partitions, RF, configs of the 3 CDC topics + heartbeat (no TopicId, no offsets)"
    c2_raw > "$TMP/c2.raw" 2>"$TMP/c2.err" || { cat "$TMP/c2.err" >&2; return 1; }
    c2_format < "$TMP/c2.raw"
}

# ---------------------------------------------------------------------------------------------------------------
# C3 Schema Registry + C4 connector config, in one throwaway consumer container (Python + fastavro, already built;
# no host Python needed). The repo connector JSON comes in on stdin and is compared inside the container.
C34_PY='
import hashlib, json, sys, urllib.error, urllib.request
from fastavro.schema import to_parsing_canonical_form

def get(url):
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.load(r)

sr = "http://schema-registry:8081"
out3 = ["# C3 Schema Registry: subjects, version lists, compatibility, version-1 schema (sha256 of the raw text + Avro Parsing Canonical Form). No schema ids"]
out3.append("global_compatibility " + get(sr + "/config")["compatibilityLevel"])
subjects = sorted(get(sr + "/subjects"))
out3.append("subject_count %d" % len(subjects))
for s in subjects:
    out3.append("subject " + s)
    out3.append("  versions " + json.dumps(sorted(get(sr + "/subjects/%s/versions" % s))))
    try:
        lvl = get(sr + "/config/%s?defaultToGlobal=false" % s)["compatibilityLevel"]
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
        lvl = "(unset, global applies)"
    out3.append("  compatibility " + lvl)
    v1 = get(sr + "/subjects/%s/versions/1" % s)
    raw = v1["schema"]
    canon = to_parsing_canonical_form(json.loads(raw))
    out3.append("  v1_schema_type " + v1.get("schemaType", "AVRO"))
    out3.append("  v1_references " + json.dumps(v1.get("references", [])))
    out3.append("  v1_raw_sha256 " + hashlib.sha256(raw.encode()).hexdigest())
    out3.append("  v1_canonical_sha256 " + hashlib.sha256(canon.encode()).hexdigest())
    out3.append("  v1_canonical " + canon)

file_bytes = sys.stdin.buffer.read()
repo_cfg = json.loads(file_bytes)
name = "shop-postgres-cdc"
rest_cfg = get("http://connect:8083/connectors/%s/config" % name)
# Connect adds the connector name to the stored config; the repo file is the flat map without it.
rest_cmp = {k: v for k, v in rest_cfg.items() if not (k == "name" and v == name and "name" not in repo_cfg)}
differ = sorted(k for k in set(repo_cfg) | set(rest_cmp) if repo_cfg.get(k) != rest_cmp.get(k))
out4 = ["# C4 connector config: repo file hash, equality with the deployed config (key names only, never values)"]
out4.append("connector " + name)
out4.append("file connect/shop-postgres-cdc.json sha256 " + hashlib.sha256(file_bytes).hexdigest())
out4.append("file_keys %d" % len(repo_cfg))
out4.append("rest_config_equals_file " + ("yes" if not differ else "no"))
out4.append("differing_keys " + json.dumps(differ))
for k in sorted(repo_cfg):
    out4.append("key " + k)
print("@@C3"); print("\n".join(out3)); print("@@C4"); print("\n".join(out4))
'
c34() {
    $COMPOSE run --rm --no-deps -T --entrypoint python consumer -c "$C34_PY" < "$CONNECTOR_JSON"
}

# ---------------------------------------------------------------------------------------------------------------
# C5 Delta tables: df.schema.json() + DESCRIBE DETAIL without the volatile fields (id, createdAt, lastModified,
# numFiles, sizeInBytes). ADR 0006 section 12: one-shot `compose run --no-deps spark`, read-only, small driver.
C5_PY='
import hashlib, json, os, sys
from pyspark.sql import SparkSession

root = os.environ["LAKE_ROOT"].rstrip("/")
T = ("customers", "products", "orders")
tables = ["bronze/" + t for t in T] + ["silver/" + t for t in T] + [
    "gold/dim_customer", "gold/dim_product", "gold/dim_date", "gold/fact_orders",
    "gold/agg_daily_sales", "gold/agg_order_flow_1m"]
optional = ["bronze/quarantine/" + t for t in T]  # D1: "when created"

spark = (SparkSession.builder.master("local[1]").appName("mini-data-platform-fingerprint")
         .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
from delta.tables import DeltaTable

KEEP = ("format", "partitionColumns", "clusteringColumns", "properties", "minReaderVersion", "minWriterVersion",
        "tableFeatures")
out = ["# C5 Delta tables: schema (df.schema.json) + DESCRIBE DETAIL (format, partitioning, properties, protocol); no ids/sizes/times"]
for rel in tables + optional:
    path = root + "/" + rel
    out.append("table " + rel)
    if not DeltaTable.isDeltaTable(spark, path):
        out.append("  status " + ("absent (created only on demand)" if rel in optional else "MISSING"))
        continue
    out.append("  status present")
    d = spark.sql("DESCRIBE DETAIL delta.`%s`" % path).collect()[0].asDict(recursive=True)
    out.append("  location " + d["location"].replace(root, "<lake>", 1))
    for k in KEEP:
        v = d.get(k)
        if isinstance(v, dict):
            v = dict(sorted(v.items()))
        elif isinstance(v, list) and k in ("tableFeatures",):
            v = sorted(v)
        out.append("  %s %s" % (k, json.dumps(v, sort_keys=True)))
    schema = spark.read.format("delta").load(path).schema
    sj = schema.json()
    out.append("  schema_sha256 " + hashlib.sha256(sj.encode()).hexdigest())
    for i, f in enumerate(schema.fields, 1):
        out.append("  field %d %s %s nullable=%s" % (i, f.name, f.dataType.simpleString(), str(f.nullable).lower()))
    out.append("  schema_json " + sj)
spark.stop()
for line in out:
    print("FP|" + line)
'
c5() {
    $COMPOSE run --rm --no-deps -T -e SPARK_DRIVER_MEMORY=512m --entrypoint python3 spark -c "$C5_PY" \
        > "$TMP/c5.raw" 2>"$TMP/c5.err" || { cat "$TMP/c5.err" >&2; return 1; }
    # Only our own lines: Spark may print to stdout too.
    sed -n 's/^FP|//p' "$TMP/c5.raw"
}

# ---------------------------------------------------------------------------------------------------------------
# C6 lake + checkpoint layout: directories only (plus fixed-name files, i.e. names without digits), walked with
# non-recursive `mc ls`. Never descends into _delta_log/ (thousands of commits, ADR 0006 D2 reading rule), offsets/,
# commits/ (batch-numbered files) or partition directories (`col=value`: the value is data, shown as `col=*`).
C6_SH='
set -eu
mc alias set local "$MINIO_URL" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
echo "bucket $S3_BUCKET"
walk() {  # $1 = path relative to the bucket, ending in /
    mc ls "local/$S3_BUCKET/$1" | awk "{print \$NF}" | sort | while read -r e; do
        case "$e" in
            */)
                case "$e" in
                    *=*/) echo "dir $1${e%%=*}=*/" ;;
                    _delta_log/|offsets/|commits/) echo "dir $1$e" ;;
                    *) echo "dir $1$e"; walk "$1$e" ;;
                esac ;;
            *[0-9]*) : ;;
            *) echo "file $1$e" ;;
        esac
    done
}
walk ""
'
c6() {
    echo "# C6 lake layout: directories (partition values as col=*), fixed-name files only; no data/log/batch file names"
    $COMPOSE run --rm --no-deps -T --entrypoint sh minio-init -s <<<"$C6_SH" > "$TMP/c6.raw" 2>"$TMP/c6.err" \
        || { cat "$TMP/c6.err" >&2; return 1; }
    # uniq: several partition directories collapse to the same `col=*` line.
    sort -u "$TMP/c6.raw"
}

# ---------------------------------------------------------------------------------------------------------------
# C7 / C8 have no runtime schema: D1 proves them by tests (consumer unit tests + smoke T3; make test / test-ac13 /
# test-ac14). What CAN be fingerprinted read-only is that the deployed code behind them equals the repo: sha256 of
# the runtime files inside the RUNNING containers (tests excluded, like E0) and the two consumer settings that are
# part of C7. This catches an image built from other code, which a git diff alone cannot.
c7() {
    echo "# C7 consumer: runtime code in the running consumer container, effective contract settings, installed packages"
    echo "# behavioural proof (render format, PII masking): make consumer-test + smoke T3 at release (D1)"
    $COMPOSE exec -T consumer sh -c '
        cd /app/consumer && sha256sum *.py requirements.txt | awk "{print \"code \" \$2 \" \" \$1}"
        # Only these two keys are read; empty = the code default (topic regex ^shop\.public\..+, masking on).
        echo "env CONSUMER_TOPIC_PATTERN=${CONSUMER_TOPIC_PATTERN:-<code default>}"
        echo "env CONSUMER_MASK_PII=${CONSUMER_MASK_PII:-<code default>}"
        python -m pip list --format=freeze 2>/dev/null | sed "s/^/package /"' | sort
}
c8() {
    echo "# C8 end-to-end: runtime code of the producers of every layer, in the running containers (tests excluded)"
    echo "# behavioural proof (bronze = Kafka, silver = PG, gold rules, no window twice): make test, test-ac13, test-ac14 at release (D1)"
    {
        $COMPOSE exec -T simulator sh -c 'cd /app/simulator && sha256sum *.py requirements.txt' | awk '{print "simulator code " $2 " " $1}'
        for svc in spark gold; do
            $COMPOSE exec -T "$svc" sh -c '
                cd /opt/spark-app/app && sha256sum *.py | awk "{print \"app \" \$2 \" \" \$1}"
                cd /opt/spark/conf && sha256sum * | awk "{print \"conf \" \$2 \" \" \$1}"
                cd /opt/spark/jars && echo "jars_count $(ls | wc -l)" && echo "jars_sha256 $(sha256sum * | sha256sum | cut -d" " -f1)"' \
                | sed "s/^/$svc /"
        done
    } | sort
}

# ---------------------------------------------------------------------------------------------------------------
log "capturing into $OUT (compose: $COMPOSE)"
start=$(date +%s)
# Independent probes run in parallel (C5 is the slow one: a Spark JVM, ~15-30 s).
( probe c5 c5 > "$TMP/C5_delta.txt" ) & p5=$!
probe c1 c1 > "$TMP/C1_postgres.txt"
probe c2 c2 > "$TMP/C2_kafka_topics.txt"
probe c34 c34 > "$TMP/c34.raw"
awk '/^@@C3$/{f=1; next} /^@@C4$/{f=0} f' "$TMP/c34.raw" > "$TMP/C3_schema_registry.txt"
awk '/^@@C4$/{f=1; next} f' "$TMP/c34.raw" > "$TMP/C4_connector.txt"
probe c6 c6 > "$TMP/C6_lake_layout.txt"
probe c7 c7 > "$TMP/C7_consumer.txt"
probe c8 c8 > "$TMP/C8_end_to_end.txt"
wait "$p5" || { log "C5 failed"; exit 1; }

FILES="C1_postgres.txt C2_kafka_topics.txt C3_schema_registry.txt C4_connector.txt C5_delta.txt C6_lake_layout.txt C7_consumer.txt C8_end_to_end.txt"
for f in $FILES; do
    [ -s "$TMP/$f" ] || { log "$f is empty"; exit 1; }
done
(cd "$TMP" && sha256sum $FILES > SUMMARY.sha256)

mkdir -p "$OUT"
for f in $FILES SUMMARY.sha256; do cp "$TMP/$f" "$OUT/$f"; done
# Run metadata on stdout only (never in OUT: it would break byte-identical B0/B1 comparison).
echo "fingerprint: done in $(( $(date +%s) - start )) s at $(date -u +%Y-%m-%dT%H:%M:%SZ) git=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo n/a)"
$COMPOSE ps --format '{{.Service}} {{.Image}}' | sort | sed 's/^/fingerprint: image /'
cat "$OUT/SUMMARY.sha256"
