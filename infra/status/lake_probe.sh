#!/bin/sh
# lake_probe.sh – MinIO side of `make status` (ADR 0006 section 3, spec D2.3). Runs INSIDE a one-off container of the
# minio image, fed on stdin, so the image stays unchanged and no mc/password is needed on the host:
#   docker compose run --rm --no-deps -T --entrypoint sh minio-init -s < infra/status/lake_probe.sh
#
# Prints `key=value` lines, numbers and operation words only:
#   q.<query>.batch / .batch_ts_ms / .offset / .committed     newest checkpoint batch of each streaming query
#   t.<table>.version / .ts_ms / .op                           newest Delta commit
#   t.<table>.data_ts_ms                                       newest commit that is not OPTIMIZE / VACUUM*
#   t.<table>.write_ts_ms                                      newest WRITE commit
# PRIVACY: of a Delta commit only the `commitInfo` line is read, and of it only `timestamp` and `operation`. The other
# lines (`add` actions) carry `stats` with column min/max values, i.e. names and e-mails on silver/customers.
# COST: a _delta_log is never listed in full (thousands of commits); only the 100-version prefix after
# `_last_checkpoint`. Read-only: nothing is written anywhere.
set -u
mc alias set local "$MINIO_URL" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1 || { echo "error=mc_alias"; exit 1; }
L="local/${S3_BUCKET:-lake}"
LOOKBACK=10   # commits walked back to find the newest data / WRITE commit (maintenance commits are rare)

names() { mc ls "$1" 2>/dev/null | awk '{print $NF}'; }

for q in changes_customers changes_products changes_orders order_flow_1m; do
    cp="$L/_checkpoints/$q"
    n=$(names "$cp/offsets/" | grep -E '^[0-9]+$' | sort -n | tail -n 1)
    [ -n "$n" ] || { echo "q.$q.batch="; continue; }
    off=$(mc cat "$cp/offsets/$n" 2>/dev/null) || { echo "q.$q.batch="; continue; }
    echo "q.$q.batch=$n"
    echo "q.$q.batch_ts_ms=$(printf '%s\n' "$off" | sed -n 2p | grep -o '"batchTimestampMs":[0-9]*' | cut -d: -f2)"
    # Kafka source: line 3 = {"<topic>":{"0":<next offset>}}; the Delta source of order_flow_1m has no "0" key.
    echo "q.$q.offset=$(printf '%s\n' "$off" | sed -n 3p | grep -o '"0":[0-9]*' | head -n 1 | cut -d: -f2)"
    if mc stat "$cp/commits/$n" >/dev/null 2>&1; then echo "q.$q.committed=1"; else echo "q.$q.committed=0"; fi
done

# commit_info <log dir> <version> -> "<timestamp> <operation>" (operation with spaces replaced by _)
commit_info() {
    f=$(printf '%s/%020d.json' "$1" "$2")
    mc cat "$f" 2>/dev/null | grep '^{"commitInfo"' | head -n 1 | {
        read -r line || exit 0
        ts=$(printf '%s' "$line" | grep -o '"timestamp":[0-9]*' | head -n 1 | cut -d: -f2)
        op=$(printf '%s' "$line" | grep -o '"operation":"[A-Z_ ]*"' | head -n 1 | cut -d'"' -f4 | tr ' ' '_')
        echo "$ts $op"
    }
}

for t in bronze/customers bronze/products bronze/orders silver/customers silver/products silver/orders gold/agg_daily_sales; do
    log="$L/$t/_delta_log"
    cpv=$(mc cat "$log/_last_checkpoint" 2>/dev/null | grep -o '"version":[0-9]*' | head -n 1 | cut -d: -f2)
    cpv=${cpv:-0}
    p=$(printf '%020d' "$cpv" | cut -c1-18)
    list=$(names "$log/$p")
    # Within 10 of a hundred boundary the newest commit may already be in the next 100-version prefix.
    if [ $((cpv % 100)) -ge 90 ]; then
        p2=$(printf '%020d' $(( (cpv / 100 + 1) * 100 )) | cut -c1-18)
        list="$list
$(names "$log/$p2")"
    fi
    v=$(printf '%s\n' "$list" | grep -E '^[0-9]{20}\.json$' | sort | tail -n 1 | cut -c1-20 | sed 's/^0*//')
    if [ -z "$v" ] && printf '%s\n' "$list" | grep -q '^00000000000000000000\.json$'; then v=0; fi
    [ -n "$v" ] || { echo "t.$t.version="; continue; }
    echo "t.$t.version=$v"
    i=0; data=""; write=""
    while [ "$i" -lt "$LOOKBACK" ] && [ "$((v - i))" -ge 0 ]; do
        info=$(commit_info "$log" $((v - i)))
        ts=${info%% *}; op=${info#* }
        if [ "$i" = 0 ]; then echo "t.$t.ts_ms=$ts"; echo "t.$t.op=$op"; fi
        case "$op" in
            OPTIMIZE|VACUUM_START|VACUUM_END|"") ;;
            *) [ -n "$data" ] || data=$ts ;;
        esac
        [ "$op" = WRITE ] && [ -z "$write" ] && write=$ts
        [ -n "$data" ] && { [ "$t" != gold/agg_daily_sales ] || [ -n "$write" ]; } && break
        i=$((i + 1))
    done
    echo "t.$t.data_ts_ms=$data"
    echo "t.$t.write_ts_ms=$write"
done
echo "done=1"
