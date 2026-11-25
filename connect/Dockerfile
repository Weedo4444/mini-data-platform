# Custom Kafka Connect image = Debezium 2.7.4 + Confluent AVRO converter 7.7.13 (ADR 0002 section 2).
# Why custom: quay.io/debezium/connect ships no Confluent converter since Debezium 2.0.

# --- Stage 1: download the pinned jars, verify them, prove the converter class exists -----------------------
FROM curlimages/curl:8.23.0 AS fetch

WORKDIR /home/curl_user/jars
COPY jars.lock /home/curl_user/jars.lock

# Every jar is checked against a SHA-256 that the architect verified against the repository's published .sha1,
# so a tampered mirror or a silently re-published artefact fails the build instead of reaching the runtime.
# `set -eu` + `-f` on curl: any HTTP error or checksum mismatch stops the build (no partial plugin dir).
RUN set -eu; \
    grep -Ev '^[[:space:]]*(#|$)' /home/curl_user/jars.lock > /tmp/lock; \
    while read -r sum url; do \
        name="${url##*/}"; \
        curl -fsSL --retry 3 -o "$name" "$url"; \
        printf '%s  %s\n' "$sum" "$name" >> /tmp/sha256sums; \
    done < /tmp/lock; \
    sha256sum -c /tmp/sha256sums; \
    count="$(ls *.jar | wc -l)"; \
    [ "$count" -eq 31 ] || { echo "expected 31 jars, got $count" >&2; exit 1; }; \
    unzip -l kafka-connect-avro-converter-7.7.13.jar | grep -q 'io/confluent/connect/avro/AvroConverter.class' \
        || { echo "AvroConverter.class missing from kafka-connect-avro-converter-7.7.13.jar" >&2; exit 1; }

# --- Stage 2: the runtime image ------------------------------------------------------------------------------
FROM quay.io/debezium/connect:2.7.4.Final

# Own plugin directory under plugin.path (/kafka/connect): Connect's per-plugin class loader keeps the converter's
# Jackson 2.18 / Guava 32 / Avro 1.11.5 away from Kafka's /kafka/libs and from the Debezium connector's jars.
COPY --from=fetch /home/curl_user/jars/ /kafka/connect/confluent-avro-converter/
