# Task 4 Spark Structured Streaming image (ADR 0004 sections 1, 6, 10). Build context: ./spark
# Official Spark image + 5 checksummed connector jars baked in, so a restart or a clean start never needs the internet.

# --- Stage 1: download the pinned jars, verify them, prove the key classes exist -------------------------------
# Same pattern and the same pinned curl image as connect/Dockerfile (ADR 0002).
FROM curlimages/curl:8.23.0 AS fetch

WORKDIR /home/curl_user/jars
COPY jars.lock /home/curl_user/jars.lock

# Every jar is checked against the SHA-256 the architect cross-checked with Maven's .sha1: a tampered mirror or a
# re-published artefact fails the build instead of reaching the runtime. `set -eu` + `curl -f`: any HTTP error or
# mismatch stops the build. The count check catches a lock edit that forgot a line (or added a duplicate jar).
# The class checks prove the jars really carry the Kafka source and from_avro, not just the right file names.
RUN set -eu; \
    grep -Ev '^[[:space:]]*(#|$)' /home/curl_user/jars.lock > /tmp/lock; \
    while read -r sum url; do \
        name="${url##*/}"; \
        curl -fsSL --retry 3 -o "$name" "$url"; \
        printf '%s  %s\n' "$sum" "$name" >> /tmp/sha256sums; \
    done < /tmp/lock; \
    sha256sum -c /tmp/sha256sums; \
    count="$(ls *.jar | wc -l)"; \
    [ "$count" -eq 5 ] || { echo "expected 5 jars, got $count" >&2; exit 1; }; \
    unzip -l spark-sql-kafka-0-10_2.12-3.5.9.jar | grep -q 'org/apache/spark/sql/kafka010/KafkaSourceProvider.class' \
        || { echo "KafkaSourceProvider.class missing from spark-sql-kafka-0-10_2.12-3.5.9.jar" >&2; exit 1; }; \
    unzip -l spark-avro_2.12-3.5.9.jar | grep -q 'org/apache/spark/sql/avro/AvroDataToCatalyst.class' \
        || { echo "AvroDataToCatalyst.class missing from spark-avro_2.12-3.5.9.jar" >&2; exit 1; }

# --- Stage 2: the runtime image ------------------------------------------------------------------------------
# Spark 3.5.9 / Scala 2.12 / Java 17 / Python 3.10 (Ubuntu 22.04). Index digest at decision time (ADR 0004):
# sha256:8901b8427694267ed719f27aa1498815dbd3573efb3cde447246fbff29d07272. The connector jars above MUST carry the
# same 3.5.9 (AC1); bump both together.
FROM spark:3.5.9-scala2.12-java17-python3-ubuntu

USER root

# Into the image's own jars dir: on the classpath of the driver launched by PySpark, of `spark-sql` and of
# `spark-submit` alike, without --jars/--packages (no Ivy, no network at start). Root-owned like the image's jars.
COPY --from=fetch --chown=root:root /home/curl_user/jars/ /opt/spark/jars/

# PYTHONPATH: the image's python3 cannot import pyspark without it; /opt/spark-app makes `python3 -m app` work.
# LC_ALL is overridden too: the base image sets LC_ALL=en_US.UTF-8, which would win over LANG.
# TZ=UTC for the Python driver's own clock; the JVM gets -Duser.timezone=UTC in spark-defaults.conf.
# MALLOC_ARENA_MAX=2: glibc creates up to 8 x cores malloc arenas, and the driver runs ~300 threads (Kafka clients,
# Netty, state stores, UI). Their native memory is invisible to the JVM's own limits; NMT showed the JVM at 1.40 GB
# while the cgroup reached 1.93 GB (T4-AC17 FAIL, 96.5 % of 2g). With 2 arenas usage dropped by ~300 MB (measured
# side by side). In ENV (not compose) so one-shot runs (tests, spark-sql, AC13) get the same allocator behaviour.
ENV MALLOC_ARENA_MAX=2 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark-app \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONIOENCODING=utf-8 \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    TZ=UTC

# spark-defaults.conf + log4j2.properties (the base image has no conf dir; Spark falls back to INFO logging).
COPY conf/ /opt/spark/conf/

# Docker copies an image directory's ownership into a NEW empty named volume: without the chown, spark_data would be
# root-owned and the job (uid 185) could not write its output or checkpoints. /tmp/spark-health = heartbeat files.
RUN mkdir -p /data /tmp/spark-health \
    && chown 185:185 /data /tmp/spark-health

WORKDIR /opt/spark-app

# Code last, so an app change does not invalidate the jar layer. Tests stay in the image for `make spark-test` (AC14).
# Root-owned and read-only for uid 185 on purpose: the job writes only to /data and /tmp.
COPY app/ /opt/spark-app/app/
COPY tests/ /opt/spark-app/tests/

USER 185

# Same check as the compose healthcheck (compose wins when both exist): every query heartbeat younger than 60 s, or
# the start-up heartbeat while the job waits for Schema Registry subjects (ADR 0004 section 6).
HEALTHCHECK --interval=15s --timeout=5s --retries=4 --start-period=120s \
    CMD ["python3", "/opt/spark-app/app/healthcheck.py"]

# tini (no -g) is PID 1: reaps zombies and forwards SIGTERM to the Python driver ONLY, so the driver can drain the
# running micro-batches before stopping (section 5). With spark-submit as PID 1 the JVM's shutdown hook would kill the
# SparkContext under Python. The Python driver starts the JVM itself (PySpark launch_gateway).
# CMD (not ENTRYPOINT) holds the program, so `--entrypoint python3 … -m unittest` / `--entrypoint spark-sql` work.
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python3", "-m", "app"]
