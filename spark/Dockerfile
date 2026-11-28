# Spark image for the streaming job (Task 4, ADR 0004 sections 1, 6, 10) and the gold batch job (Task 5, ADR 0005
# sections 3 and 6). Build context: ./spark. Official Spark image + 9 checksummed jars baked in (Kafka source + AVRO,
# Delta Lake 3.2.1, s3a), so a restart or a clean start never needs the internet. The `spark` and `gold` services use
# this one image (tag mini-data-platform-spark:task5).

# --- Stage 1: download the pinned jars, verify them, prove the key classes exist -------------------------------
# Same pattern and the same pinned curl image as connect/Dockerfile (ADR 0002).
FROM curlimages/curl:8.23.0 AS fetch

WORKDIR /home/curl_user/jars
COPY jars.lock /home/curl_user/jars.lock

# Every jar is checked against the SHA-256 the architect cross-checked with Maven's .sha1: a tampered mirror or a
# re-published artefact fails the build instead of reaching the runtime. `set -eu` + `curl -f`: any HTTP error or
# mismatch stops the build. The count check catches a lock edit that forgot a line (or added a duplicate jar).
# The class checks prove the jars really carry what we use, not just the right file names: the Kafka source and
# from_avro (Task 4); the Delta SQL extension, the Delta Python API (delta/tables.py, imported via PYTHONPATH below),
# the S3 log store, the s3a file system and the env-var credentials provider (Task 5).
RUN set -eu; \
    grep -Ev '^[[:space:]]*(#|$)' /home/curl_user/jars.lock > /tmp/lock; \
    while read -r sum url; do \
        name="${url##*/}"; \
        curl -fsSL --retry 3 -o "$name" "$url"; \
        printf '%s  %s\n' "$sum" "$name" >> /tmp/sha256sums; \
    done < /tmp/lock; \
    sha256sum -c /tmp/sha256sums; \
    count="$(ls *.jar | wc -l)"; \
    [ "$count" -eq 9 ] || { echo "expected 9 jars, got $count" >&2; exit 1; }; \
    has() { unzip -l "$1" | grep -q " $2\$" || { echo "$2 missing from $1" >&2; exit 1; }; }; \
    has spark-sql-kafka-0-10_2.12-3.5.9.jar org/apache/spark/sql/kafka010/KafkaSourceProvider.class; \
    has spark-avro_2.12-3.5.9.jar org/apache/spark/sql/avro/AvroDataToCatalyst.class; \
    has delta-spark_2.12-3.2.1.jar io/delta/sql/DeltaSparkSessionExtension.class; \
    has delta-spark_2.12-3.2.1.jar delta/tables.py; \
    has delta-storage-3.2.1.jar io/delta/storage/S3SingleDriverLogStore.class; \
    has hadoop-aws-3.3.4.jar org/apache/hadoop/fs/s3a/S3AFileSystem.class; \
    has aws-java-sdk-bundle-1.12.262.jar com/amazonaws/auth/EnvironmentVariableCredentialsProvider.class

# --- Stage 2: the runtime image ------------------------------------------------------------------------------
# Spark 3.5.9 / Scala 2.12 / Java 17 / Python 3.10 (Ubuntu 22.04). Index digest at decision time (ADR 0004):
# sha256:8901b8427694267ed719f27aa1498815dbd3573efb3cde447246fbff29d07272. The connector jars above MUST carry the
# same 3.5.9 (AC1); bump both together. hadoop-aws must equal the image's Hadoop (hadoop-client-api-3.3.4.jar).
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
# The delta-spark jar on PYTHONPATH: it contains the `delta` Python package (zipimport), so `from delta.tables import
# DeltaTable` works in the job, gold, tests and PySpark shells without pip (ADR 0004's "no Python packages" stands).
ENV MALLOC_ARENA_MAX=2 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark-app:/opt/spark/jars/delta-spark_2.12-3.2.1.jar \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONIOENCODING=utf-8 \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    TZ=UTC

# spark-defaults.conf + log4j2.properties (the base image has no conf dir; Spark falls back to INFO logging).
COPY conf/ /opt/spark/conf/

# Heartbeat dirs of the streaming job (/tmp/spark-health) and of the gold scheduler (/tmp/gold-health), owned by the
# runtime user. No /data any more: since Task 5 every output and checkpoint lives in MinIO (s3a://lake).
RUN mkdir -p /tmp/spark-health /tmp/gold-health \
    && chown 185:185 /tmp/spark-health /tmp/gold-health

WORKDIR /opt/spark-app

# Code last, so an app change does not invalidate the jar layer. Tests stay in the image for `make spark-test` (AC14).
# Root-owned and read-only for uid 185 on purpose: the jobs write only to MinIO and /tmp.
COPY app/ /opt/spark-app/app/
COPY tests/ /opt/spark-app/tests/

USER 185

# Same check as the `spark` compose healthcheck (compose wins when both exist; `gold` overrides it with its own):
# every query heartbeat younger than 60 s, or the start-up heartbeat while the job waits for Schema Registry subjects.
HEALTHCHECK --interval=15s --timeout=5s --retries=4 --start-period=120s \
    CMD ["python3", "/opt/spark-app/app/healthcheck.py"]

# tini (no -g) is PID 1: reaps zombies and forwards SIGTERM to the Python driver ONLY, so the driver can drain the
# running micro-batches before stopping (section 5). With spark-submit as PID 1 the JVM's shutdown hook would kill the
# SparkContext under Python. The Python driver starts the JVM itself (PySpark launch_gateway).
# CMD (not ENTRYPOINT) holds the program, so `--entrypoint python3 … -m unittest` / `--entrypoint spark-sql` work.
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python3", "-m", "app"]
