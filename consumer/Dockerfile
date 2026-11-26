# Task 3 consumer image (ADR 0003 sections 1, 5, 6). Build context: ./consumer
# Same pinned base as the simulator (ADR 0001): one Python base image for the whole platform.
FROM python:3.11.18-slim-trixie

# Unbuffered + UTF-8 (KA4): each record reaches `docker compose logs` / a pipe at once (latency AC11), and
# non-ASCII names never raise UnicodeEncodeError. LANG is already C.UTF-8 in the base; set explicitly anyway.
ENV PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8 \
    LANG=C.UTF-8 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Dependencies first so code changes do not invalidate the pip layer.
# --only-binary: confluent-kafka bundles librdkafka in its wheel; a missing wheel must fail the build instead of
# silently trying a source build of librdkafka (the slim image has no compiler).
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: -r /app/requirements.txt

# Code as package /app/consumer, run with `python -m consumer` from /app. Tests stay in the image (AC17).
COPY . /app/consumer/

# Non-root user (same uid as the simulator); /tmp stays world-writable for the heartbeat file.
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin cdc
USER 10001

# Same check as the compose healthcheck; compose's definition takes precedence when present.
# The poll loop and the Schema Registry backoff loop both touch /tmp/heartbeat at least every 5 s.
HEALTHCHECK --interval=15s --timeout=5s --retries=3 --start-period=30s \
    CMD ["python", "-c", "import os,sys,time; sys.exit(0 if time.time()-os.path.getmtime('/tmp/heartbeat')<30 else 1)"]

# Exec form and no ENTRYPOINT: python is PID 1 (gets SIGTERM directly, graceful stop), and
# `--entrypoint python ... -m unittest` can replace the command for the unit tests (AC17).
CMD ["python", "-m", "consumer"]
