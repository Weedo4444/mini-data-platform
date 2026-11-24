# Task 1 simulator image (ADR 0001 section 1). Build context: ./simulator
FROM python:3.11.18-slim-trixie

# Unbuffered stdout: event log lines reach `docker compose logs` at once (the acceptance criteria grep them).
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Dependencies first so code changes do not invalidate the pip layer. psycopg-binary bundles libpq: no apt-get.
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY . /app/simulator/

# Non-root user (ADR 0001); /tmp stays world-writable for the heartbeat file.
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin sim
USER 10001

# Same check as the compose healthcheck (ADR 0001, 3.7); compose's definition takes precedence when present.
HEALTHCHECK --interval=15s --timeout=5s --retries=3 --start-period=90s \
    CMD ["python", "-c", "import os,sys,time; sys.exit(0 if time.time()-os.path.getmtime('/tmp/heartbeat')<30 else 1)"]

# Exec form: python is PID 1 and receives SIGTERM directly (graceful stop, exit 0).
CMD ["python", "-m", "simulator"]
