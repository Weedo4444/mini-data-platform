# Task 7 dashboard image (ADR 0007 sections 1, 4, 5). Build context: ./dashboard
# Same Python base as the simulator and consumer (ADR 0001), pinned by tag AND index digest: the tag was rebuilt on
# 2026-11-28, and the hashed lock below was generated in exactly this image.
FROM python:3.11.18-slim-trixie@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

# Unbuffered: every log line reaches `docker compose logs` at once. TZ=UTC: the page and the probe speak UTC only.
# HOME=/tmp: the non-root user has no home dir, and /tmp is the only writable place (compose: read_only + tmpfs).
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=UTC \
    LANG=C.UTF-8 \
    HOME=/tmp

WORKDIR /app

# Dependencies first so code changes do not invalidate the pip layer.
# --require-hashes + --no-deps: exactly the 38 locked wheels, nothing resolved at build time (supply chain).
# --only-binary: no compiler in the image; a missing wheel must fail the build, not start a source build.
# pip check in the same RUN: a broken dependency set fails the build instead of the first page load.
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --no-deps --require-hashes --only-binary=:all: -r /app/requirements.txt \
    && pip check

# Streamlit reads ./.streamlit/config.toml from the working directory (telemetry off, no external-IP lookup).
COPY .streamlit/config.toml /app/.streamlit/config.toml
# Code as package /app/dashboard (python -m dashboard). Tests stay in the image for `make dashboard-test`.
COPY dashboard/ /app/dashboard/
COPY tests/ /app/tests/

# Non-root user, same uid as the simulator and consumer.
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin dashboard
USER 10001

EXPOSE 8501

# Same check as the compose healthcheck (compose's definition takes precedence when present). Stdlib only, no curl.
HEALTHCHECK --interval=15s --timeout=5s --retries=3 --start-period=30s \
    CMD ["python", "-c", "import sys,urllib.request as u; sys.exit(0 if u.urlopen('http://127.0.0.1:8501/_stcore/health', timeout=4).read() == b'ok' else 1)"]

# Exec form and no ENTRYPOINT: `python -m dashboard` validates the config and execs Streamlit, so Streamlit is PID 1
# and gets SIGTERM directly; `--entrypoint python ... -m dashboard.probe` / `-m tests` replace the command.
CMD ["python", "-m", "dashboard"]
