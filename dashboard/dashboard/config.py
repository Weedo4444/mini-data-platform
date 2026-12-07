"""Configuration from environment variables only (ADR 0007 section 4, spec N7).

One parser for every entry point (server start, page, probe, AppTest check), so the page can never run with a value
the start-up validation would have rejected. An empty string means "use the default", because compose passes
`${VAR:-}` for every optional key (ADR 0007 section 8).
"""

from __future__ import annotations

import logging
import re
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

# Same rule as infra/minio/minio-init.sh, so a bucket the init script accepts is accepted here and vice versa.
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_INT_RE = re.compile(r"^[0-9]+$")
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")

REFRESH_DEFAULT, REFRESH_MIN = 30, 10
FLOW_MINUTES_DEFAULT, FLOW_MINUTES_MIN, FLOW_MINUTES_MAX = 60, 5, 1440
# DR6: must equal the gold service's own default and minimum (spark/app/config.py), so T_gold matches its healthcheck.
GOLD_INTERVAL_DEFAULT, GOLD_INTERVAL_MIN = 300, 30

LOGGER_NAME = "dashboard"


class ConfigError(Exception):
    """An invalid configuration value; `variable` is printed so the operator knows which line of .env to fix."""

    def __init__(self, variable: str, message: str) -> None:
        super().__init__(f"{variable} {message}")
        self.variable = variable
        self.message = message


@dataclass(frozen=True)
class Config:
    bucket: str
    gold_uri: str
    endpoint_url: str | None
    region: str
    allow_http: bool
    access_key_id: str | None
    # repr=False: a config object that ends up in a log line or traceback must never carry the secret.
    secret_access_key: str | None = field(repr=False)
    refresh_sec: int
    flow_minutes: int
    gold_interval_sec: int
    log_level: str

    @property
    def is_local(self) -> bool:
        """Local paths exist only for unit tests and AppTest fixtures; they get no S3 options."""
        return not self.gold_uri.startswith("s3://")

    @property
    def gold_threshold_sec(self) -> int:
        """S1/S2 T_gold = 2 x GOLD_INTERVAL_SEC + 60 s, the same limit as spark/app/gold_healthcheck.py (V5)."""
        return 2 * self.gold_interval_sec + 60

    def table_uri(self, table: str) -> str:
        return f"{self.gold_uri}/{table}"

    def storage_options(self) -> dict[str, str] | None:
        """Explicit S3 options for delta-rs (ADR 0007 section 2). Never logged: it holds the secret."""
        if self.is_local:
            return None
        assert self.endpoint_url and self.access_key_id and self.secret_access_key  # guaranteed by load_config
        # Path-style addressing is object_store's default; a virtual-hosted option would break MinIO (ADR 0007 s. 2).
        return {
            "AWS_ENDPOINT_URL": self.endpoint_url,
            "AWS_REGION": self.region,
            "AWS_ALLOW_HTTP": "true" if self.allow_http else "false",
            "AWS_ACCESS_KEY_ID": self.access_key_id,
            "AWS_SECRET_ACCESS_KEY": self.secret_access_key,
        }

    def cache_key(self) -> str:
        """Identity of the shared cache: every non-secret value that changes what is read or computed."""
        return "|".join(
            str(v)
            for v in (self.gold_uri, self.endpoint_url, self.region, self.allow_http, self.access_key_id,
                      self.refresh_sec, self.flow_minutes, self.gold_interval_sec)
        )

    def start_line(self) -> str:
        """V6 start-up line. Contains no credential (the key ID is allowed but not needed, so it is left out)."""
        return (
            f"dashboard start lake={self.gold_uri} refresh_sec={self.refresh_sec} "
            f"flow_minutes={self.flow_minutes} gold_interval_sec={self.gold_interval_sec}"
        )


def _get(env: Mapping[str, str], name: str) -> str | None:
    value = env.get(name)
    if value is None:
        return None
    value = value.strip()
    return value or None


def _int(env: Mapping[str, str], name: str, default: int, low: int, high: int | None = None) -> int:
    raw = _get(env, name)
    if raw is None:
        return default
    if not _INT_RE.match(raw):
        raise ConfigError(name, f"must be an integer, got {raw!r}")
    value = int(raw)
    if value < low or (high is not None and value > high):
        bound = f">= {low}" if high is None else f"between {low} and {high}"
        raise ConfigError(name, f"must be {bound}, got {value}")
    return value


def load_config(env: Mapping[str, str] | None = None) -> Config:
    import os

    env = os.environ if env is None else env
    bucket = _get(env, "S3_BUCKET") or "lake"
    if not _BUCKET_RE.match(bucket):
        raise ConfigError("S3_BUCKET", f"is not a valid bucket name: {bucket!r}")

    gold_uri = (_get(env, "DASHBOARD_GOLD_URI") or f"s3://{bucket}/gold").rstrip("/")
    if gold_uri.startswith("file://"):
        gold_uri = gold_uri[len("file://"):]
    if not (gold_uri.startswith("s3://") or gold_uri.startswith("/")):
        raise ConfigError("DASHBOARD_GOLD_URI", "must start with s3:// or be an absolute local path")
    if gold_uri.startswith("s3://") and len(gold_uri) <= len("s3://"):
        raise ConfigError("DASHBOARD_GOLD_URI", "has no bucket")

    allow_raw = (_get(env, "AWS_ALLOW_HTTP") or "true").lower()
    if allow_raw not in ("true", "false"):
        raise ConfigError("AWS_ALLOW_HTTP", f"must be true or false, got {allow_raw!r}")

    endpoint = _get(env, "AWS_ENDPOINT_URL")
    key_id = _get(env, "AWS_ACCESS_KEY_ID")
    secret = _get(env, "AWS_SECRET_ACCESS_KEY")
    if gold_uri.startswith("s3://"):
        if endpoint is None:
            raise ConfigError("AWS_ENDPOINT_URL", "is required for an s3:// lake")
        if not re.match(r"^https?://[^\s/]+", endpoint):
            raise ConfigError("AWS_ENDPOINT_URL", "must be an http:// or https:// URL")
        if key_id is None:
            raise ConfigError("AWS_ACCESS_KEY_ID", "is required for an s3:// lake (DASHBOARD_S3_ACCESS_KEY in .env)")
        if secret is None:
            # The value is never echoed: only the variable name.
            raise ConfigError("AWS_SECRET_ACCESS_KEY", "is required for an s3:// lake (DASHBOARD_S3_SECRET_KEY in .env)")

    log_level = (_get(env, "DASHBOARD_LOG_LEVEL") or "INFO").upper()
    if log_level not in LOG_LEVELS:
        raise ConfigError("DASHBOARD_LOG_LEVEL", f"must be one of {'|'.join(LOG_LEVELS)}, got {log_level!r}")

    return Config(
        bucket=bucket,
        gold_uri=gold_uri,
        endpoint_url=endpoint,
        region=_get(env, "AWS_REGION") or "us-east-1",
        allow_http=allow_raw == "true",
        access_key_id=key_id,
        secret_access_key=secret,
        refresh_sec=_int(env, "DASHBOARD_REFRESH_SEC", REFRESH_DEFAULT, REFRESH_MIN),
        flow_minutes=_int(env, "DASHBOARD_FLOW_MINUTES", FLOW_MINUTES_DEFAULT, FLOW_MINUTES_MIN, FLOW_MINUTES_MAX),
        gold_interval_sec=_int(env, "GOLD_INTERVAL_SEC", GOLD_INTERVAL_DEFAULT, GOLD_INTERVAL_MIN),
        log_level=log_level,
    )


def load_config_or_exit() -> Config:
    """For one-shot entry points: N7 says an invalid value is exit 2 naming the variable, never a traceback."""
    try:
        return load_config()
    except ConfigError as exc:
        print(f"dashboard config error: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(2) from None


class _UtcFormatter(logging.Formatter):
    """`<ISO time> <LEVEL> <message>` in UTC, the same layout as the consumer's log lines."""

    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:  # noqa: N802 (stdlib name)
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z"


def setup_logging(level: str = "INFO") -> logging.Logger:
    """Configure only the `dashboard` logger (ADR 0007 s. 4); Streamlit's own logger is set in config.toml.

    Idempotent because Streamlit re-executes the page script on every rerun: adding a handler each time would
    print every line N times.
    """
    logger = logging.getLogger(LOGGER_NAME)
    if not any(getattr(h, "_dashboard_handler", False) for h in logger.handlers):
        handler: Any = logging.StreamHandler(sys.stderr)
        handler.setFormatter(_UtcFormatter("%(asctime)s %(levelname)s %(message)s"))
        handler._dashboard_handler = True
        logger.addHandler(handler)
    logger.setLevel(level)
    # Streamlit configures the root logger; propagating would print each line twice in a different format.
    logger.propagate = False
    return logger
