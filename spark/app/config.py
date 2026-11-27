"""Configuration from environment variables only (spec F13, ADR 0004 section 8).

An empty string counts as "not set" (same rule as the simulator and the consumer): compose passes optional overrides
as `${SPARK_X:-}`, and an empty value must fall back to the code default instead of failing validation.
`LAKE_ROOT` and `CHECKPOINT_ROOT` are required on purpose: AC16 forbids a path default in job code.
No secrets in Task 4, so the whole effective configuration may be logged.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Mapping

from .typemap import TYPE_MAP

DEFAULT_TOPICS = ("shop.public.customers", "shop.public.products", "shop.public.orders")
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")
TRIGGERS = ("processingTime", "availableNow")

_BOOTSTRAP_ITEM = re.compile(r"^(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._-]+):[0-9]{1,5}$")
_SR_URL = re.compile(r"^https?://[^/\s]+(/\S*)?$")
_TOPIC = re.compile(r"^[A-Za-z0-9._-]+$")
# Spark interval strings such as "1 minute", "2 minutes", "30 seconds"; Spark validates the details itself.
_INTERVAL = re.compile(r"^[0-9]+ +(second|minute|hour)s?$")


class ConfigError(ValueError):
    """Missing or invalid configuration. The message always names the variable (exit code 2, AC16)."""


@dataclass(frozen=True)
class Config:
    bootstrap_servers: str
    schema_registry_url: str
    lake_root: str
    checkpoint_root: str
    topics: tuple[str, ...]
    output_format: str
    trigger: str
    trigger_interval_sec: int
    starting_offsets: str
    max_offsets_per_trigger: int
    window: str
    watermark: str
    console_rows: int
    master: str
    log_level: str

    @property
    def available_now(self) -> bool:
        return self.trigger == "availableNow"

    def summary(self, spark_version: str) -> str:
        # S10 start-up line (binding wording; the ACs grep it).
        return (
            f"start spark={spark_version} topics={','.join(self.topics)} lake_root={self.lake_root} "
            f"checkpoint_root={self.checkpoint_root} format={self.output_format} trigger={self.trigger_desc} "
            f"starting_offsets={self.starting_offsets}"
        )

    @property
    def trigger_desc(self) -> str:
        return "availableNow" if self.available_now else f"processingTime:{self.trigger_interval_sec}s"


def table_of(topic: str) -> str:
    """Table name = last segment of the topic (S1; no routing SMT, so it equals the PG table name)."""
    return topic.rsplit(".", 1)[-1]


def _get(env: Mapping[str, str], name: str) -> str | None:
    raw = env.get(name)
    if raw is None:
        return None
    raw = raw.strip()
    return raw if raw != "" else None


def _required(env: Mapping[str, str], name: str) -> str:
    value = _get(env, name)
    if value is None:
        raise ConfigError(f"{name} is required but not set")
    return value


def _int(env: Mapping[str, str], name: str, default: int, minimum: int) -> int:
    raw = _get(env, name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be an integer >= {minimum}, got {raw!r}") from None
    if value < minimum:
        raise ConfigError(f"{name} must be an integer >= {minimum}, got {raw!r}")
    return value


def _choice(env: Mapping[str, str], name: str, default: str, choices: tuple[str, ...]) -> str:
    raw = _get(env, name)
    if raw is None:
        return default
    for choice in choices:
        if raw.lower() == choice.lower():
            return choice
    raise ConfigError(f"{name} must be one of {'|'.join(choices)}, got {raw!r}")


def _interval(env: Mapping[str, str], name: str, default: str) -> str:
    raw = _get(env, name)
    if raw is None:
        return default
    if not _INTERVAL.match(raw):
        raise ConfigError(f"{name} must be a Spark interval like '1 minute' or '30 seconds', got {raw!r}")
    return raw


def _root(env: Mapping[str, str], name: str) -> str:
    value = _required(env, name).rstrip("/")
    if value == "" or any(ch.isspace() for ch in value):
        raise ConfigError(f"{name} must be a path or URI without spaces, got {env.get(name)!r}")
    return value


def load_config(env: Mapping[str, str]) -> Config:
    """Validate the environment and return the effective configuration (raises ConfigError)."""
    bootstrap = _required(env, "KAFKA_BOOTSTRAP_SERVERS")
    items = [item.strip() for item in bootstrap.split(",")]
    if not all(_BOOTSTRAP_ITEM.match(item) for item in items):
        raise ConfigError(f"KAFKA_BOOTSTRAP_SERVERS must be host:port[,host:port], got {bootstrap!r}")

    sr_url = _required(env, "SCHEMA_REGISTRY_URL")
    if not _SR_URL.match(sr_url):
        raise ConfigError(f"SCHEMA_REGISTRY_URL must be an http(s)://host:port URL, got {sr_url!r}")

    lake_root = _root(env, "LAKE_ROOT")
    checkpoint_root = _root(env, "CHECKPOINT_ROOT")

    raw_topics = _get(env, "SPARK_TOPICS")
    topics = tuple(t.strip() for t in raw_topics.split(",") if t.strip()) if raw_topics else DEFAULT_TOPICS
    if not topics:
        raise ConfigError("SPARK_TOPICS must list at least one topic")
    for topic in topics:
        if not _TOPIC.match(topic):
            raise ConfigError(f"SPARK_TOPICS contains an invalid topic name {topic!r}")
        if table_of(topic) not in TYPE_MAP:
            # The S5 type map is the only source of decimal scales and NOT NULL columns; an unknown table could
            # not be typed or validated, so it is refused up front instead of producing untyped output.
            raise ConfigError(
                f"SPARK_TOPICS: table {table_of(topic)!r} of topic {topic!r} has no type map entry "
                f"(known: {','.join(sorted(TYPE_MAP))})"
            )
    tables = [table_of(t) for t in topics]
    if len(set(tables)) != len(tables):
        raise ConfigError(f"SPARK_TOPICS: last topic segments must be unique, got {','.join(topics)}")

    log_level = (_get(env, "SPARK_LOG_LEVEL") or "INFO").upper()
    if log_level not in LOG_LEVELS:
        raise ConfigError(f"SPARK_LOG_LEVEL must be one of {'|'.join(LOG_LEVELS)}, got {env.get('SPARK_LOG_LEVEL')!r}")

    return Config(
        bootstrap_servers=",".join(items),
        schema_registry_url=sr_url.rstrip("/"),
        lake_root=lake_root,
        checkpoint_root=checkpoint_root,
        topics=topics,
        output_format=_choice(env, "SPARK_OUTPUT_FORMAT", "parquet", ("parquet",)),
        trigger=_choice(env, "SPARK_TRIGGER", "processingTime", TRIGGERS),
        trigger_interval_sec=_int(env, "SPARK_TRIGGER_INTERVAL_SEC", 10, 1),
        starting_offsets=_choice(env, "SPARK_STARTING_OFFSETS", "earliest", ("earliest", "latest")),
        max_offsets_per_trigger=_int(env, "SPARK_MAX_OFFSETS_PER_TRIGGER", 20000, 1),
        window=_interval(env, "SPARK_WINDOW", "1 minute"),
        watermark=_interval(env, "SPARK_WATERMARK", "2 minutes"),
        console_rows=_int(env, "SPARK_CONSOLE_ROWS", 5, 0),
        master=_get(env, "SPARK_MASTER") or "local[2]",
        log_level=log_level,
    )
