"""Configuration: parsed once from environment variables into a frozen dataclass (spec F12, ADR 0003 section 4).

An empty string counts as "not set" (same rule as the simulator): compose passes optional overrides as
`${CONSUMER_OUTPUT:-}`, and an empty value must fall back to the code default instead of failing validation.
There are no secrets in this configuration, so the whole effective config may be logged.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Mapping

DEFAULT_TOPIC_PATTERN = r"^shop\.public\..+"
DEFAULT_GROUP_ID = "shop-cdc-printer"
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")

# host:port with a numeric port; bracketed IPv6 literals are accepted as well.
_BOOTSTRAP_ITEM = re.compile(r"^(\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._-]+):[0-9]{1,5}$")
_SR_URL = re.compile(r"^https?://[^/\s]+(/\S*)?$")


class ConfigError(ValueError):
    """Invalid or missing configuration. The message always names the variable (exit code 2)."""


@dataclass(frozen=True)
class Config:
    bootstrap_servers: str
    schema_registry_url: str
    topic_pattern: str
    group_id: str
    auto_offset_reset: str
    from_beginning: bool
    exit_at_end: bool
    max_messages: int
    max_seconds: int
    output: str
    on_error: str
    mask_pii: bool
    log_level: str

    @property
    def mode(self) -> str:
        return "on-demand" if self.from_beginning else "group"

    @property
    def effective_group_id(self) -> str:
        # confluent-kafka refuses to create a consumer without group.id even for assign() (ADR 0003 O4). The
        # on-demand placeholder differs from the service group, so even a coding mistake cannot move its offsets.
        return f"{self.group_id}.adhoc" if self.from_beginning else self.group_id

    def summary(self) -> str:
        return (
            f"config: bootstrap={self.bootstrap_servers} schema_registry={self.schema_registry_url} "
            f"pattern={self.topic_pattern} group={self.effective_group_id} mode={self.mode} "
            f"auto_offset_reset={self.auto_offset_reset} exit_at_end={_b(self.exit_at_end)} "
            f"max_messages={self.max_messages} max_seconds={self.max_seconds} output={self.output} "
            f"on_error={self.on_error} mask_pii={_b(self.mask_pii)} log_level={self.log_level}"
        )


def _b(value: bool) -> str:
    return "true" if value else "false"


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


def _parse_bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = _get(env, name)
    if raw is None:
        return default
    lowered = raw.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    raise ConfigError(f"{name} must be 'true' or 'false', got {raw!r}")


def _parse_non_negative_int(env: Mapping[str, str], name: str) -> int:
    raw = _get(env, name)
    if raw is None:
        return 0
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be an integer >= 0, got {raw!r}") from None
    if value < 0:
        raise ConfigError(f"{name} must be an integer >= 0, got {raw!r}")
    return value


def _parse_choice(env: Mapping[str, str], name: str, default: str, choices: tuple[str, ...]) -> str:
    raw = _get(env, name)
    if raw is None:
        return default
    value = raw.lower()
    if value not in choices:
        raise ConfigError(f"{name} must be one of {'|'.join(choices)}, got {raw!r}")
    return value


def load_config(env: Mapping[str, str]) -> Config:
    """Validate the environment and return the effective configuration (fail fast with ConfigError)."""
    bootstrap = _required(env, "KAFKA_BOOTSTRAP_SERVERS")
    items = [item.strip() for item in bootstrap.split(",")]
    if not all(_BOOTSTRAP_ITEM.match(item) for item in items):
        raise ConfigError(f"KAFKA_BOOTSTRAP_SERVERS must be host:port[,host:port], got {bootstrap!r}")

    sr_url = _required(env, "SCHEMA_REGISTRY_URL")
    if not _SR_URL.match(sr_url):
        raise ConfigError(f"SCHEMA_REGISTRY_URL must be an http(s)://host:port URL, got {sr_url!r}")
    sr_url = sr_url.rstrip("/")

    pattern = _get(env, "CONSUMER_TOPIC_PATTERN") or DEFAULT_TOPIC_PATTERN
    # librdkafka only treats a subscription as a regex when it starts with '^'; anything else would silently
    # subscribe to a literal topic name and print nothing.
    if not pattern.startswith("^"):
        raise ConfigError(f"CONSUMER_TOPIC_PATTERN must start with '^' (librdkafka regex rule), got {pattern!r}")
    try:
        re.compile(pattern)
    except re.error as exc:
        raise ConfigError(f"CONSUMER_TOPIC_PATTERN is not a valid regex ({exc}): {pattern!r}") from None

    log_level = (_get(env, "LOG_LEVEL") or "INFO").upper()
    if log_level not in LOG_LEVELS:
        raise ConfigError(f"LOG_LEVEL must be one of {'|'.join(LOG_LEVELS)}, got {env.get('LOG_LEVEL')!r}")

    return Config(
        bootstrap_servers=",".join(items),
        schema_registry_url=sr_url,
        topic_pattern=pattern,
        group_id=_get(env, "CONSUMER_GROUP_ID") or DEFAULT_GROUP_ID,
        auto_offset_reset=_parse_choice(env, "CONSUMER_AUTO_OFFSET_RESET", "earliest", ("earliest", "latest")),
        from_beginning=_parse_bool(env, "CONSUMER_FROM_BEGINNING", False),
        exit_at_end=_parse_bool(env, "CONSUMER_EXIT_AT_END", False),
        max_messages=_parse_non_negative_int(env, "CONSUMER_MAX_MESSAGES"),
        max_seconds=_parse_non_negative_int(env, "CONSUMER_MAX_SECONDS"),
        output=_parse_choice(env, "CONSUMER_OUTPUT", "pretty", ("pretty", "json")),
        on_error=_parse_choice(env, "CONSUMER_ON_ERROR", "skip", ("skip", "fail")),
        mask_pii=_parse_bool(env, "CONSUMER_MASK_PII", False),
        log_level=log_level,
    )
