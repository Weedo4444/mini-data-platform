"""Configuration: parsed once from environment variables into a frozen dataclass.

Variable names and defaults follow the env table in docs/specs/task-1.md (block 2) and ADR 0001 section 1.
An empty string counts as "not set": compose passes optional overrides as `${SIM_INTERVAL_SEC:-}`, and an
empty value must then fall back to the mode default instead of failing validation.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Mapping

# Mode defaults (decision D5): (interval seconds, purge age seconds).
MODE_DEFAULTS: dict[str, tuple[float, float]] = {
    "normal": (1.0, 300.0),
    "demo": (0.2, 60.0),
}


class ConfigError(ValueError):
    """Invalid or missing configuration. The message always names the variable."""


@dataclass(frozen=True)
class Config:
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_pass: str
    data_dir: str
    reset_data: bool
    mode: str
    interval_sec: float
    max_events: int
    purge_after_sec: float
    seed: int | None

    def summary(self) -> str:
        """One-line effective configuration for the startup log. Never includes the password."""
        return (
            f"config: mode={self.mode} interval={self.interval_sec}s "
            f"purge_after={_fmt_seconds(self.purge_after_sec)}s max_events={self.max_events} "
            f"reset_data={str(self.reset_data).lower()} seed={self.seed} "
            f"db={self.pg_user}@{self.pg_host}:{self.pg_port}/{self.pg_db} data_dir={self.data_dir}"
        )


def _fmt_seconds(value: float) -> str:
    # 300.0 -> "300", 1.5 -> "1.5": the spec's config line shows purge_after=60s.
    return f"{value:g}"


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


def _parse_int(name: str, raw: str, minimum: int | None = None, maximum: int | None = None) -> int:
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from None
    if minimum is not None and value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    if maximum is not None and value > maximum:
        raise ConfigError(f"{name} must be <= {maximum}, got {value}")
    return value


def _parse_float(name: str, raw: str, *, strictly_positive: bool) -> float:
    try:
        value = float(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from None
    if not math.isfinite(value):
        raise ConfigError(f"{name} must be a finite number, got {raw!r}")
    if strictly_positive and value <= 0:
        raise ConfigError(f"{name} must be > 0, got {raw!r}")
    if not strictly_positive and value < 0:
        raise ConfigError(f"{name} must be >= 0, got {raw!r}")
    return value


def _parse_bool(name: str, raw: str) -> bool:
    lowered = raw.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    raise ConfigError(f"{name} must be 'true' or 'false', got {raw!r}")


def load_config(env: Mapping[str, str]) -> Config:
    """Validate the environment and return the effective configuration (fail fast with ConfigError)."""
    mode_raw = _get(env, "SIM_MODE") or "normal"
    mode = mode_raw.lower()
    if mode not in MODE_DEFAULTS:
        allowed = ", ".join(sorted(MODE_DEFAULTS))
        raise ConfigError(f"SIM_MODE must be one of: {allowed}; got {mode_raw!r}")
    default_interval, default_purge = MODE_DEFAULTS[mode]

    interval_raw = _get(env, "SIM_INTERVAL_SEC")
    interval = (
        _parse_float("SIM_INTERVAL_SEC", interval_raw, strictly_positive=True)
        if interval_raw is not None
        else default_interval
    )
    purge_raw = _get(env, "SIM_PURGE_AFTER_SEC")
    purge_after = (
        _parse_float("SIM_PURGE_AFTER_SEC", purge_raw, strictly_positive=False)
        if purge_raw is not None
        else default_purge
    )
    max_events_raw = _get(env, "SIM_MAX_EVENTS")
    max_events = _parse_int("SIM_MAX_EVENTS", max_events_raw, minimum=0) if max_events_raw is not None else 0

    seed_raw = _get(env, "SIM_SEED")
    seed = _parse_int("SIM_SEED", seed_raw) if seed_raw is not None else None

    reset_raw = _get(env, "RESET_DATA")
    reset_data = _parse_bool("RESET_DATA", reset_raw) if reset_raw is not None else False

    port_raw = _get(env, "POSTGRES_PORT")
    port = _parse_int("POSTGRES_PORT", port_raw, minimum=1, maximum=65535) if port_raw is not None else 5432

    return Config(
        pg_host=_get(env, "POSTGRES_HOST") or "postgres",
        pg_port=port,
        pg_db=_get(env, "POSTGRES_DB") or "shop",
        pg_user=_required(env, "POSTGRES_USER"),
        pg_pass=_required_raw(env, "POSTGRES_PASSWORD"),
        data_dir=_get(env, "DATA_DIR") or "/data",
        reset_data=reset_data,
        mode=mode,
        interval_sec=interval,
        max_events=max_events,
        purge_after_sec=purge_after,
        seed=seed,
    )


def _required_raw(env: Mapping[str, str], name: str) -> str:
    # Secrets are used verbatim (leading/trailing spaces could be part of them); only "unset/empty" is an error.
    raw = env.get(name)
    if raw is None or raw == "":
        raise ConfigError(f"{name} is required but not set")
    return raw
