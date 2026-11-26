"""One Kafka message -> one output record or one decode error (K1, K3, K4, K7).

Kept free of Kafka client calls (it only reads the message accessors), so the whole mapping is unit-tested offline
with fake messages and a fake Schema Registry (AC17).
"""

from __future__ import annotations

import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Protocol

from .decode import decode_avro, is_debezium_envelope
from .registry import SchemaRegistryClient
from .render import Masker, raw_bytes, render_headers, to_json_line, to_jsonable, to_pretty_line
from .wire import DecodeError, parse_header

log = logging.getLogger("consumer")

# K3 fields 12-19 in output order. Writer order is before, after, source, transaction, op, ts_ms, ts_us, ts_ns.
ENVELOPE_ORDER = ("op", "before", "after", "source", "ts_ms", "ts_us", "ts_ns", "transaction")
OPTIONAL_ENVELOPE = frozenset({"ts_us", "ts_ns"})  # omitted (not null) when the writer schema lacks them


class KafkaMessage(Protocol):
    def topic(self) -> str | None: ...
    def partition(self) -> int | None: ...
    def offset(self) -> int | None: ...
    def key(self) -> bytes | None: ...
    def value(self) -> bytes | None: ...
    def timestamp(self) -> tuple[int, int]: ...
    def headers(self) -> list[tuple[str, bytes | None]] | None: ...


@dataclass
class Stats:
    consumed: int = 0
    printed: int = 0
    errors: int = 0
    tombstones: int = 0
    key_warnings: int = 0
    per_topic: Counter[str] = field(default_factory=Counter)

    def summary(self) -> str:
        topics = ",".join(f"{t}:{n}" for t, n in sorted(self.per_topic.items())) or "-"
        return (
            f"summary consumed={self.consumed} printed={self.printed} errors={self.errors} "
            f"tombstones={self.tombstones} key_warnings={self.key_warnings} per_topic={topics}"
        )


@dataclass
class Outcome:
    """Either `line` (print it, then store the offset) or `error` (already logged; skip or fail)."""

    line: str | None = None
    error: str | None = None
    tombstone: bool = False


class MessageProcessor:
    def __init__(self, registry: SchemaRegistryClient, output: str, mask_pii: bool) -> None:
        self._registry = registry
        self._json = output == "json"
        self._masker = Masker() if mask_pii else None
        self._envelope_by_id: dict[int, bool] = {}
        self._last_value_id: dict[str, int] = {}
        self._last_key_id: dict[str, int] = {}
        self.stats = Stats()

    def process(self, msg: KafkaMessage) -> Outcome:
        """Decode and render one message. Raises registry.StopRequested if a stop arrives during an SR outage."""
        topic, partition, offset = msg.topic() or "", msg.partition(), msg.offset()
        coords = f"topic={topic} partition={partition} offset={offset}"

        # Value first: if it cannot be decoded there is no record at all, so a key warning would be noise.
        raw_value = msg.value()
        value_id: int | None = None
        decoded: Any = None
        is_envelope = False
        if raw_value is not None:
            try:
                value_id, payload = parse_header(raw_value)
                schema = self._registry.get_schema(value_id)
                decoded = decode_avro(payload, schema)
            except DecodeError as exc:
                log.error("decode error %s part=value reason=%s", coords, exc.reason)
                return Outcome(error=exc.reason)
            is_envelope = self._is_envelope(value_id, schema) and isinstance(decoded, dict)

        key_format, key_id, key = self._decode_key(msg.key(), coords)

        record: dict[str, Any] = {
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "kafka_ts_ms": msg.timestamp()[1],
            "headers": render_headers(msg.headers()),
            "key_format": key_format,
            "key_schema_id": key_id,
            "key": key,
            "value_format": None if raw_value is None else ("debezium" if is_envelope else "avro"),
            "value_schema_id": value_id,
            "tombstone": raw_value is None,
        }
        if raw_value is None:
            pass
        elif is_envelope:
            self._add_envelope(record, decoded)
        else:
            value = to_jsonable(decoded)
            record["value"] = self._masker.mask_row(value) if self._masker else value

        self._track_schema_ids(topic, key_id, value_id)
        record["consumed_ts_ms"] = time.time_ns() // 1_000_000
        line = to_json_line(record) if self._json else to_pretty_line(record)
        return Outcome(line=line, tombstone=raw_value is None)

    def _is_envelope(self, schema_id: int, schema: Any) -> bool:
        cached = self._envelope_by_id.get(schema_id)
        if cached is None:
            cached = self._envelope_by_id[schema_id] = is_debezium_envelope(schema)
        return cached

    def _decode_key(self, raw_key: bytes | None, coords: str) -> tuple[str | None, int | None, Any]:
        if raw_key is None:
            return None, None, None
        try:
            key_id, payload = parse_header(raw_key)
            key = to_jsonable(decode_avro(payload, self._registry.get_schema(key_id)))
            return "avro", key_id, key
        except DecodeError as exc:
            # The value is still printable, so the record is kept with the raw key (F8).
            log.warning("decode error %s part=key reason=%s – key printed raw", coords, exc.reason)
            self.stats.key_warnings += 1
            text, fmt = raw_bytes(raw_key)
            return f"raw_{fmt}", None, text

    def _add_envelope(self, record: dict[str, Any], decoded: dict[str, Any]) -> None:
        envelope = to_jsonable(decoded)
        # K3 asymmetry on purpose: op/before/after/source/ts_ms/transaction are part of every Debezium envelope,
        # so a missing one is printed as null (consumers can rely on the key being there); ts_us/ts_ns were added
        # in later Debezium versions, so K3 omits them when the writer schema has no such field (K9: a record
        # shows exactly the fields of its writer schema).
        for name in ENVELOPE_ORDER:
            if name in OPTIONAL_ENVELOPE and name not in envelope:
                continue
            value = envelope.get(name)
            if self._masker and name in ("before", "after"):
                value = self._masker.mask_row(value)
            record[name] = value
        for name, value in envelope.items():  # K3 #20: future envelope fields, writer order, never dropped
            if name not in ENVELOPE_ORDER:
                record[name] = value

    def _track_schema_ids(self, topic: str, key_id: int | None, value_id: int | None) -> None:
        # K7: only a change against an id already seen in this process is logged; tombstones (value_id None) and
        # errors (never reach this point) do not update the last id.
        for part, new_id, last in (("value", value_id, self._last_value_id), ("key", key_id, self._last_key_id)):
            if new_id is None:
                continue
            old_id = last.get(topic)
            if old_id is not None and old_id != new_id:
                log.info("schema change on %s: %s schema id %d -> %d", topic, part, old_id, new_id)
            last[topic] = new_id
