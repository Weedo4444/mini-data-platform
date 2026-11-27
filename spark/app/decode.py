"""Confluent wire format + AVRO decoding inside the streaming plan (spec F3/F4, ADR 0004 section 3, O4.1).

Every message is decoded with ITS OWN writer schema (looked up by the id in bytes 1-4) and resolved by Avro to ONE
target (reader) schema per table, the latest registered version at query start: fields missing in an older writer
become null (E8 "add a nullable column"). The id set is fixed when the plan is built; an id that shows up later is
handled in the batch handler (fail fast or quarantine, see job.py).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

from .registry import SchemaVersion

ENVELOPE_FIELDS = ("before", "after", "source", "op")


class StartupError(Exception):
    """The registered schemas cannot be used to build a plan (exit 1 with a clear message)."""


def is_envelope(schema: Any) -> bool:
    """Task 3 K4.1: a Debezium envelope is a record with at least the fields before, after, source and op."""
    if not isinstance(schema, dict) or schema.get("type") != "record":
        return False
    names = {f.get("name") for f in schema.get("fields", []) if isinstance(f, dict)}
    return all(name in names for name in ENVELOPE_FIELDS)


@dataclass(frozen=True)
class DecodePlan:
    """What the driver learned from Schema Registry at start for one topic."""

    topic: str
    subject: str
    target: SchemaVersion
    writers: tuple[SchemaVersion, ...]  # envelope writer schemas: one decode branch each
    non_envelope_ids: frozenset[int] = field(default_factory=frozenset)

    @property
    def known_ids(self) -> frozenset[int]:
        return frozenset(w.schema_id for w in self.writers) | self.non_envelope_ids


def make_plan(topic: str, versions: Sequence[SchemaVersion]) -> DecodePlan:
    if not versions:
        raise StartupError(f"no schema versions for {topic}-value")
    ordered = sorted(versions, key=lambda v: v.version)
    target = ordered[-1]
    if not is_envelope(target.parsed):
        raise StartupError(
            f"latest schema of {topic}-value (version {target.version}, id {target.schema_id}) is not a Debezium "
            "envelope; cannot build the target schema"
        )
    writers: dict[int, SchemaVersion] = {}
    non_env: set[int] = set()
    for v in ordered:
        # Classified when the plan is built, so Avro schema resolution never runs against a non-envelope (S7 step 5).
        if is_envelope(v.parsed):
            writers[v.schema_id] = v
        else:
            non_env.add(v.schema_id)
    non_env -= set(writers)
    return DecodePlan(topic, f"{topic}-value", target, tuple(writers.values()), frozenset(non_env))


# ---- header parse (S3 C15/C16, S6, S7 steps 1-2) --------------------------------------------------------------------
def _byte0(col: Column) -> Column:
    return F.conv(F.hex(F.substring(col, 1, 1)), 16, 10).cast("int")


def _schema_id(col: Column) -> Column:
    # Bytes 2-5 big-endian unsigned. conv() handles the unsigned value; ids are < 2^31 in Schema Registry.
    return F.conv(F.hex(F.substring(col, 2, 4)), 16, 10).cast("int")


def header_columns(value: Column, key: Column) -> dict[str, Column]:
    """Header-derived columns. A bad key is never a quarantine reason: its id is just null (C15)."""
    value_ok = (F.length(value) >= 5) & (_byte0(value) == 0)
    key_ok = key.isNotNull() & (F.length(key) >= 5) & (_byte0(key) == 0)
    return {
        "_value_len": F.length(value),
        "_magic": _byte0(value),
        "kafka_value_schema_id": F.when(value_ok, _schema_id(value)),
        "kafka_key_schema_id": F.when(key_ok, _schema_id(key)),
        "_payload": F.when(value_ok, value.substr(F.lit(6), F.length(value) - 5)),
    }


def decode_column(plan: DecodePlan, payload: Column, schema_id: Column) -> Column:
    """`coalesce(when(id = k, from_avro(payload, writer_k, PERMISSIVE, avroSchema=target)), ...)`.

    PERMISSIVE: one corrupt payload must not fail the query and crash-loop the job (FAILFAST is the default). In
    3.5.9 a corrupt payload yields an all-null struct, not NULL (ADR P1), so callers test `env.op IS NULL`.
    """
    options = {"mode": "PERMISSIVE", "avroSchema": plan.target.schema_json}
    branches = [
        F.when(schema_id == F.lit(w.schema_id), from_avro(payload, w.schema_json, options)) for w in plan.writers
    ]
    return branches[0] if len(branches) == 1 else F.coalesce(*branches)
