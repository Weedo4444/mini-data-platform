"""Confluent wire format header (ADR 0003 section 2, KA1).

Every Confluent-serialized key/value is: byte 0 = magic 0, bytes 1-4 = schema id (unsigned, big-endian), then the
AVRO binary body. We parse it ourselves instead of using confluent-kafka's AvroDeserializer because the output must
show the schema id (K3 #7/#10) and must tell "not AVRO" apart from "Schema Registry down" (F8).
"""

from __future__ import annotations

import struct

HEADER = struct.Struct(">BI")  # unsigned magic byte + unsigned 32-bit big-endian schema id
MAGIC = 0


class DecodeError(Exception):
    """A key/value that cannot be decoded. `reason` is the binding K7 wording printed in the stderr line."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def parse_header(data: bytes) -> tuple[int, bytes]:
    """Return (schema_id, avro_payload) or raise DecodeError with the K7 reason."""
    if len(data) < HEADER.size:
        raise DecodeError(f"message too short ({len(data)} bytes)")
    magic, schema_id = HEADER.unpack_from(data)
    if magic != MAGIC:
        raise DecodeError(f"magic byte {magic} != 0")
    return schema_id, data[HEADER.size :]
