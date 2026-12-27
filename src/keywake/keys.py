"""Deterministic logical-key encoders.

Every encoder maps a logical key value to either ``bytes`` or ``None`` (a
null Kafka key). The supported encodings cover the common ways the same
business key ends up with different serialized bytes across producers:

* ``utf8``             - ``str.encode("utf-8")``
* ``bytes``            - raw bytes supplied as hex
* ``empty``            - constant encoder: always a zero-length non-null key (``b""``)
* ``null``             - constant encoder: always a null key (``None``)
* ``int32_be`` / ``int32_le`` / ``int64_be`` / ``int64_le`` - fixed-width signed ints
* ``uint32_be`` / ``uint64_be`` - fixed-width unsigned ints
* ``avro``             - Confluent wire format (0x00 + schema ID + Avro binary)
                         resolved against an explicit local schema registry
"""

from __future__ import annotations

import json
import struct
from typing import Any

from .avro import AvroError, encode_confluent_avro, parse_schema


class KeywakeError(ValueError):
    """User-facing configuration or encoding error."""


_FIXED_INT_FORMATS = {
    "int32_be": (">i", -(2**31), 2**31 - 1),
    "int32_le": ("<i", -(2**31), 2**31 - 1),
    "int64_be": (">q", -(2**63), 2**63 - 1),
    "int64_le": ("<q", -(2**63), 2**63 - 1),
    "uint32_be": (">I", 0, 2**32 - 1),
    "uint64_be": (">Q", 0, 2**64 - 1),
}

ENCODINGS = ("utf8", "bytes", "empty", "null", "avro", *_FIXED_INT_FORMATS)


def _int_value(value: Any, encoding: str) -> int:
    if isinstance(value, bool):
        raise KeywakeError(f"{encoding}: boolean is not an integer key value")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value, 10)
        except ValueError as exc:
            raise KeywakeError(f"{encoding}: invalid integer {value!r}") from exc
    raise KeywakeError(f"{encoding}: expected integer or decimal string, got {value!r}")


def normalize_schemas(schemas: dict[str, Any] | None) -> dict[int, dict[str, Any]]:
    """Normalize a local schema registry mapping ``{id: schema}`` to int keys."""
    out: dict[int, dict[str, Any]] = {}
    for raw_id, schema in (schemas or {}).items():
        try:
            sid = int(raw_id, 10) if isinstance(raw_id, str) else int(raw_id)
        except (TypeError, ValueError) as exc:
            raise KeywakeError(f"local schema ID must be an integer, got {raw_id!r}") from exc
        if isinstance(raw_id, bool) or sid < 0 or sid > 0x7FFFFFFF:
            raise KeywakeError(f"local schema ID out of range: {raw_id!r}")
        if sid in out:
            raise KeywakeError(f"duplicate local schema ID: {sid}")
        try:
            out[sid] = parse_schema(schema)
        except AvroError as exc:
            raise KeywakeError(f"schema {sid}: {exc}") from exc
    return out


def encode_key(
    encoder: dict[str, Any],
    value: Any,
    schemas: dict[int, dict[str, Any]] | None = None,
) -> bytes | None:
    """Encode one logical key. Returns ``None`` for a null key."""
    if not isinstance(encoder, dict) or "encoding" not in encoder:
        raise KeywakeError("encoder must be an object with an 'encoding' field")
    encoding = encoder["encoding"]
    registry = schemas if schemas is not None else normalize_schemas(encoder.get("schemas"))

    if encoding == "utf8":
        if not isinstance(value, str):
            raise KeywakeError(f"utf8 key value must be a string, got {value!r}")
        return value.encode("utf-8")

    if encoding == "bytes":
        if isinstance(value, (bytes, bytearray)):
            return bytes(value)
        if not isinstance(value, str):
            raise KeywakeError(f"bytes key value must be a hex string, got {value!r}")
        text = value[2:] if value.startswith("0x") else value
        try:
            return bytes.fromhex(text)
        except ValueError as exc:
            raise KeywakeError(f"bytes key value is not valid hex: {value!r}") from exc

    # ``empty`` and ``null`` are constant encoders: they emit the same serialized
    # key regardless of the logical value. This models a producer/serializer that
    # drops key content (for example always emitting a null key for deletes).
    if encoding == "empty":
        return b""

    if encoding == "null":
        return None

    if encoding in _FIXED_INT_FORMATS:
        fmt, lo, hi = _FIXED_INT_FORMATS[encoding]
        number = _int_value(value, encoding)
        if not lo <= number <= hi:
            raise KeywakeError(f"{encoding}: value {number} outside [{lo}, {hi}]")
        return struct.pack(fmt, number)

    if encoding == "avro":
        schema_id = encoder.get("schema_id")
        if isinstance(schema_id, bool) or not isinstance(schema_id, int):
            raise KeywakeError("avro encoder requires an integer 'schema_id'")
        if schema_id not in registry:
            raise KeywakeError(
                f"avro encoder references local schema ID {schema_id}, which is not in 'schemas'"
            )
        try:
            return encode_confluent_avro(schema_id, registry[schema_id], value)
        except AvroError as exc:
            raise KeywakeError(f"avro encoding failed: {exc}") from exc

    raise KeywakeError(f"unknown encoding {encoding!r}; expected one of {', '.join(ENCODINGS)}")


def encoder_description(encoder: dict[str, Any]) -> str:
    """Short human-readable label for reports."""
    encoding = encoder.get("encoding", "?")
    if encoding == "avro":
        return f"avro(schema_id={encoder.get('schema_id')})"
    return str(encoding)


def default_key_id(value: Any) -> str:
    """Stable identifier for a logical key when the fixture omits ``id``."""
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def preview_value(value: Any, limit: int = 80) -> str:
    """Compact single-line rendering of a logical key value for tables."""
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True, ensure_ascii=False)
    return text if len(text) <= limit else text[: limit - 1] + "…"
