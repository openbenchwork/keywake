"""Local Confluent-wire-format Avro key encoding with explicit local schema IDs.

No Schema Registry server is contacted. Callers supply a local mapping of
numeric schema IDs to Avro schemas (JSON), mirroring the IDs a registry would
assign. A key datum is encoded as::

    0x00 | uint32 big-endian schema ID | Avro binary datum

which is the Confluent Schema Registry serializer wire format for single
object keys. The encoder implements the Avro binary encoding for the core
Avro types (null, boolean, int, long, float, double, bytes, string, record,
enum, array, map, fixed, union). Unsupported or malformed schemas raise
``KeywakeError`` rather than guessing.
"""

from __future__ import annotations

import json
import struct
from typing import Any

MAGIC_BYTE = 0x00
PRIMITIVES = {"null", "boolean", "int", "long", "float", "double", "bytes", "string"}
NAMED_TYPES = {"record", "enum", "fixed"}


class AvroError(ValueError):
    """Raised for unsupported or invalid Avro schemas/data."""


def normalize_schema(schema: Any) -> dict[str, Any]:
    """Return a schema object with a ``type`` key; primitives may be given as strings."""
    if isinstance(schema, str):
        return {"type": schema}
    if isinstance(schema, list):
        return {"type": schema}
    if isinstance(schema, dict):
        if "type" not in schema:
            raise AvroError("schema object is missing 'type'")
        return schema
    raise AvroError(f"invalid Avro schema: {schema!r}")


def _long(value: int) -> bytes:
    """Avro zig-zag variable-length encoding of an int/long."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise AvroError(f"expected int, got {value!r}")
    if not -(2**63) <= value < 2**63:
        raise AvroError(f"integer out of 64-bit range: {value}")
    n = (value << 1) ^ (value >> 63)
    n &= (1 << 64) - 1
    out = bytearray()
    while n > 0x7F:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def _check_int32(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise AvroError(f"expected int, got {value!r}")
    if not -(2**31) <= value < 2**31:
        raise AvroError(f"int out of 32-bit range: {value}")
    return value


def _check_int64(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise AvroError(f"expected long, got {value!r}")
    if not -(2**63) <= value < 2**63:
        raise AvroError(f"long out of 64-bit range: {value}")
    return value


class _Encoder:
    def __init__(self, named: dict[str, dict[str, Any]] | None = None):
        self.named: dict[str, dict[str, Any]] = dict(named or {})

    def collect_named(self, schema: Any) -> None:
        schema = normalize_schema(schema)
        stype = schema["type"]
        if isinstance(stype, list):
            for branch in stype:
                self.collect_named(branch)
            return
        if stype in NAMED_TYPES:
            name = schema.get("name")
            if not isinstance(name, str) or not name:
                raise AvroError(f"{stype} schema requires a name")
            namespace = schema.get("namespace")
            full = f"{namespace}.{name}" if namespace and "." not in name else name
            self.named[name] = schema
            self.named[full] = schema
            if stype == "record":
                for field in schema.get("fields", []):
                    if "type" not in field or "name" not in field:
                        raise AvroError("record fields require 'name' and 'type'")
                    self.collect_named(field["type"])
        elif stype == "array":
            self.collect_named(schema["items"])
        elif stype == "map":
            self.collect_named(schema["values"])
        elif isinstance(stype, list):
            for branch in stype:
                self.collect_named(branch)

    def resolve(self, schema: Any) -> dict[str, Any]:
        if isinstance(schema, str) and schema in self.named:
            return self.named[schema]
        return normalize_schema(schema)

    def encode(self, schema: Any, datum: Any) -> bytes:
        schema = self.resolve(schema)
        stype = schema["type"]

        if isinstance(stype, list):
            return self._encode_union(stype, datum)
        if isinstance(stype, dict):
            # {"type": {"type": "array", ...}} style wrapping is legal in Avro
            return self.encode(stype, datum)

        if stype == "null":
            if datum is not None:
                raise AvroError(f"expected null, got {datum!r}")
            return b""
        if stype == "boolean":
            if not isinstance(datum, bool):
                raise AvroError(f"expected boolean, got {datum!r}")
            return b"\x01" if datum else b"\x00"
        if stype == "int":
            return _long(_check_int32(datum))
        if stype == "long":
            return _long(_check_int64(datum))
        if stype == "float":
            if isinstance(datum, bool) or not isinstance(datum, (int, float)):
                raise AvroError(f"expected float, got {datum!r}")
            return struct.pack("<f", float(datum))
        if stype == "double":
            if isinstance(datum, bool) or not isinstance(datum, (int, float)):
                raise AvroError(f"expected double, got {datum!r}")
            return struct.pack("<d", float(datum))
        if stype == "bytes":
            raw = _as_bytes(datum)
            return _long(len(raw)) + raw
        if stype == "string":
            if not isinstance(datum, str):
                raise AvroError(f"expected string, got {datum!r}")
            raw = datum.encode("utf-8")
            return _long(len(raw)) + raw
        if stype == "record":
            if not isinstance(datum, dict):
                raise AvroError(f"expected object for record, got {datum!r}")
            out = bytearray()
            for field in schema.get("fields", []):
                fname = field["name"]
                if fname in datum:
                    value = datum[fname]
                elif "default" in field:
                    value = field["default"]
                else:
                    raise AvroError(f"missing record field {fname!r}")
                out += self.encode(field["type"], value)
            return bytes(out)
        if stype == "enum":
            symbols = schema.get("symbols", [])
            if datum not in symbols:
                raise AvroError(f"enum value {datum!r} not in symbols {symbols!r}")
            return _long(symbols.index(datum))
        if stype == "array":
            if not isinstance(datum, list):
                raise AvroError(f"expected list for array, got {datum!r}")
            if not datum:
                return _long(0)
            out = bytearray(_long(len(datum)))
            for item in datum:
                out += self.encode(schema["items"], item)
            out += _long(0)
            return bytes(out)
        if stype == "map":
            if not isinstance(datum, dict):
                raise AvroError(f"expected object for map, got {datum!r}")
            if not datum:
                return _long(0)
            out = bytearray(_long(len(datum)))
            for key, value in datum.items():
                if not isinstance(key, str):
                    raise AvroError(f"map keys must be strings, got {key!r}")
                raw = key.encode("utf-8")
                out += _long(len(raw)) + raw
                out += self.encode(schema["values"], value)
            out += _long(0)
            return bytes(out)
        if stype == "fixed":
            size = schema.get("size")
            if not isinstance(size, int) or size < 0:
                raise AvroError("fixed schema requires a non-negative integer 'size'")
            raw = _as_bytes(datum)
            if len(raw) != size:
                raise AvroError(f"fixed value must be {size} bytes, got {len(raw)}")
            return raw
        raise AvroError(f"unsupported Avro type: {stype!r}")

    def _encode_union(self, branches: list[Any], datum: Any) -> bytes:
        for index, branch in enumerate(branches):
            resolved = self.resolve(branch)
            if _matches(resolved, datum):
                return _long(index) + self.encode(branch, datum)
        raise AvroError(f"datum {datum!r} matches no branch of union {branches!r}")


def _as_bytes(datum: Any) -> bytes:
    if isinstance(datum, (bytes, bytearray)):
        return bytes(datum)
    if isinstance(datum, str):
        try:
            return bytes.fromhex(datum)
        except ValueError as exc:
            raise AvroError(f"expected bytes or hex string, got {datum!r}") from exc
    raise AvroError(f"expected bytes or hex string, got {datum!r}")


def _matches(schema: dict[str, Any], datum: Any) -> bool:
    stype = schema["type"]
    if stype == "null":
        return datum is None
    if stype == "boolean":
        return isinstance(datum, bool)
    if stype in ("int", "long"):
        return isinstance(datum, int) and not isinstance(datum, bool)
    if stype in ("float", "double"):
        return isinstance(datum, (int, float)) and not isinstance(datum, bool)
    if stype == "string":
        return isinstance(datum, str)
    if stype in ("bytes", "fixed"):
        return isinstance(datum, (str, bytes, bytearray))
    if stype == "record":
        return isinstance(datum, dict)
    if stype == "map":
        return isinstance(datum, dict)
    if stype == "enum":
        return datum in schema.get("symbols", [])
    if stype == "array":
        return isinstance(datum, list)
    return False


def encode_avro_datum(schema: Any, datum: Any) -> bytes:
    """Encode ``datum`` using Avro binary encoding for ``schema`` (no wire framing)."""
    encoder = _Encoder()
    encoder.collect_named(schema)
    return encoder.encode(schema, datum)


def encode_confluent_avro(schema_id: int, schema: Any, datum: Any) -> bytes:
    """Encode a key/value using the Confluent wire format with an explicit schema ID."""
    if isinstance(schema_id, bool) or not isinstance(schema_id, int) or not 0 <= schema_id <= 0x7FFFFFFF:
        raise AvroError(f"schema_id must be an integer in [0, 2^31-1], got {schema_id!r}")
    payload = encode_avro_datum(schema, datum)
    return bytes([MAGIC_BYTE]) + struct.pack(">I", schema_id) + payload


def parse_schema(schema: Any) -> dict[str, Any]:
    """Parse a JSON string or return an already-parsed schema object."""
    if isinstance(schema, str):
        if schema in PRIMITIVES:
            return {"type": schema}
        try:
            return normalize_schema(json.loads(schema))
        except json.JSONDecodeError as exc:
            raise AvroError(f"invalid Avro schema or schema JSON: {exc}") from exc
    return normalize_schema(schema)
