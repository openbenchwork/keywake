from __future__ import annotations

import io
import struct

import fastavro
import pytest

from keywake.avro import (
    AvroError,
    encode_avro_datum,
    encode_confluent_avro,
)

FULL_SCHEMA = {
    "type": "record",
    "name": "CustomerKey",
    "namespace": "com.example.keywake",
    "fields": [
        {"name": "id", "type": "string"},
        {"name": "tenant", "type": ["null", "string"], "default": None},
        {"name": "version", "type": "int"},
        {"name": "seq", "type": "long"},
        {"name": "score", "type": "float"},
        {"name": "balance", "type": "double"},
        {"name": "active", "type": "boolean"},
        {"name": "digest", "type": {"type": "fixed", "name": "Digest", "size": 4}},
        {"name": "blob", "type": "bytes"},
        {"name": "tier", "type": {"type": "enum", "name": "Tier", "symbols": ["FREE", "PRO", "ENT"]}},
        {"name": "tags", "type": {"type": "array", "items": "string"}},
        {"name": "attrs", "type": {"type": "map", "values": "long"}},
    ],
}


def test_confluent_wire_format_prefix():
    encoded = encode_confluent_avro(1001, "string", "customer-42")
    assert encoded[0] == 0x00
    assert struct.unpack(">I", encoded[1:5])[0] == 1001
    assert encoded[5:] == b"\x16customer-42"


@pytest.mark.parametrize(
    "value,expected_hex",
    [
        (0, "00"),
        (-1, "01"),
        (1, "02"),
        (-2, "03"),
        (2, "04"),
        (63, "7e"),
        (64, "8001"),
        (-64, "7f"),
        (-65, "8101"),
        (2147483647, "feffffff0f"),
        (-2147483648, "ffffffff0f"),
    ],
)
def test_avro_zigzag_varint(value, expected_hex):
    assert encode_avro_datum("int", value).hex() == expected_hex
    assert encode_avro_datum("long", value).hex() == expected_hex


def test_avro_primitive_encodings():
    assert encode_avro_datum("null", None) == b""
    assert encode_avro_datum("boolean", True) == b"\x01"
    assert encode_avro_datum("boolean", False) == b"\x00"
    assert encode_avro_datum("string", "hé") == b"\x06h\xc3\xa9"
    assert encode_avro_datum("bytes", b"\x00\xff") == b"\x04\x00\xff"
    assert encode_avro_datum("bytes", "00ff") == b"\x04\x00\xff"
    assert encode_avro_datum("float", 1.5) == struct.pack("<f", 1.5)
    assert encode_avro_datum("double", -2.25) == struct.pack("<d", -2.25)
    assert encode_avro_datum({"type": "fixed", "name": "F", "size": 2}, b"ab") == b"ab"
    assert encode_avro_datum({"type": "enum", "name": "E", "symbols": ["A", "B"]}, "B") == b"\x02"
    assert encode_avro_datum({"type": "array", "items": "int"}, [1, 2]) == b"\x04\x02\x04\x00"
    assert encode_avro_datum({"type": "array", "items": "int"}, []) == b"\x00"
    assert (
        encode_avro_datum({"type": "map", "values": "int"}, {"a": 1})
        == b"\x02\x02a\x02\x00"
    )
    assert encode_avro_datum(["null", "string"], None) == b"\x00"
    assert encode_avro_datum(["null", "string"], "x") == b"\x02\x02x"


@pytest.mark.parametrize(
    "datum",
    [
        {
            "id": "customer-42",
            "tenant": None,
            "version": 7,
            "seq": 2**40,
            "score": 0.5,
            "balance": 123.456,
            "active": True,
            "digest": b"\x00\x01\xfe\xff",
            "blob": b"raw-bytes",
            "tier": "PRO",
            "tags": ["a", "b", "c"],
            "attrs": {"x": 1, "y": -2},
        },
        {
            "id": "顧客-🚀",
            "tenant": "acme",
            "version": -1,
            "seq": -(2**62),
            "score": -1.25,
            "balance": 0.0,
            "active": False,
            "digest": b"abcd",
            "blob": b"",
            "tier": "FREE",
            "tags": [],
            "attrs": {},
        },
    ],
)
def test_avro_encoder_matches_fastavro_full_record(datum):
    ours = encode_avro_datum(FULL_SCHEMA, datum)
    parsed = fastavro.parse_schema(FULL_SCHEMA)
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, parsed, datum)
    assert ours == buffer.getvalue()


@pytest.mark.parametrize(
    "schema,datum",
    [
        ("string", "hello"),
        ("int", -12345),
        ("long", 2**60),
        ("bytes", b"\x00\x01\x02"),
        (["null", "long"], None),
        (["null", "long"], 99),
        ({"type": "array", "items": "string"}, ["x", "y"]),
        ({"type": "map", "values": "string"}, {"k": "v"}),
    ],
)
def test_avro_encoder_matches_fastavro_primitives(schema, datum):
    ours = encode_avro_datum(schema, datum)
    parsed = fastavro.parse_schema(schema)
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, parsed, datum)
    assert ours == buffer.getvalue()


def test_avro_named_type_reference_and_default():
    schema = {
        "type": "record",
        "name": "Outer",
        "fields": [
            {"name": "a", "type": {"type": "record", "name": "Inner", "fields": [{"name": "x", "type": "int"}]}},
            {"name": "b", "type": "Inner"},
            {"name": "c", "type": "string", "default": "fallback"},
        ],
    }
    assert encode_avro_datum(schema, {"a": {"x": 1}, "b": {"x": 2}}) == b"\x02\x04\x10fallback"
    assert encode_avro_datum(schema, {"a": {"x": 1}, "b": {"x": 2}, "c": "z"}) == b"\x02\x04\x02z"


@pytest.mark.parametrize(
    "schema,datum",
    [
        ("int", 2**31),
        ("int", "1"),
        ("long", 2**63),
        ("string", b"bytes"),
        ("boolean", 1),
        ({"type": "fixed", "name": "F", "size": 2}, b"abc"),
        ({"type": "enum", "name": "E", "symbols": ["A"]}, "B"),
        (["null", "string"], 5),
        ({"type": "record", "name": "R", "fields": [{"name": "x", "type": "int"}]}, {}),
        ("bytes", 5),
        ("unknown_type", b"x"),
        ({"type": "string"}, None),
    ],
)
def test_avro_invalid_data_raises(schema, datum):
    with pytest.raises(AvroError):
        encode_avro_datum(schema, datum)


def test_confluent_schema_id_bounds():
    with pytest.raises(AvroError):
        encode_confluent_avro(-1, "string", "x")
    with pytest.raises(AvroError):
        encode_confluent_avro(2**31, "string", "x")
    with pytest.raises(AvroError):
        encode_confluent_avro(True, "string", "x")
