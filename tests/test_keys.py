from __future__ import annotations

import json

import pytest

from keywake.keys import KeywakeError, encode_key, encoder_description, normalize_schemas


def enc(encoding, **extra):
    return {"encoding": encoding, **extra}


def test_utf8_and_empty_and_null_are_distinct():
    assert encode_key(enc("utf8"), "customer-42") == b"customer-42"
    assert encode_key(enc("utf8"), "cust-é-42") == "cust-é-42".encode()
    assert encode_key(enc("utf8"), "") == b""
    assert encode_key(enc("empty"), None) == b""
    assert encode_key(enc("empty"), "ignored logical value") == b""
    assert encode_key(enc("null"), None) is None
    assert encode_key(enc("null"), "customer-42") is None
    assert encode_key(enc("utf8"), "") != encode_key(enc("null"), None)


def test_bytes_hex_encoding():
    assert encode_key(enc("bytes"), "00ff10") == b"\x00\xff\x10"
    assert encode_key(enc("bytes"), "0x00ff10") == b"\x00\xff\x10"
    assert encode_key(enc("bytes"), "") == b""
    with pytest.raises(KeywakeError):
        encode_key(enc("bytes"), "zz")
    with pytest.raises(KeywakeError):
        encode_key(enc("bytes"), "abc")  # odd length


def test_fixed_width_integers():
    assert encode_key(enc("int32_be"), 42) == bytes.fromhex("0000002a")
    assert encode_key(enc("int32_le"), 42) == bytes.fromhex("2a000000")
    assert encode_key(enc("int64_be"), 42) == bytes.fromhex("000000000000002a")
    assert encode_key(enc("int64_le"), -7) == (-7).to_bytes(8, "little", signed=True)
    assert encode_key(enc("int32_be"), "-2147483648") == bytes.fromhex("80000000")
    assert encode_key(enc("uint32_be"), 4294967295) == bytes.fromhex("ffffffff")
    assert encode_key(enc("uint64_be"), str(2**64 - 1)) == bytes.fromhex("ffffffffffffffff")


@pytest.mark.parametrize(
    "encoding,value",
    [
        ("int32_be", 2**31),
        ("int32_le", -(2**31) - 1),
        ("uint32_be", -1),
        ("uint32_be", 2**32),
        ("int64_be", 2**63),
        ("uint64_be", -5),
        ("int32_be", True),
        ("int32_be", "12.5"),
        ("utf8", 42),
    ],
)
def test_invalid_int_and_utf8_inputs(encoding, value):
    with pytest.raises(KeywakeError):
        encode_key(enc(encoding), value)


def test_avro_uses_local_schema_registry_and_explicit_schema_id():
    schemas = normalize_schemas({"1001": "string", "1002": "string"})
    a = encode_key(enc("avro", schema_id=1001), "customer-42", schemas)
    b = encode_key(enc("avro", schema_id=1002), "customer-42", schemas)
    assert a is not None and b is not None
    assert a[:5] == bytes.fromhex("00000003e9")
    assert b[:5] == bytes.fromhex("00000003ea")
    assert a[5:] == b[5:] == bytes.fromhex("16637573746f6d65722d3432")
    assert a != b
    with pytest.raises(KeywakeError):
        encode_key(enc("avro", schema_id=9999), "x", schemas)
    with pytest.raises(KeywakeError):
        encode_key(enc("avro"), "x", schemas)


def test_avro_without_explicit_schemas_errors():
    with pytest.raises(KeywakeError):
        encode_key(enc("avro", schema_id=1001), "x")


def test_normalize_schemas_rejects_bad_ids_and_duplicates():
    with pytest.raises(KeywakeError):
        normalize_schemas({"abc": "string"})
    with pytest.raises(KeywakeError):
        normalize_schemas({"-1": "string"})
    with pytest.raises(KeywakeError):
        normalize_schemas({"1": "string", 1: "string"})
    with pytest.raises(KeywakeError):
        normalize_schemas({"1": {"not_type": "string"}})


def test_unknown_encoding_and_description():
    with pytest.raises(KeywakeError):
        encode_key(enc("protobuf"), b"x")
    with pytest.raises(KeywakeError):
        encode_key({"value": "x"}, "x")
    assert encoder_description({"encoding": "avro", "schema_id": 1001}) == "avro(schema_id=1001)"
    assert encoder_description({"encoding": "utf8"}) == "utf8"


def test_default_key_id_is_stable_for_structured_values():
    from keywake.keys import default_key_id

    assert default_key_id("customer-42") == "customer-42"
    assert default_key_id({"id": "x", "n": 1}) == '{"id":"x","n":1}'
    assert json.loads(default_key_id({"b": 2, "a": 1})) == {"a": 1, "b": 2}
