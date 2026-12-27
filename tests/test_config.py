from __future__ import annotations

import json

import pytest

from keywake.config import load_config, parse_config
from keywake.keys import KeywakeError


def base_config(**overrides):
    cfg = {
        "name": "unit-test",
        "description": "offline reference config",
        "topic": "t",
        "old": {
            "partitioner": "ref.murmur2",
            "partitions": 6,
            "encoder": {"encoding": "utf8"},
        },
        "new": {
            "partitioner": "ref.crc32_consistent",
            "partitions": 6,
            "encoder": {"encoding": "utf8"},
        },
        "keys": [{"id": "k1", "value": "my_key_1"}],
    }
    cfg.update(overrides)
    return cfg


def test_parse_config_normalizes_defaults_and_roundtrips():
    cfg = parse_config(base_config())
    assert cfg.topic == "t"
    assert cfg.old.label == "ref.murmur2"
    assert cfg.old.partitioner == "ref.murmur2"
    assert cfg.keys == ({"id": "k1", "value": "my_key_1"},)
    as_dict = cfg.to_dict()
    assert as_dict["old"]["producer"] == "ref.murmur2"
    assert as_dict["schemas"] == {}
    reparsed = parse_config(as_dict)
    assert reparsed == cfg


def test_parse_config_derives_key_ids_and_keeps_notes():
    raw = base_config(
        keys=[
            {"value": "customer-42"},
            {"value": {"id": "x"}, "note": "structured key"},
        ]
    )
    cfg = parse_config(raw)
    assert cfg.keys[0]["id"] == "customer-42"
    assert cfg.keys[1]["id"] == '{"id":"x"}'
    assert cfg.keys[1]["note"] == "structured key"


def test_parse_config_avro_schemas_are_normalized():
    raw = base_config(
        old={"partitioner": "ref.murmur2", "partitions": 6, "encoder": {"encoding": "avro", "schema_id": 1001}},
        new={"partitioner": "ref.murmur2", "partitions": 6, "encoder": {"encoding": "avro", "schema_id": 1001}},
        schemas={"1001": "string"},
        keys=[{"id": "k", "value": "customer-42"}],
    )
    cfg = parse_config(raw)
    assert cfg.schemas == {1001: {"type": "string"}}
    assert cfg.to_dict()["schemas"] == {"1001": {"type": "string"}}


@pytest.mark.parametrize(
    "mutate,message_part",
    [
        (lambda c: c.pop("name"), "name"),
        (lambda c: c.update(old={"partitioner": "nope", "partitions": 6, "encoder": {"encoding": "utf8"}}), "partitioner"),
        (lambda c: c.update(old={"partitioner": "ref.murmur2", "partitions": 0, "encoder": {"encoding": "utf8"}}), "partitions"),
        (lambda c: c.update(old={"partitioner": "ref.murmur2", "partitions": 6, "encoder": {"encoding": "yaml"}}), "encoding"),
        (lambda c: c.update(keys=[]), "non-empty"),
        (lambda c: c.update(keys=[{"id": "a", "value": "x"}, {"id": "a", "value": "y"}]), "duplicate"),
        (lambda c: c.update(keys=[{"id": "a"}]), "value"),
        (lambda c: c.update(expected=[]), "expected"),
        (lambda c: c.update(schemas=[]), "schemas"),
    ],
)
def test_parse_config_rejects_invalid_inputs(mutate, message_part):
    raw = base_config()
    mutate(raw)
    with pytest.raises(KeywakeError) as excinfo:
        parse_config(raw)
    assert message_part in str(excinfo.value)


def test_parse_config_rejects_missing_avro_schema_id():
    raw = base_config(
        old={"partitioner": "ref.murmur2", "partitions": 6, "encoder": {"encoding": "avro", "schema_id": 1001}},
        new={"partitioner": "ref.murmur2", "partitions": 6, "encoder": {"encoding": "utf8"}},
        schemas={},
    )
    with pytest.raises(KeywakeError, match="not defined"):
        parse_config(raw)


def test_load_config_errors(tmp_path):
    bad = tmp_path / "bad.json"
    bad.write_text("{not json", encoding="utf-8")
    with pytest.raises(KeywakeError, match="invalid JSON"):
        load_config(bad)
    with pytest.raises(KeywakeError, match="cannot read"):
        load_config(tmp_path / "missing.json")
    good = tmp_path / "good.json"
    good.write_text(json.dumps(base_config()), encoding="utf-8")
    assert load_config(good).name == "unit-test"
