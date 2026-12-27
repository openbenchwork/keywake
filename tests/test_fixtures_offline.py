from __future__ import annotations

import json
from pathlib import Path

import pytest

from keywake.config import load_config
from keywake.hashing import crc32, fnv1a, murmur2
from keywake.keys import encode_key, normalize_schemas
from keywake.partitioners import ref_partition
from keywake.vectors import load_vectors

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = REPO_ROOT / "fixtures" / "migrations"
VECTORS = REPO_ROOT / "fixtures" / "vectors" / "reference_vectors.json"

FIXTURE_FILES = sorted(MIGRATIONS.glob("*.json"))
FAILING_FILES = [p for p in FIXTURE_FILES if "pass" not in p.stem]


def test_fixture_inventory_has_expected_coverage():
    names = {p.name for p in FIXTURE_FILES}
    assert len(FIXTURE_FILES) >= 9
    assert {
        "kafkajs-2.0-legacy-to-default.json",
        "librdkafka-empty-key-consistent-random-to-murmur2-random.json",
        "avro-schema-id-bump.json",
        "int-width-change.json",
        "partition-count-6-to-12.json",
        "java-default-to-librdkafka-default.json",
        "keyed-to-keyless-tombstone.json",
        "java-to-kafkajs-default-pass.json",
    } <= names
    assert len(FAILING_FILES) >= 7


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.stem)
def test_fixture_parses_and_declares_expectations(path):
    cfg = load_config(path)
    assert cfg.name == path.stem
    assert cfg.expected is not None, "checked-in fixtures carry expected results for live tests"
    assert "verdict" in cfg.expected
    assert cfg.description
    for spec in (cfg.old, cfg.new):
        assert spec.partitioner
        assert spec.partitions >= 1
        assert spec.encoder["encoding"]


@pytest.mark.parametrize("path", FAILING_FILES, ids=lambda p: p.stem)
def test_failing_fixtures_are_minimized_to_one_key_or_declare_minimization(path):
    cfg = load_config(path)
    if "minimized_keys" in cfg.expected:
        # multi-key fixture that exercises the minimizer
        assert len(cfg.keys) > 1
        assert len(cfg.expected["minimized_keys"]) == 1
        assert cfg.expected["minimized_keys"][0] in {k["id"] for k in cfg.keys}
    else:
        assert len(cfg.keys) == 1
        assert cfg.expected["verdict"] in ("hazard", "indeterminate")


def test_failing_fixtures_span_independent_causes():
    causes = set()
    update_causes = set()
    for path in FAILING_FILES:
        cfg = load_config(path)
        for key in cfg.expected.get("keys", []):
            causes.update(key.get("tombstone_causes", []))
            update_causes.update(key.get("update_causes", []))
    assert {"partitioner_changed", "partition_count_changed", "key_bytes_changed", "nondeterministic_routing"} <= causes
    assert "tombstone_keyless" in causes
    assert "keyless_update" in update_causes


def test_avro_fixture_minimized_schema_ids_are_the_referenced_ones():
    cfg = load_config(MIGRATIONS / "avro-schema-id-bump.json")
    referenced = [str(spec.encoder["schema_id"]) for spec in (cfg.old, cfg.new)]
    assert cfg.expected["minimized_schema_ids"] == referenced
    assert 1099 in cfg.schemas and "1099" not in referenced


def test_vectors_file_structure_and_offline_key_encoding():
    data = load_vectors(VECTORS)
    assert data["format"] == "keywake-reference-vectors-v1"
    assert data["confluent_table"]["partitions"] == 6
    assert len(data["confluent_table"]["rows"]) == 4
    assert len(data["vectors"]) >= 25
    schemas = normalize_schemas(data["schemas"])
    seen_ids = set()
    for vector in data["vectors"]:
        assert vector["id"] not in seen_ids
        seen_ids.add(vector["id"])
        encoder = vector.get("encoder", {"encoding": vector["encoding"]})
        key = encode_key(encoder, vector.get("value"), schemas)
        assert vector["key_hex"] == (None if key is None else key.hex())
        if key is not None:
            assert vector["hashes"]["ref.murmur2"] == murmur2(key)
            assert vector["crc32"] == crc32(key)
            assert vector["fnv1a"] == fnv1a(key)
        for count_str, expected in vector["partitions"].items():
            count = int(count_str)
            assert count >= 2
            for impl, partition in expected.items():
                if impl.startswith("ref."):
                    assert partition == ref_partition(impl, count, key), (vector["id"], impl, count)


def test_confluent_table_matches_offline_reference():
    data = load_vectors(VECTORS)
    assert data["confluent_table"]["rows"][1]["murmur2_signed"] == -1945869220
    for row in data["confluent_table"]["rows"]:
        key = row["key"].encode()
        signed = murmur2(key)
        assert signed == row["murmur2_signed"]
        assert (signed & 0x7FFFFFFF) == row["murmur2_published"]
        assert (signed & 0x7FFFFFFF) % 6 == row["java_partition"]
        assert crc32(key) == row["crc32"]
        assert crc32(key) % 6 == row["librdkafka_consistent_partition"]
        assert ref_partition("ref.murmur2", 6, key) == row["java_partition"]
        assert ref_partition("ref.crc32_consistent", 6, key) == row["librdkafka_consistent_partition"]


def test_vectors_json_is_committed_with_provenance():
    raw = VECTORS.read_text(encoding="utf-8")
    data = json.loads(raw)
    prov = data["provenance"]
    assert "confluent.io" in prov["confluent_table"]["source"]
    assert "not independent ground truth" in prov["recorded_vectors"]["note"]
    assert raw.endswith("\n")
