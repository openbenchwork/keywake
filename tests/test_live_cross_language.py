"""Live cross-language partitioner agreement study over a deterministic key corpus."""

from __future__ import annotations

import random

import pytest

from keywake.hashing import crc32, murmur2, to_positive
from keywake.keys import encode_key, normalize_schemas

pytestmark = pytest.mark.live

JAVA_COMPATIBLE = [
    "java.default",
    "kafkajs.default",
    "librdkafka.murmur2",
    "librdkafka.murmur2_random",
    "kafka_python.default",
    "ref.murmur2",
]


def mixed_corpus() -> list[bytes]:
    rng = random.Random(1234567)
    schemas = normalize_schemas(
        {"1001": {"type": "record", "name": "CustomerKey", "fields": [{"name": "id", "type": "string"}]}}
    )
    keys: list[bytes] = [b""]
    for i in range(700):
        keys.append(f"customer-{i:06d}".encode())
    for i in range(500):
        keys.append(bytes(rng.randrange(256) for _ in range(i % 33)))
    for i in range(200):
        keys.append(encode_key({"encoding": "int32_be"}, i))
    for i in range(200):
        keys.append(encode_key({"encoding": "int64_le"}, -i * 7919))
    for i in range(199):
        keys.append(
            encode_key({"encoding": "avro", "schema_id": 1001}, {"id": f"customer-{i}"}, schemas)
        )
    return keys


def test_java_compatible_partitioners_agree_on_mixed_corpus(drivers):
    keys = mixed_corpus()
    assert len(keys) == 1800
    for partitions in (7, 12):
        baseline = drivers.partition_many("java.default", partitions, keys)
        expected = [to_positive(murmur2(k)) % partitions for k in keys]
        assert baseline == expected
        for impl in JAVA_COMPATIBLE[1:]:
            actual = drivers.partition_many(impl, partitions, keys)
            mismatches = sum(a != b for a, b in zip(actual, baseline))
            assert mismatches == 0, (impl, partitions, mismatches)


def test_crc32_family_matches_between_librdkafka_and_reference(drivers):
    keys = mixed_corpus()
    for partitions in (7, 12):
        native = drivers.partition_many("librdkafka.consistent", partitions, keys)
        expected = [crc32(k) % partitions for k in keys]
        assert native == expected
    assert drivers.partition_many("librdkafka.consistent", 12, [None, b""]) == [0, 0]


def test_default_librdkafka_vs_java_mismatch_on_customer_keys(drivers):
    keys = [f"customer-{i:06d}".encode() for i in range(2000)]
    for partitions, expected_mismatches in ((6, 1661), (12, 1847), (48, 1967)):
        java = drivers.partition_many("java.default", partitions, keys)
        crc = drivers.partition_many("librdkafka.consistent_random", partitions, keys)
        mismatches = sum(a != b for a, b in zip(java, crc))
        assert mismatches == expected_mismatches, partitions


def test_librdkafka_murmur2_random_is_the_java_compatible_fix(drivers):
    keys = [f"customer-{i:06d}".encode() for i in range(2000)]
    for partitions in (6, 12, 48):
        java = drivers.partition_many("java.default", partitions, keys)
        fixed = drivers.partition_many("librdkafka.murmur2_random", partitions, keys)
        assert fixed == java


def test_kafkajs_legacy_gap_persists_on_mixed_corpus(drivers):
    keys = mixed_corpus()
    mismatches = 0
    for partitions in (7, 12):
        java = drivers.partition_many("java.default", partitions, keys)
        legacy = drivers.partition_many("kafkajs.legacy", partitions, keys)
        mismatches += sum(a != b for a, b in zip(java, legacy))
    # Both partition counts together: 3600 comparisons. Recorded on pinned versions.
    assert mismatches > 3000
