"""Live tests against the pinned KafkaJS 2.2.4 package on Node 22.24.0."""

from __future__ import annotations

import random

import pytest

from keywake.hashing import murmur2, to_positive

pytestmark = pytest.mark.live


def corpus(count: int = 400, seed: int = 7) -> list[bytes]:
    rng = random.Random(seed)
    keys = [
        b"",
        b"a",
        b"ab",
        b"abc",
        b"abcd",
        b"abcde",
        b"abcdef",
        b"my_key_1",
        b"my_key_2",
        b"my_key_3",
        b"my_key_4",
        b"customer-42",
        "cust-é-42".encode(),
        "🚀-42".encode(),
    ]
    for i in range(count):
        length = i % 37
        keys.append(bytes(rng.randrange(256) for _ in range(length)))
    return keys


def test_node_driver_versions(drivers):
    entry = drivers.info_for("kafkajs.default")
    assert entry["driver"]["backend"] == "kafkajs"
    assert entry["driver"]["kafkajs"] == "2.2.4"
    assert entry["driver"]["node"] == "v22.24.0"


def test_kafkajs_default_matches_java_and_python_reference(drivers):
    keys = corpus()
    for partitions in (1, 3, 6, 12, 48):
        kjs = drivers.partition_many("kafkajs.default", partitions, keys)
        java = drivers.partition_many("java.default", partitions, keys)
        expected = [to_positive(murmur2(k)) % partitions for k in keys]
        assert kjs == expected
        assert kjs == java


def test_kafkajs_default_hashes_match_python_reference(drivers):
    for key in corpus(150):
        assert drivers.hash("kafkajs.default", key) == murmur2(key)


def test_kafkajs_legacy_hash_reproduces_recorded_values(drivers):
    # Recorded from real KafkaJS 2.2.4 LegacyPartitioner (JS Number arithmetic).
    expected = {
        b"my_key_1": 2113198568,
        b"my_key_2": 136188220,
        b"customer-42": -1646709840,
        b"abcde": 1468550417,
        b"": 275646684,
    }
    for key, value in expected.items():
        assert drivers.hash("kafkajs.legacy", key) == value, key
    # sanity: Java-compatible murmur2 for the same keys is different
    assert drivers.hash("kafkajs.legacy", b"my_key_1") != murmur2(b"my_key_1")
    assert drivers.hash("kafkajs.legacy", b"customer-42") != murmur2(b"customer-42")


def test_kafkajs_2_0_migration_changes_partitions(drivers):
    # Legacy vs default for the same UTF-8 key bytes, 6 partitions.
    assert drivers.partition("kafkajs.legacy", 6, b"customer-42") == 2
    assert drivers.partition("kafkajs.default", 6, b"customer-42") == 3
    assert drivers.partition("kafkajs.legacy", 6, b"my_key_1") == 2
    assert drivers.partition("kafkajs.default", 6, b"my_key_1") == 0

    keys = [f"customer-{i:06d}".encode() for i in range(2000)]
    for partitions, expected_mismatches in ((6, 1681), (12, 1837), (48, 1968)):
        java = drivers.partition_many("java.default", partitions, keys)
        legacy = drivers.partition_many("kafkajs.legacy", partitions, keys)
        mismatches = sum(a != b for a, b in zip(java, legacy))
        assert mismatches == expected_mismatches, partitions


def test_kafkajs_legacy_diverges_across_key_lengths(drivers):
    # 50 random binary keys per length 1..40, 12 partitions, fixed seed.
    rng = random.Random(20261227)
    keys: list[bytes] = []
    for _length in range(1, 41):
        for _ in range(50):
            keys.append(bytes(rng.randrange(256) for _ in range(_length)))
    java = drivers.partition_many("java.default", 12, keys)
    legacy = drivers.partition_many("kafkajs.legacy", 12, keys)
    mismatches = sum(a != b for a, b in zip(java, legacy))
    # 91.35% mismatch: close to the 11/12 (91.67%) of two unrelated hashes.
    assert mismatches == 1827
    single_byte = [bytes([i]) for i in range(64)]
    sb_java = drivers.partition_many("java.default", 12, single_byte)
    sb_legacy = drivers.partition_many("kafkajs.legacy", 12, single_byte)
    assert sum(a != b for a, b in zip(sb_java, sb_legacy)) == 56


def test_kafkajs_null_keys_are_nondeterministic_but_empty_keys_are_hashed(drivers):
    assert drivers.partition("kafkajs.default", 6, None) is None
    assert drivers.partition("kafkajs.legacy", 6, None) is None
    # empty non-null keys are still hashed by both KafkaJS partitioners
    assert drivers.partition("kafkajs.default", 6, b"") == 3
    assert drivers.partition("kafkajs.legacy", 6, b"") == 0
    # Repeated real calls with fresh partitioner instances: null keys vary ...
    probe = drivers.probe("kafkajs.default", 6, None, 48)
    assert len(set(probe)) >= 2
    # ... while empty keys are stable.
    assert set(drivers.probe("kafkajs.default", 6, b"", 8)) == {3}
