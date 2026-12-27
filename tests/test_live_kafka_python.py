"""Live tests against kafka-python 3.0.13's DefaultPartitioner (pure-Python producer client)."""

from __future__ import annotations

import random

import pytest

from keywake.hashing import murmur2, to_positive

pytestmark = pytest.mark.live


def corpus(count: int = 300, seed: int = 4242) -> list[bytes]:
    rng = random.Random(seed)
    keys = [b"", b"abcde", b"customer-42", b"my_key_1", "cust-é-42".encode(), "🚀-42".encode()]
    for i in range(count):
        length = i % 31
        keys.append(bytes(rng.randrange(256) for _ in range(length)))
    return keys


def test_kafka_python_driver_version(drivers):
    entry = drivers.info_for("kafka_python.default")
    assert entry["driver"]["backend"] == "kafka-python"
    assert entry["driver"]["version"] == "3.0.13"


def test_kafka_python_hash_matches_java(drivers):
    for key in corpus():
        assert drivers.hash("kafka_python.default", key) == murmur2(key)


def test_kafka_python_partition_matches_java(drivers):
    keys = corpus()
    for partitions in (1, 2, 6, 12, 48):
        actual = drivers.partition_many("kafka_python.default", partitions, keys)
        java = drivers.partition_many("java.default", partitions, keys)
        expected = [to_positive(murmur2(k)) % partitions for k in keys]
        assert actual == expected
        assert actual == java


def test_kafka_python_empty_and_null_keys(drivers):
    assert drivers.partition("kafka_python.default", 6, b"") == 3
    assert drivers.partition("kafka_python.default", 6, None) is None
    assert drivers.partition_many("kafka_python.default", 6, [None, b"customer-42", None]) == [
        None,
        3,
        None,
    ]


def test_kafka_python_null_key_probe_is_random(drivers):
    probe = drivers.probe("kafka_python.default", 6, None, 64)
    assert len(set(probe)) >= 2
    assert all(0 <= p < 6 for p in probe)
