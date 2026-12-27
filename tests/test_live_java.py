"""Live tests against the pinned Apache Kafka Java client (kafka-clients 3.9.2)."""

from __future__ import annotations

import random

import pytest

from keywake.hashing import murmur2, to_positive

pytestmark = pytest.mark.live


def binary_corpus(count: int = 300, seed: int = 20261227) -> list[bytes]:
    rng = random.Random(seed)
    keys: list[bytes] = [b""]
    for i in range(count):
        length = i % 41
        keys.append(bytes(rng.randrange(256) for _ in range(length)))
    keys.extend(
        [
            b"my_key_1",
            b"my_key_2",
            b"my_key_3",
            b"my_key_4",
            b"customer-42",
            "cust-é-42".encode(),
            "顧客-42".encode(),
            "🚀-42".encode(),
        ]
    )
    return keys


def test_java_driver_versions(drivers):
    entry = drivers.info_for("java.default")
    assert entry["driver"]["backend"] == "java"
    assert entry["driver"]["kafka_clients"] == "3.9.2"
    assert entry["driver"]["jdk"].startswith("21.0.13.1")


def test_java_murmur2_matches_published_confluent_hashes(drivers):
    expected = [
        (b"my_key_1", 1322862588, 1322862588),
        (b"my_key_2", 201614428, -1945869220),
        (b"my_key_3", 273244397, -1874239251),
        (b"my_key_4", 1336656080, 1336656080),
    ]
    for key, published, signed in expected:
        actual = drivers.hash("java.default", key)
        assert actual == signed
        assert to_positive(actual) == published
    assert drivers.hash("java.default", b"") == 275646681


def test_java_murmur2_matches_python_reference_on_binary_corpus(drivers):
    for key in binary_corpus():
        assert drivers.hash("java.default", key) == murmur2(key), key


@pytest.mark.parametrize("partitions", [1, 2, 3, 6, 7, 12, 48])
def test_java_partition_matches_python_reference(drivers, partitions):
    keys = binary_corpus(120)
    actual = drivers.partition_many("java.default", partitions, keys)
    expected = [to_positive(murmur2(key)) % partitions for key in keys]
    assert actual == expected
    assert all(0 <= p < partitions for p in actual)


def test_java_null_key_is_indeterminate_sticky(drivers):
    assert drivers.partition("java.default", 6, None) is None
    assert drivers.partition("java.default", 6, b"") == 3
    # null keys in one batch do not disturb keyed neighbours
    assert drivers.partition_many(
        "java.default", 6, [None, b"customer-42", None, b"my_key_1"]
    ) == [None, 3, None, 0]
