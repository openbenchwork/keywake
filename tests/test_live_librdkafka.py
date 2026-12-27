"""Live tests against librdkafka 2.16.0's exported partitioner callbacks (built from source)."""

from __future__ import annotations

import random

import pytest

from keywake.hashing import crc32, fnv1a, murmur2, to_positive
from keywake.partitioners import ref_partition

pytestmark = pytest.mark.live


def keys_corpus(count: int = 250, seed: int = 99) -> list[bytes]:
    rng = random.Random(seed)
    keys = [
        b"my_key_1",
        b"my_key_2",
        b"my_key_3",
        b"my_key_4",
        b"customer-42",
        b"abcde",
        "cust-é-42".encode(),
        "🚀-42".encode(),
    ]
    for i in range(count):
        length = 1 + (i % 29)
        keys.append(bytes(rng.randrange(256) for _ in range(length)))
    return keys


def test_librdkafka_version(drivers):
    entry = drivers.info_for("librdkafka.consistent")
    assert entry["driver"]["backend"] == "librdkafka"
    assert entry["driver"]["version"].startswith("2.16.0")


def test_consistent_matches_reference_crc32(drivers):
    keys = keys_corpus()
    for partitions in (2, 6, 12, 48):
        actual = drivers.partition_many("librdkafka.consistent", partitions, keys)
        expected = [crc32(k) % partitions for k in keys]
        assert actual == expected
    # null and zero-length keys are mapped to partition 0 (crc32(empty) == 0)
    assert drivers.partition("librdkafka.consistent", 12, None) == 0
    assert drivers.partition("librdkafka.consistent", 12, b"") == 0


def test_consistent_random_matches_consistent_for_non_empty_keys(drivers):
    keys = keys_corpus()
    for partitions in (6, 12):
        rand = drivers.partition_many("librdkafka.consistent_random", partitions, keys)
        cons = drivers.partition_many("librdkafka.consistent", partitions, keys)
        assert rand == cons
        assert rand == [crc32(k) % partitions for k in keys]
    assert drivers.partition("librdkafka.consistent_random", 6, b"") is None
    assert drivers.partition("librdkafka.consistent_random", 6, None) is None


def test_murmur2_variants_match_java_hash(drivers):
    keys = keys_corpus()
    for partitions in (3, 6, 12, 48):
        m2 = drivers.partition_many("librdkafka.murmur2", partitions, keys)
        m2r = drivers.partition_many("librdkafka.murmur2_random", partitions, keys)
        java = [to_positive(murmur2(k)) % partitions for k in keys]
        assert m2 == java
        assert m2r == java


def test_issue_4510_empty_key_edge_case(drivers):
    # Issue #4510: consistent_random (the librdkafka default) randomizes both NULL
    # and zero-length non-null keys; murmur2_random hashes zero-length non-null keys
    # deterministically and randomizes only NULL keys.
    assert drivers.partition("librdkafka.consistent_random", 6, b"") is None
    assert drivers.partition("librdkafka.murmur2_random", 6, b"") == 3
    assert drivers.partition("librdkafka.murmur2", 6, b"") == 3
    assert to_positive(murmur2(b"")) % 6 == 3
    # probe = repeated real C callback calls
    cr_empty = drivers.probe("librdkafka.consistent_random", 6, b"", 64)
    assert len(set(cr_empty)) >= 2
    assert set(drivers.probe("librdkafka.murmur2_random", 6, b"", 16)) == {3}
    # NULL key: murmur2_random randomizes, plain murmur2 maps to a single partition
    assert drivers.partition("librdkafka.murmur2_random", 6, None) is None
    assert len(set(drivers.probe("librdkafka.murmur2_random", 6, None, 64))) >= 2
    assert drivers.partition("librdkafka.murmur2", 6, None) == 3
    assert set(drivers.probe("librdkafka.murmur2", 6, None, 16)) == {3}
    assert drivers.partition("librdkafka.consistent", 6, None) == 0
    assert drivers.partition("librdkafka.consistent_random", 6, None) is None


def test_fnv1a_matches_reference_and_null_handling(drivers):
    keys = keys_corpus(150)
    for partitions in (6, 12, 48):
        fnv = drivers.partition_many("librdkafka.fnv1a", partitions, keys)
        fnv_rand = drivers.partition_many("librdkafka.fnv1a_random", partitions, keys)
        expected = [fnv1a(k) % partitions for k in keys]
        assert fnv == expected
        assert fnv_rand == expected
    assert drivers.partition("librdkafka.fnv1a", 6, None) == fnv1a(b"") % 6
    assert drivers.partition("librdkafka.fnv1a_random", 6, None) is None
    assert drivers.partition("librdkafka.fnv1a_random", 6, b"") == fnv1a(b"") % 6
    assert drivers.partition("librdkafka.fnv1a", 6, b"") == fnv1a(b"") % 6


def test_random_partitioner_is_always_indeterminate(drivers):
    assert drivers.partition_many("librdkafka.random", 6, [b"a", b"", None]) == [None, None, None]
    probe = drivers.probe("librdkafka.random", 6, b"customer-42", 64)
    assert len(set(probe)) >= 2
    assert all(0 <= p < 6 for p in probe)


def test_ref_crc32_reference_matches_native(drivers):
    keys = keys_corpus(80)
    for impl, ref_impl in (
        ("librdkafka.consistent", "ref.crc32_consistent"),
        ("librdkafka.consistent_random", "ref.crc32_consistent_random"),
    ):
        for partitions in (6, 12):
            native = drivers.partition_many(impl, partitions, keys)
            expected = [ref_partition(ref_impl, partitions, k) for k in keys]
            assert native == expected
