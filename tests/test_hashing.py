from __future__ import annotations

from keywake.hashing import crc32, fnv1a, murmur2, murmur2_unsigned, to_positive, to_signed32


def test_confluent_published_murmur2_values():
    # Confluent's "Standardized Hashing Across Producers" table (6 partitions).
    # The published "Murmur2 Hash" column is toPositive(signed Utils.murmur2).
    rows = [
        ("my_key_1", 1322862588, 0),
        ("my_key_2", 201614428, 4),
        ("my_key_3", 273244397, 5),
        ("my_key_4", 1336656080, 2),
    ]
    for key, published_hash, published_partition in rows:
        signed = murmur2(key.encode())
        assert to_positive(signed) == published_hash
        assert to_positive(signed) % 6 == published_partition


def test_confluent_published_crc32_values():
    rows = [
        ("my_key_1", 2133006026, 2),
        ("my_key_2", 3861530480, 2),
        ("my_key_3", 2435676134, 2),
        ("my_key_4", 256500293, 5),
    ]
    for key, published_crc, published_partition in rows:
        assert crc32(key.encode()) == published_crc
        assert crc32(key.encode()) % 6 == published_partition


def test_signed_murmur2_values_for_confluent_keys():
    assert murmur2(b"my_key_1") == 1322862588
    assert murmur2(b"my_key_2") == -1945869220
    assert murmur2(b"my_key_3") == -1874239251
    assert murmur2(b"my_key_4") == 1336656080


def test_murmur2_known_edge_values():
    # Recorded from Apache Kafka 3.9.2 Utils.murmur2 and cross-checked live in CI.
    assert murmur2(b"") == 275646681
    assert murmur2(b"customer-42") == -542987495
    assert murmur2(b"a") == -1563381124
    assert murmur2_unsigned(b"my_key_2") == 2349098076


def test_to_positive_is_mask_not_abs():
    assert to_positive(-1) == 2147483647
    assert to_positive(-2) == 2147483646
    assert to_positive(5) == 5
    assert to_signed32(0xFFFFFFFF) == -1
    assert to_signed32(0x7FFFFFFF) == 2147483647


def test_fnv1a_matches_standard_vectors_and_librdkafka_abs():
    # Standard FNV-1a 32-bit results: b"a" -> 0xE40C292C, b"foobar" -> 0xBF9CF968,
    # b"" -> 0x811C9DC5. All three are negative as int32, so librdkafka's
    # rd_fnv1a negates each one (src/rdfnv1a.c) before returning uint32.
    standard = {b"": 0x811C9DC5, b"a": 0xE40C292C, b"foobar": 0xBF9CF968}
    for data, raw in standard.items():
        assert to_signed32(raw) < 0
        assert fnv1a(data) == (-to_signed32(raw)) & 0xFFFFFFFF
    assert fnv1a(b"") == 0x7EE3623B
    assert fnv1a(b"a") == 0x1BF3D6D4
    assert fnv1a(b"foobar") == 0x40630698
    # Values whose raw FNV-1a is already positive as int32 are left unchanged.
    assert fnv1a(b"keywake") == 0x375CA31C
    assert fnv1a(b"hello") == 0x4F9F2CAB
    assert fnv1a(b"customer-42") == 0x01975242  # raw 0xFE68ADBE negated
