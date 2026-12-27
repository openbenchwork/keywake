"""Live verification of checked-in reference vectors across all pinned partitioners."""

from __future__ import annotations

import pytest

from keywake.vectors import load_vectors, verify_vectors

pytestmark = pytest.mark.live


def test_reference_vectors_pass_live(drivers, repo_root):
    data = load_vectors(repo_root / "fixtures" / "vectors" / "reference_vectors.json")
    result = verify_vectors(data, drivers)
    assert result["failures"] == []
    assert result["ok"] is True
    assert result["checks"] >= 1000
    assert result["confluent_rows"] == 4
    assert result["recorded_vectors"] == 30


def test_independently_published_confluent_table_live(drivers, repo_root):
    data = load_vectors(repo_root / "fixtures" / "vectors" / "reference_vectors.json")
    rows = data["confluent_table"]["rows"]
    assert [row["key"] for row in rows] == ["my_key_1", "my_key_2", "my_key_3", "my_key_4"]
    for row in rows:
        key = row["key"].encode()
        assert (drivers.hash("java.default", key) & 0x7FFFFFFF) == row["murmur2_published"]
        assert drivers.partition("java.default", 6, key) == row["java_partition"]
        assert drivers.partition("librdkafka.consistent", 6, key) == row["librdkafka_consistent_partition"]


def test_verify_vectors_detects_a_tampered_expectation(drivers, repo_root):
    data = load_vectors(repo_root / "fixtures" / "vectors" / "reference_vectors.json")
    row = data["confluent_table"]["rows"][0]
    row["java_partition"] = (row["java_partition"] + 1) % 6
    result = verify_vectors(data, drivers)
    assert result["ok"] is False
    assert any("java.default partition@6" in f["context"] for f in result["failures"])
