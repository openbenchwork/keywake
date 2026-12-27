from __future__ import annotations

import pytest

from keywake.config import parse_config
from keywake.keys import KeywakeError
from keywake.migration import check_migration, evaluate_migration, minimize_migration
from keywake.workers import Drivers

REF_DRIVERS = Drivers()


@pytest.fixture(scope="module", autouse=True)
def close_ref_drivers():
    yield
    REF_DRIVERS.close()


def make_config(
    old_partitioner="ref.murmur2",
    new_partitioner="ref.murmur2",
    old_partitions=6,
    new_partitions=6,
    old_encoder=None,
    new_encoder=None,
    keys=None,
    schemas=None,
):
    return parse_config(
        {
            "name": "offline-case",
            "old": {
                "producer": "old",
                "partitioner": old_partitioner,
                "partitions": old_partitions,
                "encoder": old_encoder or {"encoding": "utf8"},
            },
            "new": {
                "producer": "new",
                "partitioner": new_partitioner,
                "partitions": new_partitions,
                "encoder": new_encoder or {"encoding": "utf8"},
            },
            "schemas": schemas or {},
            "keys": keys or [{"id": "k", "value": "my_key_1"}],
        }
    )


def test_partitioner_change_strands_tombstone_and_update():
    cfg = make_config(new_partitioner="ref.crc32_consistent")
    report = evaluate_migration(cfg, REF_DRIVERS)
    assert report["verdict"] == "hazard"
    row = report["keys"][0]
    assert row["key_bytes_equal"] is True
    assert (row["old_partition"], row["new_partition"]) == (0, 2)  # Confluent table
    assert row["tombstone_outcome"] == "ineffective"
    assert row["tombstone_causes"] == ["partitioner_changed"]
    assert row["compacted_old_value_survives"] is True
    assert row["tombstone_compaction"]["old_value_survives"] is True
    assert row["tombstone_compaction"]["tombstone_retained_after_delete_retention"] is False
    assert row["tombstone_compaction"]["remaining"] == [
        {
            "offset": 0,
            "partition": 0,
            "key_hex": "6d795f6b65795f31",
            "value": "old-value",
            "tombstone": False,
        }
    ]
    assert row["update_outcome"] == "stranded"
    assert row["update_old_value_survives"] is True
    assert len(row["update_compaction"]["remaining"]) == 2
    assert report["summary"]["tombstone_ineffective"] == 1
    assert report["summary"]["cause_counts"] == {"partitioner_changed": 1}


def test_partition_count_change_is_classified_separately():
    cfg = make_config(old_partitions=6, new_partitions=12, keys=[{"id": "k", "value": "customer-42"}])
    row = evaluate_migration(cfg, REF_DRIVERS)["keys"][0]
    assert (row["old_partition"], row["new_partition"]) == (3, 9)
    assert row["tombstone_causes"] == ["partition_count_changed"]
    assert row["update_causes"] == ["partition_count_changed"]


def test_partitioner_and_partition_count_change_lists_both_causes():
    cfg = make_config(
        new_partitioner="ref.crc32_consistent",
        old_partitions=6,
        new_partitions=12,
        keys=[{"id": "k", "value": "customer-42"}],
    )
    row = evaluate_migration(cfg, REF_DRIVERS)["keys"][0]
    assert set(row["tombstone_causes"]) == {"partitioner_changed", "partition_count_changed"}


def test_key_bytes_change_dominates_partition_mismatch():
    cfg = make_config(
        old_encoder={"encoding": "int32_be"},
        new_encoder={"encoding": "int64_be"},
        keys=[{"id": "n", "value": 42}],
    )
    row = evaluate_migration(cfg, REF_DRIVERS)["keys"][0]
    assert row["key_bytes_equal"] is False
    assert row["old_key_hex"] == "0000002a"
    assert row["new_key_hex"] == "000000000000002a"
    assert (row["old_partition"], row["new_partition"]) == (0, 4)
    assert row["tombstone_outcome"] == "ineffective"
    assert row["tombstone_causes"] == ["key_bytes_changed"]


def test_avro_schema_id_bump_changes_bytes_and_attribution_is_bytes():
    schemas = {"1001": "string", "1002": "string"}
    cfg = make_config(
        old_encoder={"encoding": "avro", "schema_id": 1001},
        new_encoder={"encoding": "avro", "schema_id": 1002},
        schemas=schemas,
        keys=[{"id": "k", "value": "customer-42"}],
    )
    row = evaluate_migration(cfg, REF_DRIVERS)["keys"][0]
    assert row["key_bytes_equal"] is False
    assert row["old_key_hex"] == "00000003e916637573746f6d65722d3432"
    assert row["new_key_hex"] == "00000003ea16637573746f6d65722d3432"
    # Only the 4-byte schema ID differs, yet both key bytes and partition change.
    assert (row["old_partition"], row["new_partition"]) == (3, 2)
    assert row["tombstone_outcome"] == "ineffective"
    # Attribution is by first failing layer: serialized identity, not routing.
    assert row["tombstone_causes"] == ["key_bytes_changed"]


def test_empty_key_with_randomizing_partitioner_is_indeterminate():
    cfg = make_config(
        old_partitioner="ref.crc32_consistent_random",
        new_partitioner="ref.crc32_consistent",
        old_encoder={"encoding": "empty"},
        new_encoder={"encoding": "empty"},
        keys=[{"id": "empty", "value": None}],
    )
    report = evaluate_migration(cfg, REF_DRIVERS)
    row = report["keys"][0]
    assert row["old_key_hex"] == "" and row["new_key_hex"] == ""
    assert row["key_bytes_equal"] is True
    assert row["old_partition"] is None
    assert row["new_partition"] == 0
    assert row["tombstone_outcome"] == "indeterminate"
    assert row["tombstone_causes"] == ["nondeterministic_routing"]
    assert row["chance_effective"] == pytest.approx(1 / 6)
    assert row["compacted_old_value_survives"] is None
    assert row["tombstone_compaction"] is None
    assert row["update_outcome"] == "indeterminate"
    assert report["verdict"] == "indeterminate"
    assert report["summary"]["tombstone_indeterminate"] == 1


def test_both_sides_random_chance_uses_partition_count():
    cfg = make_config(
        old_partitioner="ref.random",
        new_partitioner="ref.random",
        keys=[{"id": "k", "value": "customer-42"}],
    )
    row = evaluate_migration(cfg, REF_DRIVERS)["keys"][0]
    assert row["tombstone_outcome"] == "indeterminate"
    assert row["chance_effective"] == pytest.approx(1 / 6)


def test_keyed_old_to_keyless_tombstone_is_ineffective():
    cfg = make_config(
        new_encoder={"encoding": "null"},
        keys=[{"id": "k", "value": "customer-42"}],
    )
    row = evaluate_migration(cfg, REF_DRIVERS)["keys"][0]
    assert row["old_key_hex"] == "637573746f6d65722d3432"
    assert row["new_key_hex"] is None
    assert row["new_keyless"] is True
    assert row["new_partition"] is None
    assert row["tombstone_outcome"] == "ineffective"
    assert row["tombstone_causes"] == ["key_bytes_changed", "tombstone_keyless"]
    assert row["update_outcome"] == "stranded"
    assert row["update_causes"] == ["key_bytes_changed", "keyless_update"]
    assert row["compacted_old_value_survives"] is True
    assert row["tombstone_compaction"]["dropped_keyless"] == 1
    assert row["tombstone_compaction"]["remaining"][0]["value"] == "old-value"


def test_keyless_old_record_is_not_applicable_and_dropped_by_cleaner():
    cfg = make_config(
        old_encoder={"encoding": "null"},
        new_encoder={"encoding": "utf8"},
        keys=[{"id": "k", "value": "customer-42"}],
    )
    report = evaluate_migration(cfg, REF_DRIVERS)
    row = report["keys"][0]
    assert row["old_keyless"] is True
    assert row["tombstone_outcome"] == "not_applicable"
    assert row["update_outcome"] == "not_applicable"
    assert row["tombstone_causes"] == ["old_key_keyless", "key_bytes_changed"]
    assert row["compacted_old_value_survives"] is False
    assert row["tombstone_compaction"]["dropped_keyless"] == 1
    assert row["hazard"] is False
    assert report["verdict"] == "pass"
    assert report["summary"]["bytes_differ"] == 1


def test_passing_migration_reports_effective_and_superseded():
    cfg = make_config(keys=[{"id": "a", "value": "my_key_1"}, {"id": "b", "value": "customer-42"}])
    report = evaluate_migration(cfg, REF_DRIVERS)
    assert report["verdict"] == "pass"
    assert report["summary"]["hazards"] == 0
    assert report["summary"]["tombstone_effective"] == 2
    assert report["summary"]["update_superseded"] == 2
    for row in report["keys"]:
        assert row["tombstone_outcome"] == "effective"
        assert row["chance_effective"] == 1.0
        assert row["compacted_old_value_survives"] is False
        assert row["tombstone_compaction"]["remaining"] == []


def test_same_partitioner_and_partitions_reuses_one_routing_batch(monkeypatch):
    cfg = make_config(keys=[{"id": "a", "value": "x"}, {"id": "b", "value": "y"}])
    calls = []
    original = REF_DRIVERS.partition_many

    def spy(impl, partitions, keys):
        calls.append((impl, partitions, len(keys)))
        return original(impl, partitions, keys)

    monkeypatch.setattr(REF_DRIVERS, "partition_many", spy)
    evaluate_migration(cfg, REF_DRIVERS)
    assert calls == [("ref.murmur2", 6, 2)]


def test_minimizer_reduces_to_single_failing_key():
    # customer-0/1/11 agree between murmur2 and CRC32 at 6 partitions; customer-2 does not.
    keys = [
        {"id": "customer-0", "value": "customer-0"},
        {"id": "customer-1", "value": "customer-1"},
        {"id": "customer-2", "value": "customer-2"},
        {"id": "customer-11", "value": "customer-11"},
    ]
    cfg = make_config(new_partitioner="ref.crc32_consistent", keys=keys)
    report = check_migration(cfg, REF_DRIVERS, minimize=True)
    assert report["verdict"] == "hazard"
    assert report["summary"]["hazards"] == 1
    assert [k["id"] for k in report["minimized"]["keys"]] == ["customer-2"]
    assert report["minimized"]["verdict"] == "hazard"
    minimal_cfg = parse_config(report["minimized"]["config"])
    assert [k["id"] for k in minimal_cfg.keys] == ["customer-2"]


def test_minimizer_prunes_unused_avro_schemas_and_is_noop_when_passing():
    schemas = {"1001": "string", "1002": "string", "1099": "long"}
    cfg = make_config(
        old_encoder={"encoding": "avro", "schema_id": 1001},
        new_encoder={"encoding": "avro", "schema_id": 1002},
        schemas=schemas,
        keys=[{"id": "k", "value": "customer-42"}],
    )
    minimal, result = minimize_migration(cfg, REF_DRIVERS)
    assert result["verdict"] == "hazard"
    assert sorted(minimal.schemas) == [1001, 1002]

    passing = make_config(keys=[{"id": "a", "value": "my_key_1"}, {"id": "b", "value": "my_key_2"}])
    minimal_pass, pass_result = minimize_migration(passing, REF_DRIVERS)
    assert pass_result["verdict"] == "pass"
    assert len(minimal_pass.keys) == 2


def test_encoding_error_reports_key_id():
    schemas = {"1001": {"type": "record", "name": "K", "fields": [{"name": "id", "type": "int"}]}}
    cfg = make_config(
        old_encoder={"encoding": "avro", "schema_id": 1001},
        new_encoder={"encoding": "avro", "schema_id": 1001},
        schemas=schemas,
        keys=[{"id": "bad-key", "value": {"id": "not-an-int"}}],
    )
    with pytest.raises(KeywakeError, match="bad-key"):
        evaluate_migration(cfg, REF_DRIVERS)
