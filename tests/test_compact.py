from __future__ import annotations

from keywake.compact import CompactedTopic, Record, compact_records

K = b"customer-42"
OTHER = b"customer-43"


def rec(offset, partition, key, value):
    return Record(offset=offset, partition=partition, key=key, value=value)


def test_tombstone_supersedes_in_same_partition():
    topic = CompactedTopic()
    topic.produce(3, K, b"v1")
    topic.produce(3, K, b"v2")
    topic.produce(3, K, None)
    result = topic.compact()
    assert result.remaining == ()
    assert result.dropped_superseded == 2
    assert result.dropped_tombstones == 1
    assert result.values_for_key(K) == ()


def test_tombstone_marker_retained_until_delete_retention():
    topic = CompactedTopic()
    topic.produce(3, K, b"v1")
    topic.produce(3, K, None)
    settled = topic.compact(expire_tombstones=False)
    assert len(settled.remaining) == 1
    assert settled.remaining[0].is_tombstone
    assert settled.values_for_key(K) == ()
    assert settled.dropped_superseded == 1
    assert settled.dropped_tombstones == 0


def test_tombstone_in_other_partition_strands_old_value():
    topic = CompactedTopic()
    topic.produce(2, K, b"old-value")
    topic.produce(3, K, None)
    settled = topic.compact()
    assert [r.to_dict() for r in settled.remaining] == [
        {"offset": 0, "partition": 2, "key_hex": K.hex(), "value": "old-value", "tombstone": False}
    ]
    assert settled.dropped_tombstones == 1
    assert len(settled.values_for_key(K, partition=2)) == 1


def test_tombstone_with_different_key_bytes_strands_old_value():
    topic = CompactedTopic()
    topic.produce(2, K, b"old-value")
    topic.produce(2, OTHER, None)
    settled = topic.compact()
    assert len(settled.values_for_key(K)) == 1
    assert settled.tombstones_for_key(OTHER) == ()


def test_newer_value_keeps_only_latest_in_partition():
    topic = CompactedTopic()
    topic.produce(0, K, b"v1")
    topic.produce(0, OTHER, b"other")
    topic.produce(0, K, b"v2")
    settled = topic.compact()
    assert [(r.offset, r.key, r.value) for r in settled.remaining] == [
        (1, OTHER, b"other"),
        (2, K, b"v2"),
    ]


def test_tombstone_then_new_value_removes_marker():
    topic = CompactedTopic()
    topic.produce(0, K, b"v1")
    topic.produce(0, K, None)
    topic.produce(0, K, b"v3")
    settled = topic.compact(expire_tombstones=False)
    assert [(r.offset, r.value) for r in settled.remaining] == [(2, b"v3")]
    assert settled.dropped_superseded == 2
    assert settled.dropped_tombstones == 0


def test_keyless_records_are_dropped_by_compaction():
    # Modern Kafka Cleaner.shouldRetainRecord returns false for records without a key.
    records = [
        rec(0, 0, None, b"keyless-value"),
        rec(1, 0, None, None),
        rec(2, 0, K, b"v1"),
        rec(3, 0, K, None),
    ]
    settled = compact_records(records)
    assert settled.remaining == ()
    assert settled.dropped_keyless == 2
    assert settled.dropped_superseded == 1
    assert settled.dropped_tombstones == 1


def test_compaction_is_partition_local_for_duplicate_key_bytes():
    # Same key bytes are independent values in different partitions; compaction
    # never merges them. A tombstone in partition 1 leaves partition 0 intact.
    topic = CompactedTopic()
    topic.produce(0, K, b"zero")
    topic.produce(1, K, b"one")
    topic.produce(1, K, None)
    settled = topic.compact()
    assert [(r.partition, r.value) for r in settled.remaining] == [(0, b"zero")]


def test_offsets_are_global_and_order_is_preserved():
    topic = CompactedTopic()
    a = topic.produce(2, OTHER, b"a")
    b = topic.produce(0, K, b"b")
    c = topic.produce(2, OTHER, b"c")
    assert (a.offset, b.offset, c.offset) == (0, 1, 2)
    settled = topic.compact()
    assert [r.offset for r in settled.remaining] == [1, 2]
