"""Deterministic model of Kafka per-partition log compaction.

Semantics modelled (see docs/methodology.md for sources and limits):

* Compaction is partition-local. Two records can only supersede one another
  when they are in the same partition *and* have identical serialized key
  bytes.
* For each (partition, key bytes), the record with the highest offset wins.
* A record with a ``None`` value is a tombstone. After ``delete.retention.ms``
  has elapsed, the tombstone itself is removed; the prior value for that key
  is already gone in that case. With ``expire_tombstones=False`` the tombstone
  marker is retained (the state right after the first cleaning pass).
* Records with a null key do not take part in compaction. Modern Kafka's
  ``Cleaner.shouldRetainRecord`` returns ``false`` for keyless records
  (``stats.invalidMessage()``), so a full cleaning pass drops them. They are
  neither able to supersede a keyed record nor can a keyless tombstone delete
  one.

This is a bounded, broker-free model: it ignores segments, the active
(uncleaned) segment, delete-retention timing, transaction markers/LSO,
headers, timestamps and compaction of keys that only exist in the clean
section. It models the eventual fully-compacted state, not intermediate
states.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable


@dataclass(frozen=True)
class Record:
    offset: int
    partition: int
    key: bytes | None
    value: bytes | None  # None means tombstone

    @property
    def is_tombstone(self) -> bool:
        return self.value is None

    @property
    def is_keyless(self) -> bool:
        return self.key is None

    def to_dict(self) -> dict[str, Any]:
        return {
            "offset": self.offset,
            "partition": self.partition,
            "key_hex": None if self.key is None else self.key.hex(),
            "value": None if self.value is None else self.value.decode("utf-8", "replace"),
            "tombstone": self.is_tombstone,
        }


@dataclass(frozen=True)
class CompactionResult:
    remaining: tuple[Record, ...]
    dropped_superseded: int
    dropped_tombstones: int
    dropped_keyless: int

    def values_for_key(self, key: bytes, partition: int | None = None) -> tuple[Record, ...]:
        """Retained non-tombstone value records for ``key`` (optionally in one partition)."""
        return tuple(
            r
            for r in self.remaining
            if r.key == key
            and r.value is not None
            and (partition is None or r.partition == partition)
        )

    def tombstones_for_key(self, key: bytes) -> tuple[Record, ...]:
        return tuple(r for r in self.remaining if r.key == key and r.value is None)


def compact_records(records: Iterable[Record], *, expire_tombstones: bool = True) -> CompactionResult:
    """Return the fully compacted state of ``records``."""
    ordered = sorted(records, key=lambda r: r.offset)
    latest: dict[tuple[int, bytes], Record] = {}
    keyless = 0
    dropped_superseded = 0

    for record in ordered:
        if record.key is None:
            keyless += 1
            continue
        slot = (record.partition, record.key)
        if slot in latest:
            dropped_superseded += 1
        latest[slot] = record

    dropped_tombstones = 0
    remaining: list[Record] = []
    for record in latest.values():
        if record.value is None and expire_tombstones:
            dropped_tombstones += 1
            continue
        remaining.append(record)
    remaining.sort(key=lambda r: r.offset)

    return CompactionResult(
        remaining=tuple(remaining),
        dropped_superseded=dropped_superseded,
        dropped_tombstones=dropped_tombstones,
        dropped_keyless=keyless,
    )


class CompactedTopic:
    """Append-only in-memory topic that can be compacted on demand."""

    def __init__(self, name: str = "keywake") -> None:
        self.name = name
        self._records: list[Record] = []

    def produce(self, partition: int, key: bytes | None, value: bytes | None) -> Record:
        record = Record(offset=len(self._records), partition=partition, key=key, value=value)
        self._records.append(record)
        return record

    @property
    def records(self) -> tuple[Record, ...]:
        return tuple(self._records)

    def compact(self, *, expire_tombstones: bool = True) -> CompactionResult:
        return compact_records(self._records, expire_tombstones=expire_tombstones)
