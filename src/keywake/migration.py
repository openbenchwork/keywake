"""Evaluate one producer migration across serialization, routing and compaction."""

from __future__ import annotations

import time
from dataclasses import replace
from typing import Any

from .compact import CompactedTopic
from .config import MigrationConfig
from .keys import KeywakeError, encode_key, encoder_description, preview_value

OLD_VALUE = b"old-value"
NEW_VALUE = b"new-value"

CAUSE_LABELS = {
    "key_bytes_changed": "serialized key bytes changed",
    "old_key_keyless": "old record has a null key",
    "tombstone_keyless": "new tombstone has a null key",
    "keyless_update": "new update has a null key",
    "partitioner_changed": "partitioner changed",
    "partition_count_changed": "partition count changed",
    "nondeterministic_routing": "nondeterministic routing",
}


def _partition_causes(cfg: MigrationConfig) -> list[str]:
    causes: list[str] = []
    if cfg.old.partitioner != cfg.new.partitioner:
        causes.append("partitioner_changed")
    if cfg.old.partitions != cfg.new.partitions:
        causes.append("partition_count_changed")
    if not causes:
        # Same deterministic partitioner and count but different partitions should
        # not happen; keep the report honest rather than emitting an empty cause list.
        causes.append("partitioner_changed")
    return causes


def _indeterminate_reason(side: str, partitioner: str, key: bytes | None, partitions: int) -> str:
    if key is None:
        return f"{side} {partitioner} routes null keys nondeterministically ({partitions} partitions)"
    return (
        f"{side} {partitioner} routes zero-length keys nondeterministically "
        f"({partitions} partitions)"
    )


def _chance_effective(
    old_part: int | None,
    new_part: int | None,
    old_partitions: int,
    new_partitions: int,
) -> float | None:
    """Probability that a uniform random side lands on the other side's partition."""
    if old_part is not None and new_part is None:
        return 1.0 / new_partitions
    if old_part is None and new_part is not None:
        return 1.0 / old_partitions
    if old_part is None and new_part is None:
        # Both sides uniform over the same partition space only when counts match.
        return 1.0 / new_partitions if old_partitions == new_partitions else None
    return None


def _compact_tombstone(
    old_bytes: bytes | None,
    new_bytes: bytes | None,
    old_part: int | None,
    new_part: int | None,
) -> dict[str, Any] | None:
    """Simulate old write followed by the new tombstone through the compaction model.

    Only deterministic routings are simulated; callers pass ``None`` for a side
    whose partition was not observed deterministically. Keyless records can be
    placed in an arbitrary partition because the cleaner drops them regardless.
    """
    if (old_bytes is not None and old_part is None) or (new_bytes is not None and new_part is None):
        return None
    topic = CompactedTopic()
    old_p = 0 if old_part is None else old_part
    new_p = 0 if new_part is None else new_part
    # Keyless records (key=None) can be placed arbitrarily: the cleaner drops them.
    topic.produce(old_p, old_bytes, OLD_VALUE)
    topic.produce(new_p, new_bytes, None)
    settled = topic.compact(expire_tombstones=True)
    old_survives = (
        bool(settled.values_for_key(old_bytes, old_p)) if old_bytes is not None else False
    )
    return {
        "old_value_survives": old_survives,
        "tombstone_retained_after_delete_retention": bool(
            settled.tombstones_for_key(new_bytes)
        )
        if new_bytes is not None
        else False,
        "dropped_keyless": settled.dropped_keyless,
        "dropped_superseded": settled.dropped_superseded,
        "dropped_tombstones": settled.dropped_tombstones,
        "remaining": [r.to_dict() for r in settled.remaining],
    }


def _compact_update(
    old_bytes: bytes | None,
    new_bytes: bytes | None,
    old_part: int | None,
    new_part: int | None,
) -> dict[str, Any] | None:
    """Simulate old write followed by a new non-tombstone update."""
    if (old_bytes is not None and old_part is None) or (new_bytes is not None and new_part is None):
        return None
    topic = CompactedTopic()
    old_p = 0 if old_part is None else old_part
    new_p = 0 if new_part is None else new_part
    topic.produce(old_p, old_bytes, OLD_VALUE)
    topic.produce(new_p, new_bytes, NEW_VALUE)
    settled = topic.compact(expire_tombstones=False)
    old_survives = False
    if old_bytes is not None:
        old_survives = any(
            r.key == old_bytes and r.partition == old_p and r.value == OLD_VALUE
            for r in settled.remaining
        )
    return {
        "old_value_survives": old_survives,
        "new_value_retained": any(
            r.key == new_bytes and r.partition == new_p and r.value == NEW_VALUE
            for r in settled.remaining
        )
        if new_bytes is not None
        else False,
        "dropped_keyless": settled.dropped_keyless,
        "dropped_superseded": settled.dropped_superseded,
        "remaining": [r.to_dict() for r in settled.remaining],
    }


def _evaluate_one(
    cfg: MigrationConfig,
    key_spec: dict[str, Any],
    old_bytes: bytes | None,
    new_bytes: bytes | None,
    old_part: int | None,
    new_part: int | None,
) -> dict[str, Any]:
    key_id = key_spec["id"]
    old_keyless = old_bytes is None
    new_keyless = new_bytes is None
    bytes_equal = old_bytes == new_bytes

    tombstone_model = _compact_tombstone(old_bytes, new_bytes, old_part, new_part)
    update_model = _compact_update(old_bytes, new_bytes, old_part, new_part)

    # ---- tombstone scenario: old value, then new tombstone ----
    if old_keyless:
        outcome = "not_applicable"
        causes = ["old_key_keyless"]
        if not bytes_equal:
            causes.append("key_bytes_changed")
        effective = "n/a"
        explanation = (
            "old record has a null key; Kafka log compaction drops keyless records, so there is "
            "no keyed value for a tombstone to supersede"
        )
        old_survives: bool | None = False
        chance: float | None = None
    elif new_keyless:
        outcome = "ineffective"
        causes = ["key_bytes_changed", "tombstone_keyless"]
        effective = "no"
        old_survives = True
        chance = 0.0
        explanation = (
            "new tombstone has a null key; the cleaner drops keyless records, so the keyed old "
            "value survives compaction"
        )
    elif not bytes_equal:
        outcome = "ineffective"
        causes = ["key_bytes_changed"]
        effective = "no"
        old_survives = True
        chance = 0.0
        explanation = (
            f"serialized key bytes differ (old {old_bytes.hex()}, new {new_bytes.hex()}); "
            "the tombstone cannot supersede the old key bytes in any partition"
        )
    elif old_part is None or new_part is None:
        outcome = "indeterminate"
        causes = ["nondeterministic_routing"]
        effective = "indeterminate"
        old_survives = None
        chance = _chance_effective(old_part, new_part, cfg.old.partitions, cfg.new.partitions)
        reasons = []
        if old_part is None:
            reasons.append(_indeterminate_reason("old", cfg.old.partitioner, old_bytes, cfg.old.partitions))
        if new_part is None:
            reasons.append(_indeterminate_reason("new", cfg.new.partitioner, new_bytes, cfg.new.partitions))
        explanation = (
            "key bytes are identical but routing is nondeterministic ("
            + "; ".join(reasons)
            + "); the tombstone only lands on the old record's partition by chance"
        )
    elif old_part == new_part:
        outcome = "effective"
        causes = []
        effective = "yes"
        old_survives = False
        chance = 1.0
        explanation = (
            f"identical key bytes and both producers route deterministically to partition "
            f"{old_part}; the tombstone supersedes the old value after compaction"
        )
    else:
        outcome = "ineffective"
        causes = _partition_causes(cfg)
        effective = "no"
        old_survives = True
        chance = 0.0
        if "partition_count_changed" in causes and "partitioner_changed" not in causes:
            explanation = (
                f"partition count changed ({cfg.old.partitions} -> {cfg.new.partitions}) with the "
                f"same key bytes and partitioner {cfg.old.partitioner}: old partition {old_part}, "
                f"new partition {new_part}; the tombstone lands in a different partition"
            )
        else:
            explanation = (
                f"partitioner changed ({cfg.old.partitioner} -> {cfg.new.partitioner}) with the "
                f"same key bytes: old partition {old_part}, new partition {new_part} "
                f"({cfg.old.partitions} / {cfg.new.partitions} partitions); the tombstone lands "
                "in a different partition"
            )

    if tombstone_model is not None and old_survives is not None:
        if tombstone_model["old_value_survives"] != old_survives:
            raise AssertionError(
                f"compaction model disagreement for key {key_id!r}: "
                f"outcome={outcome}, model={tombstone_model}"
            )
        if tombstone_model["tombstone_retained_after_delete_retention"]:
            raise AssertionError(f"tombstone unexpectedly retained for key {key_id!r}")

    # ---- update scenario: old value, then new non-tombstone value ----
    if old_keyless:
        update_outcome = "not_applicable"
        update_causes = ["old_key_keyless"]
        if not bytes_equal:
            update_causes.append("key_bytes_changed")
        update_explanation = "old record has a null key and is dropped by compaction; no keyed value to supersede"
        update_old_survives: bool | None = False
    elif new_keyless:
        update_outcome = "stranded"
        update_causes = ["key_bytes_changed", "keyless_update"]
        update_explanation = (
            "new update has a null key and is dropped by compaction; the keyed old value survives"
        )
        update_old_survives = True
    elif not bytes_equal:
        update_outcome = "stranded"
        update_causes = ["key_bytes_changed"]
        update_explanation = (
            "serialized key bytes differ, so the update is compacted as a different key and the "
            "old value survives alongside it"
        )
        update_old_survives = True
    elif old_part is None or new_part is None:
        update_outcome = "indeterminate"
        update_causes = ["nondeterministic_routing"]
        update_explanation = (
            "key bytes are identical but routing is nondeterministic; the update reaches the old "
            "record's partition only by chance"
        )
        update_old_survives = None
    elif old_part == new_part:
        update_outcome = "superseded"
        update_causes = []
        update_explanation = (
            f"identical key bytes and partition {old_part}; compaction keeps only the new value"
        )
        update_old_survives = False
    else:
        update_outcome = "stranded"
        update_causes = _partition_causes(cfg)
        update_explanation = (
            f"same key bytes route to different partitions (old {old_part}, new {new_part}); "
            "compaction keeps the old value in one partition and the new value in the other"
        )
        update_old_survives = True

    if update_model is not None and update_old_survives is not None:
        if update_model["old_value_survives"] != update_old_survives:
            raise AssertionError(
                f"update compaction model disagreement for key {key_id!r}: "
                f"outcome={update_outcome}, model={update_model}"
            )

    return {
        "id": key_id,
        "value_preview": preview_value(key_spec["value"]),
        "old_key_hex": None if old_bytes is None else old_bytes.hex(),
        "new_key_hex": None if new_bytes is None else new_bytes.hex(),
        "old_keyless": old_keyless,
        "new_keyless": new_keyless,
        "key_bytes_equal": bytes_equal,
        "old_partition": old_part,
        "new_partition": new_part,
        "old_partitions": cfg.old.partitions,
        "new_partitions": cfg.new.partitions,
        "routing_old": "deterministic" if old_part is not None else "indeterminate",
        "routing_new": "deterministic" if new_part is not None else "indeterminate",
        "tombstone_outcome": outcome,
        "tombstone_effective": effective,
        "tombstone_causes": causes,
        "chance_effective": chance,
        "compacted_old_value_survives": old_survives,
        "tombstone_compaction": tombstone_model,
        "update_outcome": update_outcome,
        "update_causes": update_causes,
        "update_old_value_survives": update_old_survives,
        "update_compaction": update_model,
        "explanation": explanation,
        "update_explanation": update_explanation,
        "hazard": outcome in ("ineffective", "indeterminate")
        or update_outcome in ("stranded", "indeterminate"),
    }


def _summarize(cfg: MigrationConfig, rows: list[dict[str, Any]]) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "keys": len(rows),
        "hazards": sum(1 for r in rows if r["hazard"]),
        "bytes_identical": sum(1 for r in rows if r["key_bytes_equal"]),
        "bytes_differ": sum(1 for r in rows if not r["key_bytes_equal"]),
        "routing_deterministic": sum(
            1 for r in rows if r["routing_old"] == "deterministic" and r["routing_new"] == "deterministic"
        ),
        "routing_indeterminate": sum(
            1 for r in rows if r["routing_old"] == "indeterminate" or r["routing_new"] == "indeterminate"
        ),
        "tombstone_effective": sum(1 for r in rows if r["tombstone_outcome"] == "effective"),
        "tombstone_ineffective": sum(1 for r in rows if r["tombstone_outcome"] == "ineffective"),
        "tombstone_indeterminate": sum(1 for r in rows if r["tombstone_outcome"] == "indeterminate"),
        "tombstone_not_applicable": sum(1 for r in rows if r["tombstone_outcome"] == "not_applicable"),
        "update_superseded": sum(1 for r in rows if r["update_outcome"] == "superseded"),
        "update_stranded": sum(1 for r in rows if r["update_outcome"] == "stranded"),
        "update_indeterminate": sum(1 for r in rows if r["update_outcome"] == "indeterminate"),
        "update_not_applicable": sum(1 for r in rows if r["update_outcome"] == "not_applicable"),
        "cause_counts": {},
    }
    cause_counts: dict[str, int] = {}
    for row in rows:
        for cause in sorted(set(row["tombstone_causes"]) | set(row["update_causes"])):
            cause_counts[cause] = cause_counts.get(cause, 0) + 1
    summary["cause_counts"] = dict(sorted(cause_counts.items()))
    if summary["tombstone_ineffective"] or summary["update_stranded"]:
        verdict = "hazard"
    elif summary["tombstone_indeterminate"] or summary["update_indeterminate"]:
        verdict = "indeterminate"
    else:
        verdict = "pass"
    summary["verdict"] = verdict
    return summary


def evaluate_migration(cfg: MigrationConfig, drivers: Any) -> dict[str, Any]:
    """Evaluate every logical key in ``cfg`` and return a structured report body."""
    old_impl, new_impl = cfg.old.partitioner, cfg.new.partitioner
    old_keys: list[bytes | None] = []
    new_keys: list[bytes | None] = []
    for index, key_spec in enumerate(cfg.keys):
        try:
            old_keys.append(encode_key(cfg.old.encoder, key_spec["value"], cfg.schemas))
            new_keys.append(encode_key(cfg.new.encoder, key_spec["value"], cfg.schemas))
        except KeywakeError as exc:
            raise KeywakeError(f"key[{index}] ({key_spec['id']!r}): {exc}") from exc

    if (old_impl, cfg.old.partitions) == (new_impl, cfg.new.partitions) and old_keys == new_keys:
        old_parts = drivers.partition_many(old_impl, cfg.old.partitions, old_keys)
        new_parts = old_parts
    else:
        old_parts = drivers.partition_many(old_impl, cfg.old.partitions, old_keys)
        new_parts = drivers.partition_many(new_impl, cfg.new.partitions, new_keys)

    rows = [
        _evaluate_one(cfg, key_spec, old_keys[i], new_keys[i], old_parts[i], new_parts[i])
        for i, key_spec in enumerate(cfg.keys)
    ]
    summary = _summarize(cfg, rows)
    impls = list(dict.fromkeys([old_impl, new_impl]))
    return {
        "name": cfg.name,
        "description": cfg.description,
        "topic": cfg.topic,
        "old": {
            **cfg.old.to_dict(),
            "encoder_description": encoder_description(cfg.old.encoder),
        },
        "new": {
            **cfg.new.to_dict(),
            "encoder_description": encoder_description(cfg.new.encoder),
        },
        "partitioners": [drivers.info_for(impl) for impl in impls],
        "summary": summary,
        "verdict": summary["verdict"],
        "keys": rows,
    }


def prune_unused_schemas(cfg: MigrationConfig) -> MigrationConfig:
    used: set[int] = set()
    for spec in (cfg.old, cfg.new):
        if spec.encoder.get("encoding") == "avro":
            used.add(spec.encoder["schema_id"])
    schemas = {sid: schema for sid, schema in cfg.schemas.items() if sid in used}
    return replace(cfg, schemas=schemas)


def minimize_migration(
    cfg: MigrationConfig, drivers: Any, *, already_evaluated: dict[str, Any] | None = None
) -> tuple[MigrationConfig, dict[str, Any]]:
    """Greedily remove keys while the migration keeps failing (1-minimal key subset)."""
    current = prune_unused_schemas(cfg.with_keys(list(cfg.keys), keep_expected=False))
    target_verdict = (already_evaluated or {}).get("verdict")
    if target_verdict is None:
        result = evaluate_migration(current, drivers)
        target_verdict = result["verdict"]
    else:
        result = already_evaluated
    if target_verdict == "pass":
        return current, result

    def still_fails(candidate: MigrationConfig) -> tuple[bool, dict[str, Any] | None]:
        res = evaluate_migration(candidate, drivers)
        if target_verdict == "hazard":
            return res["verdict"] == "hazard", res
        return res["verdict"] != "pass", res

    changed = True
    while changed and len(current.keys) > 1:
        changed = False
        index = 0
        while index < len(current.keys) and len(current.keys) > 1:
            candidate_keys = list(current.keys[:index]) + list(current.keys[index + 1 :])
            candidate = current.with_keys(candidate_keys)
            ok, res = still_fails(candidate)
            if ok and res is not None:
                current, result = candidate, res
                changed = True
            else:
                index += 1
    return current, result


def check_migration(
    cfg: MigrationConfig, drivers: Any, *, minimize: bool = True
) -> dict[str, Any]:
    """Evaluate a migration, optionally attach a minimized failing fixture and timing."""
    started = time.perf_counter()
    body = evaluate_migration(cfg, drivers)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    if minimize:
        m_started = time.perf_counter()
        minimal_cfg, minimal_result = minimize_migration(cfg, drivers, already_evaluated=body)
        body["minimized"] = {
            "verdict": minimal_result["verdict"],
            "keys": minimal_result["keys"],
            "elapsed_ms": round((time.perf_counter() - m_started) * 1000.0, 3),
            "config": minimal_cfg.to_dict(include_expected=False),
        }
    body["elapsed_ms"] = round(elapsed_ms, 3)
    return body
