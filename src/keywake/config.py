"""Migration configuration loading and validation (fixture format)."""

from __future__ import annotations

import copy
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .keys import ENCODINGS, KeywakeError, default_key_id, normalize_schemas
from .partitioners import PARTITIONERS


@dataclass(frozen=True)
class ProducerSpec:
    label: str
    partitioner: str
    partitions: int
    encoder: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "producer": self.label,
            "partitioner": self.partitioner,
            "partitions": self.partitions,
            "encoder": copy.deepcopy(self.encoder),
        }


@dataclass(frozen=True)
class MigrationConfig:
    name: str
    description: str
    topic: str
    old: ProducerSpec
    new: ProducerSpec
    schemas: dict[int, dict[str, Any]]
    keys: tuple[dict[str, Any], ...]
    expected: dict[str, Any] | None = None

    def to_dict(self, *, include_expected: bool = True) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": self.name,
            "description": self.description,
            "topic": self.topic,
            "old": self.old.to_dict(),
            "new": self.new.to_dict(),
            "schemas": {str(sid): schema for sid, schema in sorted(self.schemas.items())},
            "keys": [copy.deepcopy(k) for k in self.keys],
        }
        if include_expected and self.expected is not None:
            out["expected"] = copy.deepcopy(self.expected)
        return out

    def with_keys(self, keys: list[dict[str, Any]], *, keep_expected: bool = False) -> MigrationConfig:
        return MigrationConfig(
            name=self.name,
            description=self.description,
            topic=self.topic,
            old=self.old,
            new=self.new,
            schemas=self.schemas,
            keys=tuple(copy.deepcopy(k) for k in keys),
            expected=copy.deepcopy(self.expected) if keep_expected else None,
        )


def _require_object(value: Any, where: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise KeywakeError(f"{where} must be a JSON object")
    return value


def _parse_producer(data: Any, side: str) -> ProducerSpec:
    obj = _require_object(data, side)
    partitioner = obj.get("partitioner")
    if not isinstance(partitioner, str) or partitioner not in PARTITIONERS:
        known = ", ".join(sorted(PARTITIONERS))
        raise KeywakeError(f"{side}.partitioner must be one of: {known} (got {partitioner!r})")
    partitions = obj.get("partitions")
    if isinstance(partitions, bool) or not isinstance(partitions, int) or partitions < 1:
        raise KeywakeError(f"{side}.partitions must be a positive integer")
    encoder = obj.get("encoder")
    if not isinstance(encoder, dict) or "encoding" not in encoder:
        raise KeywakeError(f"{side}.encoder must be an object with an 'encoding' field")
    encoding = encoder["encoding"]
    if encoding not in ENCODINGS:
        raise KeywakeError(
            f"{side}.encoder.encoding must be one of {', '.join(ENCODINGS)} (got {encoding!r})"
        )
    if encoding == "avro":
        sid = encoder.get("schema_id")
        if isinstance(sid, bool) or not isinstance(sid, int):
            raise KeywakeError(f"{side}.encoder.schema_id must be an integer for avro keys")
    label = obj.get("producer", partitioner)
    if not isinstance(label, str):
        raise KeywakeError(f"{side}.producer must be a string")
    return ProducerSpec(label=label, partitioner=partitioner, partitions=partitions, encoder=copy.deepcopy(encoder))


def parse_config(data: Any) -> MigrationConfig:
    """Validate and normalize a migration fixture/config object."""
    obj = _require_object(data, "migration config")
    name = obj.get("name")
    if not isinstance(name, str) or not name.strip():
        raise KeywakeError("migration config requires a non-empty 'name'")
    description = obj.get("description", "")
    if not isinstance(description, str):
        raise KeywakeError("'description' must be a string")
    topic = obj.get("topic", "keywake")
    if not isinstance(topic, str) or not topic:
        raise KeywakeError("'topic' must be a non-empty string")
    old = _parse_producer(obj.get("old"), "old")
    new = _parse_producer(obj.get("new"), "new")

    raw_schemas = obj.get("schemas", {})
    if raw_schemas is None:
        raw_schemas = {}
    if not isinstance(raw_schemas, dict):
        raise KeywakeError("'schemas' must be an object mapping local schema IDs to Avro schemas")
    schemas = normalize_schemas(raw_schemas)
    for side, spec in (("old", old), ("new", new)):
        if spec.encoder["encoding"] == "avro":
            sid = spec.encoder["schema_id"]
            if sid not in schemas:
                raise KeywakeError(
                    f"{side}.encoder references local schema ID {sid}, which is not defined in 'schemas'"
                )

    raw_keys = obj.get("keys")
    if not isinstance(raw_keys, list) or not raw_keys:
        raise KeywakeError("'keys' must be a non-empty list of logical keys")
    keys: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for index, item in enumerate(raw_keys):
        if not isinstance(item, dict) or "value" not in item:
            raise KeywakeError(f"keys[{index}] must be an object with a 'value' field")
        value = item["value"]
        key_id = item.get("id", default_key_id(value))
        if not isinstance(key_id, str) or not key_id:
            raise KeywakeError(f"keys[{index}].id must be a non-empty string")
        if key_id in seen_ids:
            raise KeywakeError(f"duplicate logical key id {key_id!r}")
        seen_ids.add(key_id)
        normalized = {"id": key_id, "value": copy.deepcopy(value)}
        if "note" in item:
            if not isinstance(item["note"], str):
                raise KeywakeError(f"keys[{index}].note must be a string")
            normalized["note"] = item["note"]
        keys.append(normalized)

    expected = obj.get("expected")
    if expected is not None and not isinstance(expected, dict):
        raise KeywakeError("'expected' must be an object when present")

    return MigrationConfig(
        name=name,
        description=description,
        topic=topic,
        old=old,
        new=new,
        schemas=schemas,
        keys=tuple(keys),
        expected=copy.deepcopy(expected),
    )


def load_config(path: str | Path) -> MigrationConfig:
    """Load a migration config from a JSON file."""
    p = Path(path)
    try:
        text = p.read_text(encoding="utf-8")
    except OSError as exc:
        raise KeywakeError(f"cannot read migration config {p}: {exc}") from exc
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise KeywakeError(f"invalid JSON in {p}: {exc}") from exc
    return parse_config(data)
