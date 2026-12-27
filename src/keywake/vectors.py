"""Verify live partitioner drivers against reference vectors."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .hashing import crc32 as py_crc32
from .hashing import fnv1a as py_fnv1a
from .keys import encode_key, normalize_schemas

JAVA_COMPATIBLE = [
    "java.default",
    "kafkajs.default",
    "librdkafka.murmur2",
    "librdkafka.murmur2_random",
    "kafka_python.default",
    "ref.murmur2",
]
HASH_IMPLS = ["java.default", "kafkajs.default", "kafkajs.legacy", "kafka_python.default", "ref.murmur2"]


def default_vectors_path() -> Path:
    repo_fixture = Path(__file__).resolve().parents[2] / "fixtures" / "vectors" / "reference_vectors.json"
    if repo_fixture.exists():
        return repo_fixture
    raise FileNotFoundError(
        "reference_vectors.json not found; pass an explicit path or run from a source checkout"
    )


def load_vectors(path: str | Path | None = None) -> dict[str, Any]:
    p = Path(path) if path else default_vectors_path()
    return json.loads(p.read_text(encoding="utf-8"))


def verify_vectors(data: dict[str, Any], drivers: Any) -> dict[str, Any]:
    """Run every vector check against live drivers. Returns a report with ``ok`` and failures."""
    failures: list[dict[str, Any]] = []
    checks = 0

    def check(context: str, expected: Any, actual: Any) -> None:
        nonlocal checks
        checks += 1
        if expected != actual:
            failures.append({"context": context, "expected": expected, "actual": actual})

    # ---- 1. Independently published Confluent table (6 partitions) ----
    table = data.get("confluent_table", {})
    partitions = table.get("partitions", 6)
    rows = table.get("rows", [])
    key_bytes = [row["key"].encode("utf-8") for row in rows]
    if rows:
        live: dict[tuple[str, int], list[int | None]] = {}
        impls = [
            "java.default",
            "kafkajs.default",
            "kafkajs.legacy",
            "librdkafka.murmur2",
            "librdkafka.murmur2_random",
            "librdkafka.consistent",
            "librdkafka.consistent_random",
            "kafka_python.default",
            "ref.murmur2",
        ]
        for impl in impls:
            live[(impl, partitions)] = drivers.partition_many(impl, partitions, key_bytes)
        for index, row in enumerate(rows):
            key = key_bytes[index]
            java_signed = drivers.hash("java.default", key)
            check(
                f"confluent_table[{row['key']}].java Utils.murmur2 signed hash",
                row["murmur2_signed"],
                java_signed,
            )
            check(
                f"confluent_table[{row['key']}].published Murmur2 Hash (= toPositive)",
                row["murmur2_published"],
                None if java_signed is None else java_signed & 0x7FFFFFFF,
            )
            if "kafkajs.default" in HASH_IMPLS:
                kjs_signed = drivers.hash("kafkajs.default", key)
                check(
                    f"confluent_table[{row['key']}].kafkajs.default murmur2 signed hash",
                    row["murmur2_signed"],
                    kjs_signed,
                )
            check(f"confluent_table[{row['key']}].crc32", row["crc32"], py_crc32(key))
            for impl in JAVA_COMPATIBLE:
                check(
                    f"confluent_table[{row['key']}].{impl} partition@{partitions}",
                    row["java_partition"],
                    live[(impl, partitions)][index],
                )
            check(
                f"confluent_table[{row['key']}].librdkafka.consistent partition@{partitions}",
                row["librdkafka_consistent_partition"],
                live[("librdkafka.consistent", partitions)][index],
            )

    # ---- 2. Recorded live vectors (multiple partition counts, edge-case keys) ----
    schemas = normalize_schemas(data.get("schemas", {}))
    for vector in data.get("vectors", []):
        vid = vector["id"]
        encoding = vector["encoding"]
        value = vector.get("value")
        encoder = vector.get("encoder", {"encoding": encoding})
        key = encode_key(encoder, value, schemas)
        check(
            f"vector[{vid}].key_hex",
            vector["key_hex"],
            None if key is None else key.hex(),
        )
        if "hashes" in vector and key is not None:
            for impl, expected in vector["hashes"].items():
                if impl not in HASH_IMPLS:
                    continue
                check(f"vector[{vid}].hash.{impl}", expected, drivers.hash(impl, key))
        if "crc32" in vector and key is not None:
            check(f"vector[{vid}].crc32", vector["crc32"], py_crc32(key))
        if "fnv1a" in vector and key is not None:
            check(f"vector[{vid}].fnv1a", vector["fnv1a"], py_fnv1a(key))
        for count_str, expected_map in vector.get("partitions", {}).items():
            count = int(count_str)
            for impl, expected in expected_map.items():
                check(
                    f"vector[{vid}].partition.{impl}@{count}",
                    expected,
                    drivers.partition(impl, count, key),
                )

    return {
        "ok": not failures,
        "checks": checks,
        "failures": failures,
        "confluent_rows": len(rows),
        "recorded_vectors": len(data.get("vectors", [])),
    }
