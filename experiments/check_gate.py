#!/usr/bin/env python3
"""Recompute the retroactive gate from checked-in evidence (fail-closed).

Reads the checked-in evidence files, derives every observed value from their
rows (no expected counts/results are hardcoded), and writes reports/gate.json.
The only live measurement is S5's cold-CLI latency for the minimal KafkaJS
fixture; all other criteria are deterministic functions of checked-in evidence.

Usage:
  uv run python experiments/check_gate.py            # write reports/gate.json
  uv run python experiments/check_gate.py --check    # verify freshness only
  uv run python experiments/check_gate.py --root DIR # evaluate another checkout
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from keywake import __version__  # noqa: E402
from keywake.hashing import crc32, fnv1a, murmur2, to_positive  # noqa: E402
from keywake.keys import encode_key, normalize_schemas  # noqa: E402

REPORT_EVIDENCE = [
    "reports/benchmark_100k.json",
    "reports/fixture_results.json",
    "reports/edge_cases.json",
    "reports/findings.md",
    "fixtures/vectors/reference_vectors.json",
]

REQUIRED_MIGRATIONS = [
    "avro-schema-id-bump.json",
    "int-width-change.json",
    "java-default-to-librdkafka-default.json",
    "java-to-kafkajs-default-pass.json",
    "kafkajs-2.0-legacy-to-default.json",
    "kafkajs-2.0-upgrade-service.json",
    "keyed-to-keyless-tombstone.json",
    "librdkafka-empty-key-consistent-random-to-murmur2-random.json",
    "partition-count-6-to-12.json",
]

VECTOR_IMPLS = [
    "java.default",
    "kafkajs.default",
    "kafkajs.legacy",
    "librdkafka.murmur2_random",
    "librdkafka.murmur2",
    "librdkafka.consistent",
    "librdkafka.consistent_random",
    "librdkafka.fnv1a",
    "librdkafka.fnv1a_random",
    "kafka_python.default",
    "ref.murmur2",
    "ref.crc32_consistent",
    "ref.crc32_consistent_random",
]

JAVA_COMPATIBLE = [
    "java.default",
    "kafkajs.default",
    "librdkafka.murmur2_random",
    "librdkafka.murmur2",
    "kafka_python.default",
    "ref.murmur2",
]

CRC_DETERMINISTIC = ["librdkafka.consistent", "ref.crc32_consistent"]
CRC_RANDOM = ["librdkafka.consistent_random", "ref.crc32_consistent_random"]

MINIMAL_FIXTURE = "kafkajs-2.0-legacy-to-default.json"
S5_THRESHOLD_SECONDS = 5.0

CRITERIA_SOURCE = {
    "path": "proposals/batch-02-codex.md",
    "section": "§2 Keywake — Success and kill criteria",
    "proposal_lines": "165-179",
}


class GateEvidenceError(RuntimeError):
    """Raised when an evidence file is missing, malformed or unusable."""


def expected_paths(root: Path) -> list[str]:
    paths = list(REPORT_EVIDENCE)
    for name in REQUIRED_MIGRATIONS:
        rel = f"fixtures/migrations/{name}"
        if rel not in paths:
            paths.append(rel)
    migrations = root / "fixtures" / "migrations"
    if migrations.is_dir():
        for path in sorted(migrations.glob("*.json")):
            rel = path.relative_to(root).as_posix()
            if rel not in paths:
                paths.append(rel)
    return paths


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class Evidence:
    """In-memory evidence bundle; hashes and parsed rows come from one read."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.raw: dict[str, bytes] = {}
        self.hashes: dict[str, str] = {}
        self.missing: list[str] = []
        self._json_cache: dict[str, Any] = {}
        for rel in expected_paths(root):
            path = root / rel
            if not path.is_file():
                self.missing.append(rel)
                continue
            data = path.read_bytes()
            self.raw[rel] = data
            self.hashes[rel] = sha256_bytes(data)

    def text(self, rel: str) -> str:
        if rel not in self.raw:
            raise GateEvidenceError(f"missing evidence: {rel}")
        try:
            return self.raw[rel].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise GateEvidenceError(f"invalid UTF-8 in {rel}: {exc}") from exc

    def json(self, rel: str) -> Any:
        if rel not in self.raw:
            raise GateEvidenceError(f"missing evidence: {rel}")
        if rel not in self._json_cache:
            try:
                self._json_cache[rel] = json.loads(self.text(rel))
            except json.JSONDecodeError as exc:
                raise GateEvidenceError(f"invalid JSON in {rel}: {exc}") from exc
        return self._json_cache[rel]


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise GateEvidenceError(message)


def _benchmark_row(bench: dict[str, Any], impl: str, partitions: int) -> dict[str, Any]:
    for row in bench.get("results", []):
        if row.get("partitioner") == impl and int(row.get("partitions", -1)) == partitions:
            return row
    raise GateEvidenceError(f"benchmark missing row {impl}@{partitions}")


def _fixture_report(fixtures: dict[str, Any], filename: str) -> dict[str, Any]:
    for entry in fixtures.get("fixtures", []):
        if entry.get("fixture") == filename:
            report = entry.get("report")
            _require(isinstance(report, dict), f"fixture {filename} has no report")
            return report
    raise GateEvidenceError(f"fixture_results missing {filename}")


def _edge_rows(edge: dict[str, Any]) -> dict[str, dict[str, Any]]:
    rows = {}
    for row in edge.get("rows", []):
        impl = row.get("impl")
        _require(isinstance(impl, str), "edge_cases row without impl")
        rows[impl] = row
    return rows


def _librdkafka_4510(edge: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    rows = _edge_rows(edge)
    _require("librdkafka.consistent_random" in rows, "edge_cases missing consistent_random")
    _require("librdkafka.murmur2_random" in rows, "edge_cases missing murmur2_random")
    cr = rows["librdkafka.consistent_random"]
    m2r = rows["librdkafka.murmur2_random"]
    cr_probes = cr.get("probes") or {}
    m2r_probes = m2r.get("probes") or {}
    observed = {
        "consistent_random_empty_key": cr.get("empty_key"),
        "consistent_random_empty_key_varied": cr_probes.get("empty_key_varied"),
        "consistent_random_null_key": cr.get("null_key"),
        "consistent_random_null_key_varied": cr_probes.get("null_key_varied"),
        "murmur2_random_empty_key": m2r.get("empty_key"),
        "murmur2_random_empty_key_varied": m2r_probes.get("empty_key_varied"),
        "murmur2_random_null_key": m2r.get("null_key"),
        "murmur2_random_null_key_varied": m2r_probes.get("null_key_varied"),
    }
    reproduced = (
        cr.get("empty_key") is None
        and cr_probes.get("empty_key_varied") is True
        and cr.get("null_key") is None
        and cr_probes.get("null_key_varied") is True
        and isinstance(m2r.get("empty_key"), int)
        and not isinstance(m2r.get("empty_key"), bool)
        and 0 <= m2r["empty_key"] < int(m2r.get("partitions", 6))
        and m2r_probes.get("empty_key_varied") is False
        and m2r.get("null_key") is None
        and m2r_probes.get("null_key_varied") is True
    )
    return observed, reproduced


def _ineffective_causes(fixtures: dict[str, Any]) -> dict[str, list[str]]:
    by_cause: dict[str, set[str]] = {}
    for entry in fixtures.get("fixtures", []):
        filename = entry.get("fixture")
        report = entry.get("report") or {}
        for row in report.get("keys", []):
            if row.get("tombstone_outcome") != "ineffective":
                continue
            compaction = row.get("tombstone_compaction") or {}
            survives = (
                row.get("compacted_old_value_survives") is True
                and compaction.get("old_value_survives") is True
            )
            if not survives:
                continue
            for cause in row.get("tombstone_causes", []):
                by_cause.setdefault(cause, set()).add(str(filename))
    return {cause: sorted(fixtures_set) for cause, fixtures_set in sorted(by_cause.items())}


def criterion_s1(evidence: Evidence) -> tuple[dict[str, Any], bool]:
    bench = evidence.json("reports/benchmark_100k.json")
    keys = int(bench.get("keys", -1))
    partition_counts = sorted({int(value) for value in bench.get("partition_counts", [])})
    corpus = bench.get("corpus") or {}
    corpus_total = sum(int(value) for value in corpus.values())
    implementations = list(bench.get("implementations", []))
    results = list(bench.get("results", []))
    pairs = {(row.get("partitioner"), int(row.get("partitions", -1))) for row in results}
    expected_pairs = {
        (impl, count) for impl in implementations for count in partition_counts
    }
    deterministic_rows = sum(
        1
        for row in results
        if int(row.get("keys", -1)) == keys
        and int(row.get("deterministic_results", -1)) == keys
    )
    passed = (
        keys >= 100_000
        and len(partition_counts) >= 8
        and corpus_total == keys
        and len(results) > 0
        and deterministic_rows == len(results)
        and pairs == expected_pairs
    )
    observed = {
        "keys": keys,
        "distinct_partition_counts": len(partition_counts),
        "partition_counts": partition_counts,
        "corpus_total": corpus_total,
        "implementations": len(implementations),
        "result_rows": len(results),
        "deterministic_result_rows": deterministic_rows,
        "expected_grid_cells": len(expected_pairs),
        "covered_grid_cells": len(expected_pairs & pairs),
    }
    return observed, passed


def criterion_s2(evidence: Evidence) -> tuple[dict[str, Any], bool]:
    bench = evidence.json("reports/benchmark_100k.json")
    fixtures = evidence.json("reports/fixture_results.json")
    edge = evidence.json("reports/edge_cases.json")

    legacy_row = _benchmark_row(bench, "kafkajs.legacy", 12)
    legacy_keys = int(legacy_row["keys"])
    legacy_mismatches = int(legacy_row["mismatches_vs_java_default"])
    legacy_rate = legacy_mismatches / legacy_keys if legacy_keys else 0.0

    kjs_report = _fixture_report(fixtures, MINIMAL_FIXTURE)
    kjs_keys = [
        row
        for row in kjs_report.get("keys", [])
        if row.get("tombstone_outcome") == "ineffective"
        and row.get("key_bytes_equal") is True
        and "partitioner_changed" in row.get("tombstone_causes", [])
    ]
    kjs_fixture_ok = kjs_report.get("verdict") == "hazard" and bool(kjs_keys)

    lib_edge_observed, lib_edge_ok = _librdkafka_4510(edge)
    lib_report = _fixture_report(
        fixtures, "librdkafka-empty-key-consistent-random-to-murmur2-random.json"
    )
    lib_keys = [
        row
        for row in lib_report.get("keys", [])
        if row.get("key_bytes_equal") is True
        and row.get("old_partition") is None
        and isinstance(row.get("new_partition"), int)
        and row.get("tombstone_outcome") == "indeterminate"
        and "nondeterministic_routing" in row.get("tombstone_causes", [])
    ]
    lib_fixture_ok = lib_report.get("verdict") == "indeterminate" and bool(lib_keys)

    observed = {
        "kafkajs_fixture": {
            "fixture": MINIMAL_FIXTURE,
            "verdict": kjs_report.get("verdict"),
            "same_bytes_ineffective_partitioner_changed_keys": len(kjs_keys),
        },
        "kafkajs_legacy_benchmark_n12": {
            "mismatches": legacy_mismatches,
            "keys": legacy_keys,
            "rate": round(legacy_rate, 6),
        },
        "librdkafka_edge_cases": lib_edge_observed,
        "librdkafka_empty_key_fixture": {
            "verdict": lib_report.get("verdict"),
            "indeterminate_identical_bytes_keys": len(lib_keys),
        },
    }
    passed = kjs_fixture_ok and legacy_mismatches > 0 and lib_edge_ok and lib_fixture_ok
    return observed, passed


def criterion_s3(evidence: Evidence) -> tuple[dict[str, Any], bool]:
    fixtures = evidence.json("reports/fixture_results.json")
    by_cause = _ineffective_causes(fixtures)
    causes = sorted(by_cause)
    observed = {
        "independent_causes": len(causes),
        "causes": causes,
        "fixtures_by_cause": by_cause,
    }
    return observed, len(causes) >= 3


def _expected_vector_partition(
    impl: str,
    partitions: int,
    key: bytes | None,
    legacy_hash: int | None,
) -> int | None:
    if impl not in VECTOR_IMPLS:
        raise GateEvidenceError(f"unknown vector implementation: {impl}")
    if impl == "kafkajs.legacy":
        if key is None:
            return None
        if not isinstance(legacy_hash, int) or isinstance(legacy_hash, bool):
            raise GateEvidenceError("non-null vector missing integer kafkajs.legacy hash")
        return to_positive(legacy_hash) % partitions
    if impl in JAVA_COMPATIBLE:
        if key is None:
            if impl == "librdkafka.murmur2":
                return to_positive(murmur2(b"")) % partitions
            return None
        return to_positive(murmur2(key)) % partitions
    if impl in CRC_DETERMINISTIC:
        return crc32(key or b"") % partitions
    if impl in CRC_RANDOM:
        if key is None or len(key) == 0:
            return None
        return crc32(key) % partitions
    if impl == "librdkafka.fnv1a":
        return fnv1a(key or b"") % partitions
    if impl == "librdkafka.fnv1a_random":
        if key is None:
            return None
        return fnv1a(key) % partitions
    raise GateEvidenceError(f"no recomputation rule for {impl}")


def criterion_s4(evidence: Evidence) -> tuple[dict[str, Any], bool]:
    vectors = evidence.json("fixtures/vectors/reference_vectors.json")
    checks_total = 0
    failures: list[dict[str, Any]] = []

    def check(context: str, expected: Any, actual: Any) -> None:
        nonlocal checks_total
        checks_total += 1
        if expected != actual:
            failures.append({"context": context, "expected": expected, "actual": actual})

    table = vectors.get("confluent_table") or {}
    table_partitions = int(table.get("partitions", 6))
    table_rows = list(table.get("rows", []))
    for row in table_rows:
        key = str(row["key"]).encode("utf-8")
        signed = murmur2(key)
        check(f"confluent_table[{row['key']}].murmur2_signed", row.get("murmur2_signed"), signed)
        check(
            f"confluent_table[{row['key']}].murmur2_published",
            row.get("murmur2_published"),
            to_positive(signed),
        )
        check(f"confluent_table[{row['key']}].crc32", row.get("crc32"), crc32(key))
        check(
            f"confluent_table[{row['key']}].java_partition",
            row.get("java_partition"),
            to_positive(signed) % table_partitions,
        )
        check(
            f"confluent_table[{row['key']}].consistent_partition",
            row.get("librdkafka_consistent_partition"),
            crc32(key) % table_partitions,
        )

    schemas = normalize_schemas(vectors.get("schemas", {}))
    counts_seen: set[int] = set()
    recorded_vectors = list(vectors.get("vectors", []))
    for vector in recorded_vectors:
        vid = str(vector["id"])
        encoder = vector.get("encoder", {"encoding": vector["encoding"]})
        try:
            key = encode_key(encoder, vector.get("value"), schemas)
        except Exception as exc:  # fail-closed on malformed vector encoding
            checks_total += 1
            failures.append(
                {"context": f"vector[{vid}].encode", "expected": "encoding succeeds", "actual": str(exc)}
            )
            continue
        actual_hex = None if key is None else key.hex()
        check(f"vector[{vid}].key_hex", vector.get("key_hex"), actual_hex)
        stored_hashes = vector.get("hashes") or {}
        legacy_hash = stored_hashes.get("kafkajs.legacy")
        if key is not None:
            signed = murmur2(key)
            for impl, stored in stored_hashes.items():
                if impl == "kafkajs.legacy":
                    check(
                        f"vector[{vid}].hash.kafkajs.legacy_is_int",
                        isinstance(stored, int) and not isinstance(stored, bool),
                        True,
                    )
                    continue
                check(f"vector[{vid}].hash.{impl}", stored, signed)
            check(f"vector[{vid}].crc32", vector.get("crc32"), crc32(key))
            check(f"vector[{vid}].fnv1a", vector.get("fnv1a"), fnv1a(key))
        for count_str, expected_map in (vector.get("partitions") or {}).items():
            count = int(count_str)
            counts_seen.add(count)
            for impl in VECTOR_IMPLS:
                check(
                    f"vector[{vid}].partition.{impl}@{count}.present",
                    impl in expected_map,
                    True,
                )
            for impl, stored in expected_map.items():
                try:
                    expected = _expected_vector_partition(impl, count, key, legacy_hash)
                except GateEvidenceError as exc:
                    checks_total += 1
                    failures.append(
                        {
                            "context": f"vector[{vid}].partition.{impl}@{count}",
                            "expected": "recomputable",
                            "actual": str(exc),
                        }
                    )
                    continue
                check(f"vector[{vid}].partition.{impl}@{count}", stored, expected)

    passed = (
        len(table_rows) >= 4
        and len(recorded_vectors) >= 25
        and len(counts_seen) >= 2
        and checks_total > 0
        and not failures
    )
    observed = {
        "confluent_rows": len(table_rows),
        "recorded_vectors": len(recorded_vectors),
        "partition_counts": sorted(counts_seen),
        "checks_total": checks_total,
        "checks_passed": checks_total - len(failures),
        "mismatches": len(failures),
        "sample_mismatches": failures[:10],
    }
    return observed, passed


def measure_cold_cli_seconds(root: Path) -> dict[str, Any]:
    fixture = root / "fixtures" / "migrations" / MINIMAL_FIXTURE
    env = dict(os.environ)
    env.setdefault("KEYWAKE_RUNTIME", str(root / ".runtime"))
    started = time.monotonic()
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "keywake.cli", "check", str(fixture), "--format", "json"],
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
            cwd=str(root),
        )
        elapsed = time.monotonic() - started
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "returncode": None,
            "error": str(exc),
        }
    result: dict[str, Any] = {
        "elapsed_seconds": round(elapsed, 3),
        "returncode": proc.returncode,
    }
    try:
        report = json.loads(proc.stdout)
        result["verdict"] = report.get("verdict")
        keys = report.get("keys") or []
        result["causes"] = keys[0].get("tombstone_causes") if keys else None
        result["minimized_keys"] = len((report.get("minimized") or {}).get("keys", []))
    except (json.JSONDecodeError, TypeError, AttributeError) as exc:
        result["error"] = f"cold CLI did not emit JSON report: {exc}"
        result["stderr"] = proc.stderr[:300]
    return result


def criterion_s5(
    evidence: Evidence,
    measure_fn: Callable[[Path], dict[str, Any]],
) -> tuple[dict[str, Any], bool]:
    fixtures = evidence.json("reports/fixture_results.json")
    report = _fixture_report(fixtures, MINIMAL_FIXTURE)
    minimized = report.get("minimized") or {}
    minimized_keys = minimized.get("keys") or []
    minimized_failing = [
        entry.get("fixture")
        for entry in fixtures.get("fixtures", [])
        if (entry.get("report") or {}).get("verdict") in ("hazard", "indeterminate")
        and len(((entry.get("report") or {}).get("minimized") or {}).get("keys", [])) == 1
    ]
    structural = (
        report.get("verdict") == "hazard"
        and len(minimized_keys) == 1
        and len(report.get("keys", [])) >= 1
        and bool(minimized_failing)
    )
    measurement = measure_fn(evidence.root)
    elapsed = measurement.get("elapsed_seconds")
    timing_ok = (
        isinstance(elapsed, (int, float))
        and not isinstance(elapsed, bool)
        and 0 <= float(elapsed) < S5_THRESHOLD_SECONDS
    )
    cli_ok = (
        measurement.get("returncode") == 1
        and measurement.get("verdict") == "hazard"
        and measurement.get("causes") == ["partitioner_changed"]
        and measurement.get("minimized_keys") == 1
        and not measurement.get("error")
    )
    observed = {
        "fixture": MINIMAL_FIXTURE,
        "fixture_results_verdict": report.get("verdict"),
        "fixture_results_minimized_keys": len(minimized_keys),
        "minimized_failing_fixtures": len(minimized_failing),
        "cold_cli_returncode": measurement.get("returncode"),
        "cold_cli_verdict": measurement.get("verdict"),
        "cold_cli_causes": measurement.get("causes"),
        "cold_cli_minimized_keys": measurement.get("minimized_keys"),
        "elapsed_seconds": elapsed,
        "threshold_seconds": S5_THRESHOLD_SECONDS,
    }
    if measurement.get("error"):
        observed["error"] = measurement["error"]
    passed = structural and timing_ok and cli_ok
    return observed, passed


def kill_k1(evidence: Evidence) -> tuple[dict[str, Any], bool]:
    text = evidence.text("reports/findings.md")
    marker = "## 3. Prior art and novelty limits"
    start = text.find(marker)
    if start == -1:
        raise GateEvidenceError("reports/findings.md missing prior-art section")
    end = text.find("\n## ", start + len(marker))
    section = text[start:] if end == -1 else text[start:end]
    entries = len(re.findall(r"^- ", section, flags=re.MULTILINE))
    has_gap_statement = bool(re.search(r"\b(?:does not|do not)\b", section, re.IGNORECASE)) and (
        "compaction" in section.lower()
    )
    triggered = not (entries >= 3 and has_gap_statement)
    observed = {
        "prior_art_section_present": True,
        "prior_art_entries": entries,
        "documents_adjacent_tool_gap": has_gap_statement,
        "local_detection": (
            "checked-in prior-art review must list >=3 sources and explicitly state adjacent tools "
            "do not cover compaction/upstream implementation comparison; missing or thin evidence "
            "triggers the kill criterion conservatively"
        ),
    }
    return observed, triggered


def kill_k2(evidence: Evidence) -> tuple[dict[str, Any], bool]:
    fixtures = evidence.json("reports/fixture_results.json")
    bench = evidence.json("reports/benchmark_100k.json")
    edge = evidence.json("reports/edge_cases.json")
    by_cause = _ineffective_causes(fixtures)
    causes = sorted(by_cause)
    beyond = sorted(set(causes) - {"partitioner_changed"})
    legacy_row = _benchmark_row(bench, "kafkajs.legacy", 12)
    legacy_keys = int(legacy_row["keys"])
    legacy_rate = int(legacy_row["mismatches_vs_java_default"]) / legacy_keys if legacy_keys else 0.0
    _, librdkafka_4510_ok = _librdkafka_4510(edge)
    triggered = not (len(beyond) >= 2 and legacy_rate > 0 and librdkafka_4510_ok)
    observed = {
        "ineffective_causes": causes,
        "causes_beyond_partitioner_changed": beyond,
        "kafkajs_legacy_mismatch_rate_n12": round(legacy_rate, 6),
        "librdkafka_4510_reproduced": librdkafka_4510_ok,
    }
    return observed, triggered


def kill_k3(evidence: Evidence) -> tuple[dict[str, Any], bool]:
    vectors = evidence.json("fixtures/vectors/reference_vectors.json")
    fixtures = evidence.json("reports/fixture_results.json")
    schemas = normalize_schemas(vectors.get("schemas", {}))
    avro_vectors = [v for v in vectors.get("vectors", []) if v.get("encoding") == "avro"]
    avro_ok = 0
    for vector in avro_vectors:
        encoder = vector.get("encoder", {"encoding": vector["encoding"]})
        key = encode_key(encoder, vector.get("value"), schemas)
        if (None if key is None else key.hex()) == vector.get("key_hex"):
            avro_ok += 1

    fixture_rel = "fixtures/migrations/avro-schema-id-bump.json"
    cfg = evidence.json(fixture_rel)
    report = _fixture_report(fixtures, "avro-schema-id-bump.json")
    report_by_id = {row.get("id"): row for row in report.get("keys", [])}
    fixture_schemas = normalize_schemas(cfg.get("schemas", {}))
    fixture_keys = cfg.get("keys", [])
    fixture_ok = 0
    for key_spec in fixture_keys:
        row = report_by_id.get(key_spec.get("id"))
        if not row:
            continue
        old_bytes = encode_key(cfg["old"]["encoder"], key_spec.get("value"), fixture_schemas)
        new_bytes = encode_key(cfg["new"]["encoder"], key_spec.get("value"), fixture_schemas)
        old_hex = None if old_bytes is None else old_bytes.hex()
        new_hex = None if new_bytes is None else new_bytes.hex()
        if old_hex == row.get("old_key_hex") and new_hex == row.get("new_key_hex"):
            fixture_ok += 1

    triggered = not (
        len(avro_vectors) > 0
        and avro_ok == len(avro_vectors)
        and len(fixture_keys) > 0
        and fixture_ok == len(fixture_keys)
    )
    observed = {
        "avro_reference_vectors": len(avro_vectors),
        "avro_reference_vectors_reproduced_offline": avro_ok,
        "avro_schema_id_fixture_keys": len(fixture_keys),
        "avro_schema_id_fixture_keys_reproduced_offline": fixture_ok,
        "external_infrastructure_used": False,
    }
    return observed, triggered


def evaluate_gate(
    root: Path,
    measure_fn: Callable[[Path], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    measure = measure_fn or measure_cold_cli_seconds
    evidence = Evidence(root)
    errors: list[str] = []

    def run_criterion(
        cid: str,
        description: str,
        threshold: str,
        fn: Callable[[], tuple[dict[str, Any], bool]],
    ) -> dict[str, Any]:
        try:
            observed, passed = fn()
        except Exception as exc:
            message = f"{cid}: {exc}"
            if message not in errors:
                errors.append(message)
            observed = {"error": str(exc)}
            passed = False
        return {
            "id": cid,
            "description": description,
            "threshold": threshold,
            "observed": observed,
            "passed": bool(passed),
        }

    def run_kill(
        kid: str,
        description: str,
        fn: Callable[[], tuple[dict[str, Any], bool]],
    ) -> dict[str, Any]:
        try:
            observed, triggered = fn()
        except Exception as exc:
            message = f"{kid}: {exc}"
            if message not in errors:
                errors.append(message)
            observed = {"error": str(exc)}
            triggered = True  # fail-closed: cannot rule out a kill criterion
        return {
            "id": kid,
            "description": description,
            "observed": observed,
            "triggered": bool(triggered),
        }

    criteria = [
        run_criterion(
            "S1_100k_keys_8_partition_counts",
            "Exercise 100,000 deterministic keys across at least eight partition counts "
            "(proposal §2).",
            "keys >= 100000 AND distinct partition_counts >= 8 AND corpus_total == keys AND "
            "every implementation x partition_count grid cell has a result row AND every row "
            "reports deterministic_results == keys",
            lambda: criterion_s1(evidence),
        ),
        run_criterion(
            "S2_documented_client_edge_cases",
            "Reproduce the documented KafkaJS migration and librdkafka edge cases "
            "(proposal §2).",
            "kafkajs-2.0-legacy-to-default fixture is hazard with >=1 identical-bytes ineffective "
            "partitioner_changed tombstone AND benchmark kafkajs.legacy mismatch rate vs "
            "java.default at n=12 is > 0; librdkafka edge_cases show consistent_random empty key "
            "indeterminate+varied, murmur2_random empty key deterministic+stable, both null keys "
            "indeterminate+varied, AND the empty-key migration fixture is indeterminate/"
            "nondeterministic_routing",
            lambda: criterion_s2(evidence),
        ),
        run_criterion(
            "S3_three_independent_tombstone_causes",
            "Demonstrate at least three independent causes of ineffective tombstones "
            "(proposal §2).",
            "at least 3 distinct tombstone_causes labels on keys with tombstone_outcome == "
            "'ineffective' in live fixture_results reports, each backed by a key whose compacted "
            "old value survives (compacted_old_value_survives == true and "
            "tombstone_compaction.old_value_survives == true)",
            lambda: criterion_s3(evidence),
        ),
        run_criterion(
            "S4_reference_vectors_match",
            "Match upstream deterministic partition results on every reference vector "
            "(proposal §2).",
            "confluent_rows >= 4 AND recorded_vectors >= 25 AND >= 2 partition counts AND zero "
            "mismatches when recomputing key bytes, hashes, crc32/fnv1a, Confluent table values "
            "and every deterministic implementation's recorded partition for every vector",
            lambda: criterion_s4(evidence),
        ),
        run_criterion(
            "S5_minimal_fixture_under_5s",
            "Produce a minimal failing migration fixture in under five seconds after startup "
            "(proposal §2).",
            "fixture_results contains a minimal failing fixture (minimized_keys == 1, verdict "
            "hazard) AND a fresh cold CLI process evaluating "
            "kafkajs-2.0-legacy-to-default.json exits 1, reports hazard with cause "
            "partitioner_changed, minimized_keys == 1, and completes in < 5.0 s",
            lambda: criterion_s5(evidence, measure),
        ),
    ]
    kill_criteria = [
        run_kill(
            "K1_existing_tool_covers_workflow",
            "Kill if existing tooling already compares actual producer implementations and "
            "compacted outcomes (proposal §2).",
            lambda: kill_k1(evidence),
        ),
        run_kill(
            "K2_findings_collapse_to_crc32_murmur2",
            "Kill if all useful findings collapse into the familiar CRC32-versus-Murmur2 "
            "distinction (proposal §2).",
            lambda: kill_k2(evidence),
        ),
        run_kill(
            "K3_serializer_needs_external_infrastructure",
            "Kill if serializer behaviour cannot be reproduced accurately without external "
            "infrastructure (proposal §2).",
            lambda: kill_k3(evidence),
        ),
    ]

    all_success_passed = all(item["passed"] for item in criteria)
    kill_triggered = any(item["triggered"] for item in kill_criteria)
    fail_closed_triggered = bool(errors or evidence.missing)
    gate_passed = bool(all_success_passed and not kill_triggered and not fail_closed_triggered)

    return {
        "format": "keywake-gate-v1",
        "tool": {"name": "keywake", "version": __version__},
        "proposal": CRITERIA_SOURCE,
        "criteria": criteria,
        "kill_criteria": kill_criteria,
        "all_success_passed": all_success_passed,
        "kill_triggered": kill_triggered,
        "gate_passed": gate_passed,
        "fail_closed": True,
        "fail_closed_triggered": fail_closed_triggered,
        "errors": errors,
        "flags": {
            "evidence_complete": not evidence.missing,
            "all_success_passed": all_success_passed,
            "kill_triggered": kill_triggered,
            "fail_closed_policy": True,
            "fail_closed_triggered": fail_closed_triggered,
            "maintainer_or_adoption_clauses_in_gate": False,
            "external_adoption_required": False,
            "local_evidence_only": True,
            "runtime_required_for_s5_timing": True,
        },
        "evidence": {
            "algorithm": "sha256",
            "files": dict(sorted(evidence.hashes.items())),
            "missing": sorted(evidence.missing),
        },
    }


def canonical_for_freshness(doc: dict[str, Any]) -> dict[str, Any]:
    """Drop only the volatile S5 elapsed measurement; everything else must match."""
    canonical = json.loads(json.dumps(doc))
    for criterion in canonical.get("criteria", []):
        if criterion.get("id") == "S5_minimal_fixture_under_5s":
            observed = criterion.get("observed")
            if isinstance(observed, dict):
                observed.pop("elapsed_seconds", None)
    return canonical


def check_freshness(root: Path, fresh: dict[str, Any]) -> list[str]:
    gate_path = root / "reports" / "gate.json"
    issues: list[str] = []
    if not gate_path.is_file():
        return [f"missing checked-in gate file: {gate_path}"]
    try:
        stored = json.loads(gate_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return [f"cannot parse {gate_path}: {exc}"]
    if not isinstance(stored, dict):
        return ["checked-in gate.json is not a JSON object"]

    stored_files = (stored.get("evidence") or {}).get("files")
    fresh_files = fresh["evidence"]["files"]
    if stored_files != fresh_files:
        issues.append("evidence sha256 hashes are stale or tampered")
        stored_map = stored_files if isinstance(stored_files, dict) else {}
        for rel in sorted(set(stored_map) | set(fresh_files)):
            if stored_map.get(rel) != fresh_files.get(rel):
                issues.append(
                    f"evidence hash mismatch {rel}: "
                    f"checked_in={stored_map.get(rel)} fresh={fresh_files.get(rel)}"
                )
    if (stored.get("evidence") or {}).get("missing") != fresh["evidence"]["missing"]:
        issues.append("evidence.missing differs from fresh evaluation")
    if stored.get("gate_passed") is not True:
        issues.append("checked-in gate.json gate_passed is not true")
    if fresh.get("gate_passed") is not True:
        issues.append("fresh gate evaluation gate_passed is not true")
    if canonical_for_freshness(stored) != canonical_for_freshness(fresh):
        issues.append("gate.json is stale or tampered: recomputed fields differ")
        for top_key in sorted(set(stored) | set(fresh)):
            if top_key == "criteria":
                continue
            if stored.get(top_key) != fresh.get(top_key):
                issues.append(f"differs: {top_key}")
        for old_item, new_item in zip(stored.get("criteria", []), fresh.get("criteria", [])):
            if canonical_for_freshness({"criteria": [old_item]}) != canonical_for_freshness(
                {"criteria": [new_item]}
            ):
                issues.append(f"differs: criterion {new_item.get('id')}")
    s5 = None
    for criterion in stored.get("criteria", []):
        if criterion.get("id") == "S5_minimal_fixture_under_5s":
            s5 = criterion
            break
    if s5 is None:
        issues.append("checked-in gate.json lacks S5 criterion")
    else:
        elapsed = (s5.get("observed") or {}).get("elapsed_seconds")
        if not (
            isinstance(elapsed, (int, float))
            and not isinstance(elapsed, bool)
            and 0 <= float(elapsed) < S5_THRESHOLD_SECONDS
        ):
            issues.append(f"checked-in S5 elapsed_seconds is invalid: {elapsed!r}")
    return issues


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=ROOT,
        help="checkout directory containing reports/ and fixtures/ (default: this repo)",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="verify reports/gate.json is fresh; do not rewrite it",
    )
    args = parser.parse_args(argv)
    root = args.root.resolve()
    doc = evaluate_gate(root)
    if args.check:
        issues = check_freshness(root, doc)
        if issues:
            for issue in issues:
                print(f"GATE FRESHNESS FAIL: {issue}", file=sys.stderr)
            return 1
        print("gate freshness OK: evidence hashes and recomputed fields match reports/gate.json")
        return 0
    out = root / "reports" / "gate.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {out}")
    for criterion in doc["criteria"]:
        status = "PASS" if criterion["passed"] else "FAIL"
        print(f"  [{status}] {criterion['id']}")
    for kill in doc["kill_criteria"]:
        status = "TRIGGERED" if kill["triggered"] else "not triggered"
        print(f"  [kill {status}] {kill['id']}")
    print(f"gate_passed={doc['gate_passed']} fail_closed_triggered={doc['fail_closed_triggered']}")
    return 0 if doc["gate_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
