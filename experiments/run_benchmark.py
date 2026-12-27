#!/usr/bin/env python3
"""100,000-key cross-partitioner benchmark on the pinned live implementations.

Writes (deterministic, no wall-clock timestamps):
  reports/benchmark_100k.json
  reports/benchmark_100k_partition_matrix.csv
  reports/benchmark_100k.md
"""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from keywake import __version__  # noqa: E402
from keywake.keys import encode_key, normalize_schemas  # noqa: E402
from keywake.partitioners import PARTITIONERS  # noqa: E402
from keywake.workers import Drivers  # noqa: E402

PARTITION_COUNTS = [1, 2, 3, 6, 7, 12, 24, 48, 256]
IMPLEMENTATIONS = [
    "java.default",
    "kafkajs.default",
    "kafkajs.legacy",
    "librdkafka.murmur2_random",
    "librdkafka.consistent_random",
    "kafka_python.default",
    "ref.murmur2",
]
BASELINE = "java.default"
MIGRATIONS = [
    ("kafkajs.legacy", "kafkajs.default"),
    ("kafkajs.default", "kafkajs.legacy"),
    ("java.default", "kafkajs.default"),
    ("java.default", "librdkafka.consistent_random"),
    ("librdkafka.consistent_random", "kafkajs.default"),
    ("librdkafka.consistent_random", "librdkafka.murmur2_random"),
    ("java.default", "librdkafka.murmur2_random"),
    ("java.default", "kafka_python.default"),
]
SUMMARY_PARTITION_COUNTS = [6, 12, 48]


def build_corpus() -> tuple[list[bytes], dict[str, int]]:
    """100,000 deterministic, non-null, non-empty logical keys."""
    schemas = normalize_schemas(
        {
            "1001": {
                "type": "record",
                "name": "CustomerKey",
                "fields": [{"name": "id", "type": "string"}],
            }
        }
    )
    keys: list[bytes] = []
    composition: dict[str, int] = {}

    # 40,000 fixed-format UTF-8 keys: customer-000000 .. customer-039999
    for i in range(40_000):
        keys.append(f"customer-{i:06d}".encode())
    composition["utf8_customer"] = 40_000

    # 15,000 UTF-8 keys with varied byte lengths (18..34 bytes)
    for i in range(15_000):
        keys.append(f"event-{i:05d}-".encode() + b"a" * (i % 17))
    composition["utf8_event_varied_length"] = 15_000

    # 15,000 big-endian int64 keys (values spread over a 64-bit range)
    for i in range(15_000):
        keys.append(encode_key({"encoding": "int64_be"}, i * 7919 - 50_000_000))
    composition["int64_be"] = 15_000

    # 10,000 big-endian int32 keys
    for i in range(10_000):
        keys.append(encode_key({"encoding": "int32_be"}, (i * 1_000_003) % 2_000_000_000 - 1_000_000_000))
    composition["int32_be"] = 10_000

    # 10,000 little-endian int32 keys (same logical domain as int32_be above)
    for i in range(10_000):
        keys.append(encode_key({"encoding": "int32_le"}, (i * 1_000_003) % 2_000_000_000 - 1_000_000_000))
    composition["int32_le"] = 10_000

    # 10,000 Avro keys in Confluent wire format (local schema ID 1001)
    for i in range(10_000):
        keys.append(
            encode_key(
                {"encoding": "avro", "schema_id": 1001},
                {"id": f"cust-{i:05d}"},
                schemas,
            )
        )
    composition["avro_record_schema_id_1001"] = 10_000

    assert len(keys) == 100_000
    assert len(set(keys)) == 100_000
    return keys, composition


def distribution_stats(partitions: list[int], n: int) -> dict[str, float | int]:
    counts = [0] * n
    for p in partitions:
        counts[p] += 1
    expected = len(partitions) / n
    chi_square = sum((c - expected) ** 2 / expected for c in counts)
    return {
        "min_partition_count": min(counts),
        "max_partition_count": max(counts),
        "chi_square": round(chi_square, 3),
    }


def main() -> int:
    keys, composition = build_corpus()
    total = len(keys)
    results: list[dict[str, object]] = []
    pairwise: dict[str, dict[str, dict[str, int]]] = {}
    tombstone_rows: list[dict[str, object]] = []

    with Drivers() as drivers:
        for n in PARTITION_COUNTS:
            routed: dict[str, list[int]] = {}
            for impl in IMPLEMENTATIONS:
                parts = drivers.partition_many(impl, n, keys)
                if any(p is None for p in parts):
                    raise AssertionError(f"{impl}@{n} returned indeterminate for keyed corpus")
                routed[impl] = [int(p) for p in parts]  # type: ignore[arg-type]
            agreement_matrix: dict[str, dict[str, int]] = {}
            for impl in IMPLEMENTATIONS:
                agreement_matrix[impl] = {}
                for other in IMPLEMENTATIONS:
                    agreement_matrix[impl][other] = sum(
                        a == b for a, b in zip(routed[impl], routed[other])
                    )
            pairwise[str(n)] = agreement_matrix

            for impl in IMPLEMENTATIONS:
                mismatches = total - agreement_matrix[impl][BASELINE]
                stats = distribution_stats(routed[impl], n)
                results.append(
                    {
                        "partitioner": impl,
                        "partitions": n,
                        "keys": total,
                        "deterministic_results": total,
                        "mismatches_vs_java_default": mismatches,
                        "mismatch_rate_vs_java_default": round(mismatches / total, 6),
                        "agreement_rate_vs_java_default": round(1 - mismatches / total, 6),
                        **stats,
                    }
                )
            for old, new in MIGRATIONS:
                effective = agreement_matrix[old][new]
                tombstone_rows.append(
                    {
                        "old": old,
                        "new": new,
                        "partitions": n,
                        "same_key_bytes": True,
                        "effective_tombstones": effective,
                        "ineffective_tombstones": total - effective,
                        "effective_rate": round(effective / total, 6),
                    }
                )

        driver_versions = {
            impl: drivers.info_for(impl)["driver"] for impl in IMPLEMENTATIONS
        }

    reports = ROOT / "reports"
    reports.mkdir(parents=True, exist_ok=True)

    data = {
        "format": "keywake-benchmark-v1",
        "tool": {"name": "keywake", "version": __version__},
        "keys": total,
        "partition_counts": PARTITION_COUNTS,
        "baseline": BASELINE,
        "implementations": IMPLEMENTATIONS,
        "corpus": composition,
        "drivers": driver_versions,
        "results": results,
        "pairwise_agreement_counts": pairwise,
        "same_bytes_migration_tombstones": tombstone_rows,
    }
    (reports / "benchmark_100k.json").write_text(
        json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )

    csv_path = reports / "benchmark_100k_partition_matrix.csv"
    fieldnames = [
        "partitioner",
        "partitions",
        "keys",
        "deterministic_results",
        "mismatches_vs_java_default",
        "mismatch_rate_vs_java_default",
        "agreement_rate_vs_java_default",
        "min_partition_count",
        "max_partition_count",
        "chi_square",
    ]
    with csv_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        for row in results:
            writer.writerow(row)

    # ---- Markdown summary ----------------------------------------------------
    labels = {impl: PARTITIONERS[impl].label for impl in IMPLEMENTATIONS}
    lines: list[str] = []
    lines.append("# keywake 100,000-key partition matrix")
    lines.append("")
    lines.append(
        f"{total:,} deterministic keys encoded as UTF-8, fixed-width integers (int32/int64, "
        f"big/little endian) and Confluent-wire-format Avro, routed across "
        f"{len(PARTITION_COUNTS)} partition counts ({', '.join(str(n) for n in PARTITION_COUNTS)}) "
        f"by {len(IMPLEMENTATIONS)} pinned implementations. Baseline = `{BASELINE}`."
    )
    lines.append("")
    lines.append("## Corpus")
    lines.append("")
    lines.append("| Key family | Keys |")
    lines.append("|---|---:|")
    for name, count in composition.items():
        lines.append(f"| {name} | {count:,} |")
    lines.append("")
    lines.append("## Mismatch rate versus `java.default`")
    lines.append("")
    header = "| Partitioner | " + " | ".join(f"n={n}" for n in PARTITION_COUNTS) + " |"
    lines.append(header)
    lines.append("|---|" + "---:|" * len(PARTITION_COUNTS))
    lookup = {(r["partitioner"], r["partitions"]): r for r in results}
    for impl in IMPLEMENTATIONS:
        cells = []
        for n in PARTITION_COUNTS:
            r = lookup[(impl, n)]
            cells.append(
                f"{r['mismatches_vs_java_default']:,} ({r['mismatch_rate_vs_java_default'] * 100:.2f}%)"
            )
        lines.append(f"| `{impl}` | " + " | ".join(cells) + " |")
    lines.append("")
    lines.append("## Distribution diagnostics")
    lines.append("")
    lines.append("| Partitioner | n | min load | max load | chi-square (n-1 df) |")
    lines.append("|---|---:|---:|---:|---:|")
    for impl in IMPLEMENTATIONS:
        for n in SUMMARY_PARTITION_COUNTS:
            r = lookup[(impl, n)]
            lines.append(
                f"| `{impl}` | {n} | {r['min_partition_count']:,} | {r['max_partition_count']:,} | {r['chi_square']} |"
            )
    lines.append("")
    lines.append("## Same-bytes tombstone effectiveness (compaction probability per key)")
    lines.append("")
    lines.append(
        "Both producers serialize identical key bytes; a tombstone is effective exactly when the "
        "new partitioner routes a key to the same partition as the old one (deterministic keys)."
    )
    lines.append("")
    lines.append("| Old producer | New producer | " + " | ".join(f"n={n}" for n in SUMMARY_PARTITION_COUNTS) + " |")
    lines.append("|---|---|" + "---:|" * len(SUMMARY_PARTITION_COUNTS))
    t_lookup = {(r["old"], r["new"], r["partitions"]): r for r in tombstone_rows}
    for old, new in MIGRATIONS:
        cells = []
        for n in SUMMARY_PARTITION_COUNTS:
            r = t_lookup[(old, new, n)]
            cells.append(
                f"{r['effective_tombstones']:,} effective / {r['ineffective_tombstones']:,} stranded "
                f"({r['effective_rate'] * 100:.2f}%)"
            )
        lines.append(f"| `{old}` | `{new}` | " + " | ".join(cells) + " |")
    lines.append("")
    lines.append("## Pinned drivers")
    lines.append("")
    lines.append("| Partitioner | Label | Driver |")
    lines.append("|---|---|---|")
    for impl in IMPLEMENTATIONS:
        lines.append(
            f"| `{impl}` | {labels[impl]} | `{json.dumps(driver_versions[impl], sort_keys=True)}` |"
        )
    lines.append("")
    (reports / "benchmark_100k.md").write_text("\n".join(lines), encoding="utf-8")

    print(f"benchmark complete: {total} keys x {len(PARTITION_COUNTS)} partition counts x {len(IMPLEMENTATIONS)} impls")
    for impl in IMPLEMENTATIONS:
        r = lookup[(impl, 12)]
        print(f"  n=12 {impl:<32} mismatches vs java={r['mismatches_vs_java_default']:>6} ({r['mismatch_rate_vs_java_default']*100:6.2f}%)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
