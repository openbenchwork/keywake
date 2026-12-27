#!/usr/bin/env python3
"""Regenerate fixtures/vectors/reference_vectors.json from pinned live drivers.

The Confluent table values are transcribed from the published blog post and
asserted against the live drivers before writing. The remaining vectors are
recorded from the pinned implementations as executable regression fixtures;
they are not independent ground truth (see docs/methodology.md).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from keywake.hashing import crc32, fnv1a  # noqa: E402
from keywake.keys import encode_key, normalize_schemas  # noqa: E402
from keywake.vectors import HASH_IMPLS  # noqa: E402
from keywake.workers import Drivers  # noqa: E402

CONFLUENT_SOURCE = (
    "https://www.confluent.io/blog/standardized-hashing-across-java-and-non-java-producers/"
)
CONFLUENT_ROWS = [
    {
        "key": "my_key_1",
        "murmur2_published": 1322862588,
        "murmur2_signed": 1322862588,
        "java_partition": 0,
        "crc32": 2133006026,
        "librdkafka_consistent_partition": 2,
    },
    {
        "key": "my_key_2",
        "murmur2_published": 201614428,
        "murmur2_signed": -1945869220,
        "java_partition": 4,
        "crc32": 3861530480,
        "librdkafka_consistent_partition": 2,
    },
    {
        "key": "my_key_3",
        "murmur2_published": 273244397,
        "murmur2_signed": -1874239251,
        "java_partition": 5,
        "crc32": 2435676134,
        "librdkafka_consistent_partition": 2,
    },
    {
        "key": "my_key_4",
        "murmur2_published": 1336656080,
        "murmur2_signed": 1336656080,
        "java_partition": 2,
        "crc32": 256500293,
        "librdkafka_consistent_partition": 5,
    },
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
PARTITION_COUNTS = [6, 12]

SCHEMAS = {
    "1001": {
        "type": "record",
        "name": "CustomerKey",
        "fields": [{"name": "id", "type": "string"}],
    },
    "2000": "string",
}

VECTORS = [
    {"id": "confluent-my_key_1", "encoding": "utf8", "value": "my_key_1"},
    {"id": "confluent-my_key_2", "encoding": "utf8", "value": "my_key_2"},
    {"id": "confluent-my_key_3", "encoding": "utf8", "value": "my_key_3"},
    {"id": "confluent-my_key_4", "encoding": "utf8", "value": "my_key_4"},
    {"id": "customer-42", "encoding": "utf8", "value": "customer-42"},
    {"id": "empty-utf8", "encoding": "utf8", "value": ""},
    {"id": "len-1", "encoding": "utf8", "value": "a"},
    {"id": "len-2", "encoding": "utf8", "value": "ab"},
    {"id": "len-3", "encoding": "utf8", "value": "abc"},
    {"id": "len-4", "encoding": "utf8", "value": "abcd"},
    {"id": "len-5", "encoding": "utf8", "value": "abcde"},
    {"id": "len-6", "encoding": "utf8", "value": "abcdef"},
    {"id": "len-7", "encoding": "utf8", "value": "abcdefg"},
    {"id": "utf8-latin1", "encoding": "utf8", "value": "cust-é-42"},
    {"id": "utf8-cyrillic", "encoding": "utf8", "value": "ключ-42"},
    {"id": "utf8-cjk", "encoding": "utf8", "value": "顧客-42"},
    {"id": "utf8-emoji", "encoding": "utf8", "value": "🚀-42"},
    {"id": "utf8-long", "encoding": "utf8", "value": "customer-" + "x" * 100},
    {"id": "bytes-7", "encoding": "bytes", "value": "00010203040506"},
    {"id": "bytes-4-nonzero", "encoding": "bytes", "value": "ff00ff00"},
    {"id": "bytes-1-nul", "encoding": "bytes", "value": "00"},
    {"id": "int32-be-42", "encoding": "int32_be", "value": 42},
    {"id": "int32-le-42", "encoding": "int32_le", "value": 42},
    {"id": "int64-be-42", "encoding": "int64_be", "value": 42},
    {"id": "int64-le-neg7", "encoding": "int64_le", "value": -7},
    {"id": "int64-be-large", "encoding": "int64_be", "value": 1099511627776},
    {"id": "empty-encoder", "encoding": "empty", "value": None},
    {"id": "null-key", "encoding": "null", "value": None},
    {
        "id": "avro-record-1001",
        "encoding": "avro",
        "value": {"id": "customer-42"},
        "encoder": {"encoding": "avro", "schema_id": 1001},
    },
    {
        "id": "avro-string-2000",
        "encoding": "avro",
        "value": "customer-42",
        "encoder": {"encoding": "avro", "schema_id": 2000},
    },
]


def main() -> int:
    out_path = ROOT / "fixtures" / "vectors" / "reference_vectors.json"
    schemas = normalize_schemas(SCHEMAS)
    with Drivers() as drivers:
        # Verify the published table against live implementations before writing it.
        for row in CONFLUENT_ROWS:
            key = row["key"].encode("utf-8")
            signed = drivers.hash("java.default", key)
            assert signed == row["murmur2_signed"], row
            assert (signed & 0x7FFFFFFF) == row["murmur2_published"], row
            assert crc32(key) == row["crc32"], row
            assert drivers.partition("java.default", 6, key) == row["java_partition"], row
            assert (
                drivers.partition("librdkafka.consistent", 6, key)
                == row["librdkafka_consistent_partition"]
            ), row

        recorded = []
        for spec in VECTORS:
            encoder = spec.get("encoder", {"encoding": spec["encoding"]})
            key = encode_key(encoder, spec["value"], schemas)
            entry = {
                "id": spec["id"],
                "encoding": spec["encoding"],
                "value": spec["value"],
            }
            if "encoder" in spec:
                entry["encoder"] = spec["encoder"]
            entry["key_hex"] = None if key is None else key.hex()
            if key is not None:
                entry["hashes"] = {impl: drivers.hash(impl, key) for impl in HASH_IMPLS}
                entry["crc32"] = crc32(key)
                entry["fnv1a"] = fnv1a(key)
            entry["partitions"] = {}
            for count in PARTITION_COUNTS:
                entry["partitions"][str(count)] = {
                    impl: drivers.partition(impl, count, key) for impl in VECTOR_IMPLS
                }
            recorded.append(entry)

        data = {
            "format": "keywake-reference-vectors-v1",
            "provenance": {
                "confluent_table": {
                    "source": CONFLUENT_SOURCE,
                    "note": (
                        "Transcribed from the article's tables: the published 'Murmur2 Hash', Java "
                        "partition and CRC32 hash for 6 partitions. The article's Murmur2 Hash "
                        "column is Utils.murmur2 masked with toPositive (not the signed int32 "
                        "returned by Utils.murmur2), so both values are recorded: murmur2_published "
                        "= toPositive(signed) and murmur2_signed from live Java 3.9.2. The article "
                        "does not print CRC32 partitions; librdkafka_consistent_partition is "
                        "recorded from pinned librdkafka 2.16.0 consistent (CRC32 % 6)."
                    ),
                },
                "recorded_vectors": {
                    "generated_by": "experiments/make_reference_vectors.py",
                    "implementations": {
                        "java.default": "Temurin JDK 21.0.13.1+2 + kafka-clients 3.9.2",
                        "kafkajs.default/legacy": "Node v22.24.0 + kafkajs 2.2.4",
                        "librdkafka.*": "librdkafka 2.16.0 (built from source, minimal features)",
                        "kafka_python.default": "kafka-python 3.0.13",
                        "ref.*": "keywake 0.1.0 pure-Python reference implementations",
                    },
                    "note": (
                        "Recorded outputs of the pinned implementations for regression and "
                        "cross-language comparison; not independent ground truth. The Confluent "
                        "table above is the independent published reference."
                    ),
                },
            },
            "confluent_table": {"partitions": 6, "rows": CONFLUENT_ROWS},
            "schemas": SCHEMAS,
            "vectors": recorded,
        }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {out_path} ({len(recorded)} vectors)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
