# Changelog

All notable changes to keywake are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-27

First public release: offline Kafka producer-migration checker for serialized key bytes, partition routing and compacted tombstone outcomes, evaluated against pinned upstream client code with no broker.

### Added

- **Logical key encoders**: UTF-8, raw hex bytes, constant `empty`/`null` keys, fixed-width signed/unsigned integers (`int32_be`, `int32_le`, `int64_be`, `int64_le`, `uint32_be`, `uint64_be`) and Confluent-wire-format Avro (`0x00 | schema ID | Avro binary`) with an explicit local schema-ID registry and a built-in Avro binary encoder (core Avro types, named types, defaults, unions).
- **Real partitioner drivers** with pinned, SHA256-verified runtimes built by `scripts/setup_runtime.sh`:
  - Apache Kafka Java client 3.9.2 (`BuiltInPartitioner.partitionForKey`, `Utils.murmur2`) on Temurin JDK 21.0.13.1+2;
  - KafkaJS 2.2.4 `DefaultPartitioner` and `LegacyPartitioner` on Node 22.24.0;
  - librdkafka 2.16.0 exported `rd_kafka_msg_partitioner_*` callbacks (built from source, loaded via ctypes);
  - kafka-python 3.0.13 `DefaultPartitioner`;
  - pure-Python reference partitioners (`ref.murmur2`, `ref.crc32_consistent`, `ref.crc32_consistent_random`, `ref.random`) for offline use.
- **Compaction model** (`keywake.compact`): partition-local latest-value/tombstone compaction of the eventual clean state, with keyless records dropped per modern Kafka `Cleaner`, tombstone retention toggle, and `CompactedTopic` helper.
- **Migration evaluation** (`keywake check`): per-key byte equality, deterministic/indeterminate routing, tombstone and update outcomes (`effective`/`superseded`, `ineffective`/`stranded`, `indeterminate`, `not_applicable`), cause attribution (`key_bytes_changed`, `partitioner_changed`, `partition_count_changed`, `tombstone_keyless`, `keyless_update`, `nondeterministic_routing`, `old_key_keyless`), compaction cross-check assertions, and greedy key minimization with unused-schema pruning.
- **CLI**: `encode`, `hash`, `partition`, `check` (text/JSON/CSV/Markdown, exit codes 0/1/2), `verify-vectors`, `drivers`; `--runtime` / `KEYWAKE_RUNTIME` override.
- **Fixtures**: 9 migration fixtures (8 failing/minimized or multi-key; 1 passing control) covering KafkaJS 2.0 legacy→default, Java→librdkafka default CRC32, partition-count 6→12, Avro schema-ID bump, int32→int64 width change, keyed→keyless tombstone, and librdkafka #4510 empty-key `consistent_random`→`murmur2_random`; 30 recorded reference vectors plus the published Confluent 6-partition table (with signed vs `toPositive` murmur2 distinction).
- **Evidence**: 100,000-key benchmark over 9 partition counts × 7 implementations (6.3 M routing decisions; JSON/CSV/Markdown), live fixture results, null/empty-key edge-case study with 64-call probes, and `reports/findings.md` with prior-art and novelty limits.
- **Tests**: 138 offline + 51 live (189 total, zero skips with runtime); fastavro cross-validation of the Avro encoder; offline validation of checked-in fixtures/vectors; `<5 s` cold-CLI minimal-fixture assertion.
- **CI**: GitHub Actions `unit` (offline tests + ruff) and `live` (pinned runtime cache/build, full tests, regenerate vectors/reports and assert `git diff --exit-code`).

### Findings (summary)

- Java-compatible partitioners (`java.default`, `kafkajs.default`, `librdkafka.murmur2_random`, `kafka_python.default`, `ref.murmur2`) agreed on all 100,000 keys at every tested partition count.
- KafkaJS `LegacyPartitioner` vs Java-compatible murmur2 mismatched on 91.63 % of 100,000 keys at 12 partitions (99.62 % at 256), close to the 1 − 1/n rate of unrelated hashes; post-upgrade same-bytes tombstones were effective for only 8.37 % of keys at 12 partitions.
- librdkafka default `consistent_random` (CRC32) vs Java moved 91.59 % of keys at 12 partitions; `murmur2_random` moved none.
- librdkafka #4510 reproduced on 2.16.0: `consistent_random` randomizes zero-length non-null keys; `murmur2_random`/`murmur2` hash them deterministically and `murmur2_random` randomizes only `NULL` keys.
- Four provably ineffective tombstone causes demonstrated by minimized fixtures (partitioner changed, partition count changed, serialized key bytes changed, keyless tombstone), plus indeterminate nondeterministic routing.

### Prior art and limitations

- Keywake integrates and reproduces known behaviour documented by Confluent's standardized-hashing article (2023), the KafkaJS 2.0 migration guide and tulios/kafkajs issue #357, confluentinc/librdkafka issue #4510 (still open; maintainers acknowledge it), the Confluent Schema Registry wire format, and Apache Kafka compaction docs/`Cleaner.java`. Partition calculators (HeyUtils et al.) and `hellpuffyt/partitionproof` are the closest adjacent tools; keywake does not claim new hash functions or new client bugs, and the novelty claim (integrated offline migration check) is bounded to a limited search.
- No Kafka broker, real log cleaner, Schema Registry, Protobuf/JSON Schema framing, Java sticky-producer probing or production data was used; compaction is a deterministic eventual-state model; random routing probabilities (`chance_effective`) are uniform-random heuristics and `indeterminate` is the hard result.

[0.1.0]: https://github.com/openbenchwork/keywake/releases/tag/v0.1.0
