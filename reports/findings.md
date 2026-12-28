# keywake findings (v0.1.0)

This is the narrative companion to the generated evidence in `reports/` and the method in `docs/methodology.md`. All numbers come from `experiments/run_all.py` against the pinned runtime: Temurin JDK 21.0.13.1+2 with kafka-clients 3.9.2, Node 22.24.0 with kafkajs 2.2.4, librdkafka 2.16.0 built from source, and kafka-python 3.0.13. No broker, Schema Registry or production data was used. Nothing here is hand-tuned; the checked-in reports are regenerated in CI and compared with `git diff --exit-code`.

## 1. What was tested

A producer migration is safe only if three things hold together: the new producer serializes the same logical key to the same bytes, routes those bytes to the same partition, and any later tombstone actually supersedes the old record. Keywake evaluates all three in one offline pass:

- **Encoders**: UTF-8, raw bytes, constant empty/null keys, fixed-width signed/unsigned integers (BE/LE) and Avro keys in the Confluent wire format (`0x00 | schema ID | Avro binary`) resolved against an explicit local schema-ID registry. The Avro encoder is cross-checked against `fastavro` in the tests.
- **Routing**: real upstream code from four client families — Java `BuiltInPartitioner.partitionForKey` + `Utils.murmur2`, KafkaJS `DefaultPartitioner` and `LegacyPartitioner`, librdkafka's exported `rd_kafka_msg_partitioner_*` callbacks, and kafka-python's `DefaultPartitioner` — plus pure-Python reference implementations for offline use.
- **Compaction**: a deterministic per-partition model of latest-value/tombstone compaction of the eventual clean state, following Kafka's `Cleaner.shouldRetainRecord` semantics (same partition, byte-exact key, tombstone removed after delete retention, keyless records dropped). Each key is exercised as old write → new tombstone and old write → new update.

## 2. Findings

### 2.1 Java-compatible partitioners agree on all 100,000 keys

The benchmark routes 100,000 deterministic keys (55,000 UTF-8, 25,000 big/little-endian int32, 15,000 int64, 10,000 Avro) at nine partition counts (1, 2, 3, 6, 7, 12, 24, 48, 256) — 6.3 million routing decisions.

| Implementation | Mismatches vs `java.default` (all partition counts) |
|---|---:|
| `kafkajs.default` (KafkaJS ≥ 2.0 default) | 0 |
| `librdkafka.murmur2_random` | 0 |
| `kafka_python.default` | 0 |
| `ref.murmur2` (pure Python) | 0 |

So on this corpus the Java-compatible story is exact: murmur2 with `toPositive` (`& 0x7fffffff`, not `abs`) matches across Java, KafkaJS 2.x, librdkafka's recommended setting and kafka-python, for UTF-8, raw integers and Avro-framed bytes. That also means the passing control migration `java.default` → `kafkajs.default` is 100 % effective for tombstones at every partition count.

Sources: [`benchmark_100k.md`](benchmark_100k.md), [`benchmark_100k_partition_matrix.csv`](benchmark_100k_partition_matrix.csv), [`benchmark_100k.json`](benchmark_100k.json).

### 2.2 Partition changes from identical key bytes are the dominant same-serializer hazard

Same key bytes, different partitioner: a tombstone written after the migration lands in the wrong partition and is compacted away there, while the old value survives in the old partition.

| Old → new (same key bytes) | n=6 effective | n=12 effective | n=48 effective |
|---|---:|---:|---:|
| `java.default` → `librdkafka.consistent_random` (librdkafka default, CRC32) | 16.63 % | 8.41 % | 2.07 % |
| `librdkafka.consistent_random` → `librdkafka.murmur2_random` | 16.63 % | 8.41 % | 2.07 % |
| `kafkajs.legacy` → `kafkajs.default` | 16.66 % | 8.37 % | 2.04 % |
| `java.default` → `kafkajs.default` | 100 % | 100 % | 100 % |
| `java.default` → `librdkafka.murmur2_random` | 100 % | 100 % | 100 % |
| `java.default` → `kafka_python.default` | 100 % | 100 % | 100 % |

At 12 partitions, 91.59 % of keys move between Java murmur2 and librdkafka's default CRC32 (`consistent_random`), and 91.63 % move between KafkaJS's legacy and default partitioners. In both cases the effective-tombstone rate is essentially 1/n, the chance that two unrelated hashes collide. Selecting `partitioner=murmur2_random` in librdkafka or KafkaJS ≥ 2.0's `DefaultPartitioner` restores 100 % alignment in this benchmark.

Distribution diagnostics (`min`/`max` load and chi-square in the report) show no gross skew for any implementation; `kafkajs.legacy` and `librdkafka.consistent_random` spread keys about as evenly as murmur2 — they are just spread *differently*. Load balance is not a proxy for compatibility.

### 2.3 KafkaJS 2.0: the legacy partitioner diverges like an unrelated hash

KafkaJS's 2.0 migration guide warns that `LegacyPartitioner` (the old default, renamed in 2.0) can produce different partitions than the new Java-compatible `DefaultPartitioner`, fixing "a bug where in some circumstances a message with the same key would be distributed to different partitions when produced with KafkaJS and the Java client" (tulios/kafkajs issue #357). In our 100k-key benchmark the legacy partitioner mismatches Java-compatible murmur2 at:

| Partition count | 2 | 3 | 6 | 7 | 12 | 24 | 48 | 256 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `kafkajs.legacy` mismatches vs `java.default` | 50.38 % | 66.54 % | 83.34 % | 85.60 % | 91.63 % | 95.97 % | 97.97 % | 99.62 % |

Those rates track 1 − 1/n for independent uniform hashes (50 %, 66.7 %, 83.3 %, 85.7 %, 91.7 %, 95.8 %, 97.9 %, 99.6 %). On the 2,000-key `customer-NNNNNN` set, mismatch counts are exactly 1,681/2,000 at 6 partitions, 1,837/2,000 at 12 and 1,968/2,000 at 48. On 2,000 random binary keys of lengths 1–40 at 12 partitions the mismatch count is 1,827/2,000 (91.35 %), spread evenly across lengths (38–50 mismatches per 50-key length bucket), and 56 of 64 single-byte keys differ. The cause is in the implementation: `legacy/murmur2.js` uses JavaScript `Number` arithmetic (doubles lose low bits in the multiply chain) and a non-floored `length / 4` loop, whereas `default/murmur2.js` uses 64-bit `Long` arithmetic matching Java. The practical consequence is that this is not a rare "some keys" edge: for a service topic with 12 partitions, roughly 11 in 12 legacy-written records will not be reached by a post-upgrade tombstone. The fixture `kafkajs-2.0-legacy-to-default` (`customer-42`, 6 partitions) shows old partition 2 → new partition 3, tombstone ineffective, update stranded; the multi-key fixture `kafkajs-2.0-upgrade-service` has 7 of 8 keys failing and minimizes to one key.

This behaviour is known prior art (migration guide, issue #357). Keywake's contribution is the reproducible cross-implementation measurement and the compaction framing, not discovery of the bug.

### 2.4 librdkafka #4510: zero-length keys are not null keys

librdkafka issue #4510 reports that `consistent_random` (librdkafka's default) treats zero-length keys like missing keys, while `murmur2_random` hashes zero-length non-null keys and randomizes only `NULL` keys. The pinned 2.16.0 callbacks reproduce it:

| Partitioner (6 partitions) | Non-empty `customer-42` | Empty non-null `b""` | `NULL` key |
|---|---:|---:|---:|
| `librdkafka.consistent_random` | 5 | indeterminate (random) | indeterminate (random) |
| `librdkafka.murmur2_random` | 3 | 3 | indeterminate (random) |
| `librdkafka.murmur2` | 3 | 3 | 3 |
| `librdkafka.consistent` | 5 | 0 | 0 |

The table is backed by 64 repeated calls to the real C callbacks: `consistent_random` varied on empty keys and null keys; `murmur2_random` was constant 3 on empty keys and varied on null keys; `murmur2` was constant on both; `consistent` returned 0 on both. The same split appears in the `edge_cases.md` report for every implementation: KafkaJS (both partitioners), Java (`DefaultPartitioner` via `StickyPartitionCache`) and kafka-python randomize null keys but hash empty keys deterministically, while librdkafka's `consistent_random` randomizes both. In the fixture `librdkafka-empty-key-consistent-random-to-murmur2-random`, an empty-key tombstone after switching from the default to `murmur2_random` is therefore **indeterminate**: identical bytes, but the old producer's partition is a random draw, with a ~1/6 chance per key of colliding with the deterministic new partition under uniform routing.

The issue is known and open; maintainers acknowledged the inconsistency in the issue thread and marked it for a future major release. Keywake reproduces the behaviour on the pinned current release (2.16.0); it does not claim a new bug.

### 2.5 Serialized identity: small encoder changes break tombstones even when routing agrees

Three minimal fixtures isolate key-byte drift with the partitioner held constant:

- **Avro schema-ID bump** (`avro-schema-id-bump`): the same `CustomerKey` record under local schema IDs 1001 and 1002 produces `00000003e916637573746f6d65722d3432` vs `00000003ea16637573746f6d65722d3432`. Only the 4-byte Confluent schema ID prefix differs, yet the keys no longer match; the old value is stranded after compaction. In this case the partition also moved (3 → 2 at 6 partitions), but attribution is `key_bytes_changed` because byte identity already fails. This is an expected consequence of the Confluent wire format embedding the schema ID: a compatible schema re-registered under another ID (new subject/registry) is a different Kafka key.
- **Integer width change** (`int-width-change`): logical key 42 as `int32_be` (`0000002a`) vs `int64_be` (`000000000000002a`) — bytes differ, partitions differ (0 → 4), old value stranded.
- **Less common framing** is intentionally out of scope: Protobuf/JSON Schema wire formats and Schema Registry compatibility are not implemented; the same byte-drift logic applies to any framing change.

The clone/schema-ID scenario is well known from the wire-format documentation; keywake's value is catching it in the same pass as routing and compaction, with a minimized failing key.

### 2.6 Compaction: four provably ineffective tombstone causes, plus keyless and nondeterministic cases

The checked-in fixtures and their live results (`reports/fixture_results.md`) cover:

| Cause | Fixture | Old → new | Tombstone | Update |
|---|---|---|---|---|
| `partitioner_changed` | `kafkajs-2.0-legacy-to-default` | KafkaJS legacy → default, UTF-8 | ineffective (2 → 3) | stranded |
| `partitioner_changed` | `java-default-to-librdkafka-default` | Java murmur2 → librdkafka `consistent_random`, UTF-8 | ineffective (0 → 2) | stranded |
| `partition_count_changed` | `partition-count-6-to-12` | Java default 6 → 12 partitions, same key | ineffective (3 → 9) | stranded |
| `key_bytes_changed` | `avro-schema-id-bump` | Avro schema ID 1001 → 1002 | ineffective (3 → 2, bytes differ) | stranded |
| `key_bytes_changed` | `int-width-change` | `int32_be` → `int64_be` for 42 | ineffective (0 → 4, bytes differ) | stranded |
| `key_bytes_changed`, `tombstone_keyless` | `keyed-to-keyless-tombstone` | keyed UTF-8 → null-key encoder | ineffective; old value survives | stranded |
| `nondeterministic_routing` | `librdkafka-empty-key-consistent-random-to-murmur2-random` | empty key, `consistent_random` → `murmur2_random` | indeterminate (chance ~1/6) | indeterminate |
| none (control) | `java-to-kafkajs-default-pass` | Java → KafkaJS default, 7 keys incl. empty and multibyte | effective | superseded |

The compaction model makes two subtleties explicit (see `docs/methodology.md` §6):

1. **Keyless records do not survive a clean.** Modern Kafka `Cleaner.shouldRetainRecord` returns `false` for records without a key. A null-key tombstone therefore cannot delete a keyed record — the old value stays while the tombstone is dropped (`keyed-to-keyless-tombstone`). Conversely, an old null-key record is not a keyed value that a tombstone can supersede; keywake classifies it `not_applicable`/`old_key_keyless` (model unit tests cover this). Some online explanations say keyless records are always kept; our model follows current `Cleaner.java` and was not broker-tested.
2. **Updates strand old values too.** Same-bytes partition moves do not only break deletes: an update written after the migration lands in a different partition, so compaction keeps both the old and the new value for one logical key. Every ineffective-tombstone fixture here is also a stranded-update fixture.

### 2.7 Minimization and speed

`minimize_migration` greedily reduces keys while the failure persists and prunes unused local schemas. The 8-key `kafkajs-2.0-upgrade-service` fixture (7 failing keys) reduces to `customer-42`; the Avro fixture drops its unused schema 1099. On the development host a cold CLI process evaluating a minimized fixture (`python -m keywake.cli check … --format json`, including starting the Node or JVM worker) took about 0.1 s wall time; the in-process `check_migration` call after warm drivers is ~1–45 ms depending on backend. The live test asserts the cold CLI run stays under 5 s.

### 2.8 Reference vectors

`keywake verify-vectors` passes 1,057 checks across the 4 published Confluent rows (6 partitions) and 30 recorded vectors at 6 and 12 partitions. One detail worth recording: the Confluent article's "Murmur2 Hash" column is `toPositive(Utils.murmur2(key))`, not the signed int32 returned by `Utils.murmur2` (`my_key_2`: published 201,614,428 vs signed −1,945,869,220; `my_key_3`: 273,244,397 vs −1,874,239,251). Both values are stored in `fixtures/vectors/reference_vectors.json` and checked live, so anyone copying hash values from that table for a `toPositive`-less implementation is warned by the data.

## 3. Prior art and novelty limits

Keywake stands on well-documented prior art:

- **Confluent, "The Importance of Standardized Hashing Across Producers" (Aug 2023)** — explains the murmur2 vs CRC32 default split between Java and librdkafka clients, publishes the `my_key_1..4` table used here as an independent vector, and recommends `partitioner=murmur2_random`. Keywake reproduces this on 100k keys and adds tombstone consequences. Known behaviour; not novel.
- **KafkaJS 2.0.0 migration guide** and **tulios/kafkajs issue #357** — document the partitioner replacement and the JS/Java mismatch bug. Known; keywake quantifies the legacy partitioner's divergence and packages minimal migration fixtures.
- **confluentinc/librdkafka issue #4510** — documents the empty-key vs null-key inconsistency of `consistent_random`/`murmur2_random`. Known/open; keywake reproduces it live on librdkafka 2.16.0 and turns it into an indeterminate tombstone fixture.
- **Confluent Schema Registry serializer docs** — document `0x00 + schema ID + payload`; the schema-ID-bump hazard is a direct, known property of that format.
- **Apache Kafka design docs and `Cleaner.java`** — define partition-local compaction, tombstones, delete retention and dropping of keyless records. Modelled from documentation/source; not tested on a broker.
- **HeyUtils Kafka partition calculator** (and similar calculators such as codezup's) — single-key byte inspection, Murmur2/CRC32 routing, hash/partition test vectors. They do not check a producer migration or compaction.
- **hellpuffyt/partitionproof** — the closest adjacent project found in a bounded search: it reads exported keys and partitions from an existing topic, identifies which partitioners explain them, lists keys split across partitions and predicts which move if partitions are added. It does not serialize logical keys across encoders, run upstream partitioner implementations from four client stacks, model tombstones/compaction, or minimize failing migrations.

**Novelty statement (bounded):** in a bounded web/GitHub search we did not find an existing project that combines all four checks (logical → serialized key identity, live cross-client routing, compacted tombstone/update outcome, minimized migration fixture) in one offline workflow. This is an integration/measurement contribution; individual components are known, and absence of evidence in a bounded search is not proof of uniqueness. No upstream issue or PR was filed.

## 4. Success and kill criteria

| Proposal criterion | Result |
|---|---|
| Exercise 100,000 deterministic keys across ≥ 8 partition counts | **Met**: 100,000 keys × 9 partition counts × 7 implementations = 6.3 M routing decisions (`benchmark_100k.*`). |
| Reproduce documented KafkaJS migration and librdkafka edge cases | **Met**: KafkaJS legacy vs default mismatch rates and fixture; librdkafka #4510 empty/null distinction reproduced live with probes. |
| Demonstrate ≥ 3 independent causes of ineffective tombstones | **Met**: four provably ineffective causes (`partitioner_changed`, `partition_count_changed`, `key_bytes_changed`, `tombstone_keyless`), plus `nondeterministic_routing` (indeterminate) and `old_key_keyless` (n/a). |
| Match upstream deterministic partition results on every reference vector | **Met**: 1,057 live checks pass including the Confluent table and KafkaJS/crc32/fnv1a vectors; 1,813/1,813 offline gate recomputation checks also pass (`reports/gate.json`). |
| Minimal failing migration fixture in < 5 s after startup | **Met**: ~0.1–0.3 s cold CLI on the host (gate S5 records the latest measurement); `< 5 s` asserted in the live test suite and gate. |
| Kill: existing tooling already compares actual implementations and compacted outcomes | **Not triggered** in bounded search; `partitionproof` is adjacent (post-hoc split-key detection) but does not compare serialized key identity or model compaction. |
| Kill: findings collapse into CRC32 vs murmur2 | **Not triggered**: KafkaJS-legacy, schema-ID/int-width byte drift, partition-count change, keyless tombstones and nondeterministic null/empty routing are distinct causes. |
| Kill: serializer behaviour cannot be reproduced without external infrastructure | **Not triggered**: UTF-8, raw bytes, fixed-width ints and Avro/Confluent framing are reproduced offline and validated against `fastavro` and the published table. |

## 5. Limitations and what was not run

- **No broker and no real log cleaner.** The compaction model captures eventual fully-compacted state only; it ignores segments, the active segment, `delete.retention.ms` timing, transaction markers/LSO, headers, timestamps and `cleanup.policy=compact,delete` time retention.
- **Java null keys** are classified from `DefaultPartitioner` bytecode (`StickyPartitionCache`) and reported indeterminate; no Java producer is started to probe sticky batches. Keyed routing calls the exact static method `DefaultPartitioner` uses (`BuiltInPartitioner.partitionForKey`).
- **kafka-python** runs the real `DefaultPartitioner.partition` with a minimal read-only cluster-metadata stand-in; no network or broker metadata is used.
- **librdkafka** is built with optional TLS/SASL/compression/curl/syslog features disabled; the partitioner callbacks are unmodified upstream C. Randomness is sampled via repeated real calls, not modelled as a distribution.
- **Coverage gaps:** Protobuf/JSON Schema key framing, Kafka Connect converters, custom partitioners, `Murmur2` variants outside the pinned clients, Java's `UniformStickyPartitioner`/`RoundRobinPartitioner`, and broker-side compaction execution are not covered.
- **Chance-effective values** assume uniform independent random routing and are heuristics; the hard result is `indeterminate`.
- **Synthetic corpus:** 100,000 keys of six deterministic families at nine partition counts; rates are corpus-specific. Real key distributions and partition counts should be evaluated with the Python API.
- **Prior art:** search was bounded and targeted, not a systematic review; no maintainer confirmation was sought for the reproduced known issues.

## 6. Reproducing

```bash
uv sync --extra dev
scripts/setup_runtime.sh
uv run pytest -q                       # 194 tests: 143 offline + 51 live
uv run keywake verify-vectors          # 1,057 live checks
uv run python experiments/check_gate.py --check  # retroactive gate freshness
uv run python experiments/run_all.py   # regenerates fixtures/vectors and reports/*
```

Generated evidence: [`benchmark_100k.md`](benchmark_100k.md), [`benchmark_100k_partition_matrix.csv`](benchmark_100k_partition_matrix.csv), [`benchmark_100k.json`](benchmark_100k.json), [`fixture_results.md`](fixture_results.md), [`fixture_results.json`](fixture_results.json), [`edge_cases.md`](edge_cases.md), [`edge_cases.json`](edge_cases.json). Test counts are reported by the commands above and may change only with new tests.
