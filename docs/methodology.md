# keywake methodology

This document describes exactly what keywake computes, which upstream code runs, how outcomes are classified, how the compaction model is defined, and what is **not** modelled. All checked-in numbers are reproducible with `uv run python experiments/run_all.py` on the pinned runtime; nothing in `reports/` is hand-edited.

## 1. Scope

Keywake answers three questions for a proposed producer migration, offline and without a Kafka broker:

1. **Serialized identity** — does the new producer encode the same logical key into the same bytes?
2. **Routing identity** — do those bytes reach the same partition (same topic partition count and partitioner), and is the routing deterministic at all?
3. **Compacted outcome** — if the old producer wrote a value and the new producer later writes a tombstone (or an update), does compaction remove/supersede the old record, strand it in another partition, keep it under different key bytes, or is the result indeterminate?

It is a **migration test tool**, not a broker, a Schema Registry, a producer or a log cleaner. The compaction outcome is a deterministic model of the eventual fully-compacted state (Section 6).

## 2. Pinned environment

`scripts/setup_runtime.sh` populates `.runtime/` (git-ignored). Every download is verified by SHA256; Node package versions are locked by `src/keywake/drivers/node/package-lock.json` and installed with `npm ci`.

| Component | Version | Source | Used for |
|---|---|---|---|
| Node.js | 22.24.0 | nodejs.org `node-v22.24.0-linux-x64.tar.xz` | runs the KafkaJS worker |
| kafkajs | 2.2.4 | npm registry (lockfile integrity) | `DefaultPartitioner`, `LegacyPartitioner`, murmur2 helpers |
| Temurin JDK | 21.0.13.1+2 | Adoptium GitHub release | compiles/runs `KeywakeJavaWorker` with `-Xmx128m` |
| kafka-clients | 3.9.2 | Maven Central | `BuiltInPartitioner.partitionForKey`, `Utils.murmur2` |
| slf4j-api / slf4j-nop | 1.7.36 | Maven Central | logging facade (no-op binding) |
| librdkafka | 2.16.0 | GitHub source tag `v2.16.0` | built from source; exported partitioner callbacks |
| kafka-python | 3.0.13 | PyPI (pinned in `uv.lock`) | `DefaultPartitioner` |
| Python | 3.12.13 | uv-managed (`.python-version`) | keywake itself |
| fastavro | 1.14.0 | PyPI (dev extra) | independent Avro encoding cross-check in tests |

librdkafka is configured with `--disable-ssl --disable-gssapi --disable-curl --disable-zlib --disable-zstd --disable-lz4-ext --disable-regex-ext --disable-syslog`. These options only remove optional features; the partitioner source (`src/rdkafka_msg.c`, `src/rdmurmur2.c`, `src/rdfnv1a.c`) is compiled as upstream. No broker connection is made.

Development host used for the checked-in timing remarks (not part of the reports): HP EliteDesk 8 Mini G1i, Ubuntu 26.04, x86_64, 14 threads, 15 GB RAM.

## 3. Logical keys and encoders

A logical key is `{"id": "...", "value": <JSON value>}`. `old.encoder` and `new.encoder` map the same logical value to `bytes` or `None` (null Kafka key).

| Encoder | Value | Bytes |
|---|---|---|
| `utf8` | string | UTF-8 bytes (empty string → `b""`) |
| `bytes` | hex string (optional `0x`) | raw bytes |
| `empty` | any (constant) | `b""`, zero-length non-null key |
| `null` | any (constant) | `None`, null key |
| `int32_be` / `int32_le` | int or decimal string in int32 | 4 bytes signed |
| `int64_be` / `int64_le` | int or decimal string in int64 | 8 bytes signed |
| `uint32_be` / `uint64_be` | int or decimal string in unsigned range | 4 / 8 bytes unsigned |
| `avro` | datum validated against local schema | `0x00 \| uint32_be(schema_id) \| Avro binary datum` |

`empty` and `null` are constant encoders: they ignore the logical value, which models a producer/serializer that drops key content (e.g. emits a null-key tombstone for a logical customer key). A 32-bit or 64-bit integer value outside the encoder range, a bool where an int is expected, or malformed hex is rejected with a `KeywakeError` naming the offending key index and ID.

### 3.1 Avro with local schema IDs

`schemas` is a local JSON object mapping numeric schema IDs (0 … 2³¹−1) to Avro schemas (a primitive name such as `"string"`, a JSON object, or a JSON string). No Schema Registry is contacted. The wire framing is the Confluent serializer format: magic byte `0x00`, 4-byte big-endian unsigned schema ID, then the Avro binary-encoded datum (`keywake.avro.encode_confluent_avro`).

The built-in Avro encoder implements the Avro 1.x binary encoding for `null`, `boolean`, `int`, `long`, `float`, `double`, `bytes`, `string`, `record` (including named-type references and field defaults), `enum`, `array`, `map`, `fixed` and unions (first matching branch, including `["null", T]`). Integers use zig-zag varint encoding; floats/doubles are little-endian IEEE 754; arrays/maps use block counts terminated by zero. Logical types are encoded via their underlying type (e.g. `uuid` as `string`); no decimal/date conversion is performed. Encoding is independently cross-checked in `tests/test_avro.py` against `fastavro.schemaless_writer` for full records and primitives.

The schema-ID-bump fixture uses the same `CustomerKey` record under local IDs 1001 and 1002, producing key bytes that differ only in the 4-byte ID prefix (`00000003e9` vs `00000003ea`). That is the expected consequence of the documented Confluent wire format when a key schema is re-registered under a different ID (new subject, registry or subject strategy), even though schema compatibility passes.

## 4. Partitioner implementations

| Name | Backend | What actually executes | Null key | Empty non-null key | Non-empty key |
|---|---|---|---|---|---|
| `java.default` | Java subprocess | `BuiltInPartitioner.partitionForKey(key, n)` | indeterminate (producer StickyPartitionCache) | `toPositive(murmur2(b"")) % n` | `toPositive(murmur2(k)) % n` |
| `kafkajs.default` | Node subprocess | `Partitioners.DefaultPartitioner()(...)` | indeterminate (counter with random seed) | murmur2(empty) % n | Java-compatible murmur2 % n |
| `kafkajs.legacy` | Node subprocess | `Partitioners.LegacyPartitioner()(...)` | indeterminate (counter with random seed) | legacy murmur2(empty) % n | legacy JS-number murmur2 % n |
| `librdkafka.murmur2_random` | ctypes (native) | `rd_kafka_msg_partitioner_murmur2_random` | indeterminate (random) | murmur2(empty) % n | murmur2 % n |
| `librdkafka.murmur2` | ctypes (native) | `rd_kafka_msg_partitioner_murmur2` | murmur2(empty) % n | murmur2(empty) % n | murmur2 % n |
| `librdkafka.consistent_random` | ctypes (native) | `rd_kafka_msg_partitioner_consistent_random` | indeterminate (random) | indeterminate (random) | CRC32(k) % n |
| `librdkafka.consistent` | ctypes (native) | `rd_kafka_msg_partitioner_consistent` | 0 | 0 | CRC32(k) % n |
| `librdkafka.fnv1a_random` | ctypes (native) | `rd_kafka_msg_partitioner_fnv1a_random` | indeterminate (random) | fnv1a(empty) % n | fnv1a % n |
| `librdkafka.fnv1a` | ctypes (native) | `rd_kafka_msg_partitioner_fnv1a` | fnv1a(empty) % n | fnv1a(empty) % n | fnv1a % n |
| `librdkafka.random` | ctypes (native) | `rd_kafka_msg_partitioner_random` | indeterminate | indeterminate | indeterminate |
| `kafka_python.default` | in-process Python | `kafka.partitioner.default.DefaultPartitioner().partition(...)` | indeterminate (`random.choice`) | murmur2(empty) % n | murmur2 % n |
| `ref.murmur2` | pure Python | `keywake.hashing.murmur2` + `to_positive` | indeterminate | murmur2(empty) % n | murmur2 % n |
| `ref.crc32_consistent` | pure Python | `zlib.crc32(key or b"") % n` | 0 | 0 | CRC32(k) % n |
| `ref.crc32_consistent_random` | pure Python | CRC32 for non-empty keys | indeterminate | indeterminate | CRC32(k) % n |
| `ref.random` | pure Python | always indeterminate | indeterminate | indeterminate | indeterminate |

Details and honesty notes:

- **Java.** `javap -c` on `org.apache.kafka.clients.producer.internals.DefaultPartitioner` (3.9.2) shows `partition(...)` returns `BuiltInPartitioner.partitionForKey(serializedKey, numPartitions)` whenever the serialized key is non-null, and otherwise delegates to `StickyPartitionCache.partition(topic, cluster)`. The worker calls `BuiltInPartitioner.partitionForKey` and `Utils.murmur2` from the real jar. Null-key sticky routing is **not** executed against a cluster; it is reported indeterminate and is not probed.
- **KafkaJS.** The worker `require`s the real `kafkajs` package from the pinned `node_modules`, uses `Partitioners.DefaultPartitioner`/`LegacyPartitioner` with full partition metadata (`leader >= 0`) and a `message` object, and calls the package's internal `murmur2` modules only for the `hash` operation. `DefaultPartitioner` uses `Long`-based arithmetic; `LegacyPartitioner` (the pre-2.0 default) uses JavaScript floating-point arithmetic and a non-floored `length / 4` loop. For null keys both partitioners start a per-topic counter from `randomBytes(32).readUInt32BE(0)` and increment it round-robin; the driver reports those as indeterminate and exposes a `PROBE` operation that calls fresh real partitioners repeatedly to observe the variation.
- **librdkafka.** The pinned shared library is loaded with ctypes. A producer handle (`rd_kafka_new`) and topic handle (`rd_kafka_topic_new`) are allocated only because the exported callbacks take them (the random callbacks check partition availability); `log_level=0` silences the expected "No bootstrap.servers configured" warning. A null key is passed as a `NULL` pointer with `keylen=0`; an empty non-null key is passed as a non-`NULL` zero-length buffer, preserving the distinction `consistent_random` (`keylen == 0` → random) and `murmur2_random` (`!key` → random) depend on. For deterministic-on-empty implementations the real function is called with those arguments.
- **kafka-python.** `DefaultPartitioner.partition(topic, key, serialized_key, value, serialized_value, cluster)` is called on a small read-only `_LocalCluster` stand-in that implements `topics()`, `partitions_for_topic()` and `available_partitions_for_topic()` with cached tuples. The partitioner's own murmur2 and `random.choice` paths run unchanged.
- **FNV-1a.** `rd_fnv1a` (`src/rdfnv1a.c`) computes 32-bit FNV-1a in a signed int and negates negative results "to match the Sarama NewHashPartitioner"; `keywake.hashing.fnv1a` mirrors that, including the zero-length vector.
- **Hash operations.** `java.default` hashes expose `Utils.murmur2` (signed int32); `kafkajs.default`/`kafkajs.legacy` expose the package's murmur2 outputs; `kafka_python.default` exposes kafka-python's murmur2 converted to signed int32; `ref.murmur2` exposes the pure-Python implementation. librdkafka exports no standalone murmur2/crc32 hash function (only the partitioner callbacks), so `keywake hash` does not offer a librdkafka impl.

### 4.1 Worker protocol and resource bounds

The Java and Node workers are persistent line-oriented stdin/stdout processes started lazily by `keywake.workers.Drivers` and reused across requests. Tokens are `N` (null key), `E` (empty non-null key) or lowercase hex bytes. Requests: `INFO`, `H <impl> <token>`, `P <impl> <partitions> <token>...` (batched up to 4096 tokens per line), and for Node `PROBE <impl> <partitions> <token> <count>`. Responses are space-separated partitions (`R` = indeterminate) or a single hash/number; errors return `ERR <message>` and surface as `DriverUnavailable`. The JVM runs with `-Xmx128m -XX:+UseSerialGC -XX:TieredStopAtLevel=1`; librdkafka is loaded in-process via ctypes; kafka-python is pure Python. No background services, ports, timers or credentials are involved.

## 5. Migration evaluation

For each logical key `k` in `config.keys`:

1. Encode `old_bytes = encode(old.encoder, k.value)` and `new_bytes = encode(new.encoder, k.value)`.
2. Route all keys through `old.partitioner` at `old.partitions` and `new.partitioner` at `new.partitions` (batched; a single batch is reused when both sides have the same impl, partition count and key bytes). A result of `R` becomes `None` = indeterminate.
3. **Tombstone scenario:** old producer writes `(key=old_bytes, value=b"old-value")` at its partition; new producer writes `(key=new_bytes, value=None)` at its partition. Classify:
   - old key is null → `not_applicable`, causes `old_key_keyless` (+ `key_bytes_changed` if the new encoding is keyed); old value does not survive because the cleaner drops keyless records;
   - new key is null (old keyed) → `ineffective`, causes `key_bytes_changed`, `tombstone_keyless`;
   - bytes differ (both keyed) → `ineffective`, cause `key_bytes_changed`;
   - bytes equal, either side indeterminate → `indeterminate`, cause `nondeterministic_routing`, `chance_effective` = 1/n as described below;
   - bytes equal, both deterministic, same partition → `effective`;
   - bytes equal, both deterministic, different partitions → `ineffective`, causes: `partitioner_changed` if the partitioner names differ, `partition_count_changed` if the partition counts differ (a fallback `partitioner_changed` is added if neither differs, which deterministic implementations should never hit).
4. **Update scenario:** identical classification with a non-tombstone new value `b"new-value"`; outcomes are `superseded`, `stranded`, `indeterminate`, `not_applicable`; causes use `keyless_update` instead of `tombstone_keyless`.
5. Every deterministic case is simulated with `keywake.compact` and an assertion checks that the model agrees with the classification (old value survives for `ineffective`/`stranded`, does not for `effective`/`superseded`, keyless records counted as dropped, tombstone marker not retained after delete retention). The JSON report includes the simulated remaining records (`tombstone_compaction`, `update_compaction`).

Attribution is layered: byte differences are reported as `key_bytes_changed` even if the partition also differs (the tombstone already fails on bytes; routing is a second, downstream effect). For example, the Avro schema-ID bump changes both key bytes and the partition (3 → 2 at 6 partitions), and is attributed to `key_bytes_changed`.

**Verdict:** `hazard` if any key has an ineffective tombstone or stranded update; otherwise `indeterminate` if any key is indeterminate; otherwise `pass`. `check` exits 1 for `hazard` and `indeterminate`, 0 for `pass`.

**Chance effective (heuristic):** when key bytes are identical (both non-null) and at least one side is indeterminate, `chance_effective` is `1 / n` (new side random, old deterministic), `1 / old_partitions` (old side random, new deterministic), or `1 / n` if both sides random and the partition counts match (otherwise `null`). This assumes each random routing decision is uniform and independent. KafkaJS null-key counters and sticky batching are not independent draws over keys, so the probability is a rough scale indicator only; the deterministic result is `indeterminate`.

### 5.1 Minimization

`minimize_migration` performs greedy 1-minimal reduction over `keys`: starting from all keys, it tries removing each key in order and keeps the removal if the reduced config still fails with the same target verdict (`hazard` stays `hazard`; `indeterminate` stays non-pass). When keys reach one, reduction stops. Unused local Avro schemas are pruned to IDs referenced by `old`/`new` encoders. The result (`minimized.config`, `minimized.keys`) is a self-contained config that reproduces the failure; `check --no-minimize` disables this step.

## 6. Compaction model

`keywake.compact.compact_records` models the eventual fully-compacted state of a partition-local, key-based compacted topic:

- Records are ordered by global offset (offsets are assigned by `CompactedTopic.produce`).
- A record with `key is None` (null key) is **not retained** by a full cleaning pass. Modern Kafka's `Cleaner.shouldRetainRecord` returns `false` for records without a key (`stats.invalidMessage()`), so keyless records — including keyless tombstones — are dropped and can never supersede or delete keyed records. (Some informal descriptions say keyless records are kept; the model follows current Apache Kafka `storage/.../Cleaner.java` source. This was not tested against a broker.)
- For each `(partition, key_bytes)` pair, the record with the highest offset is the candidate. Earlier records for the same slot are dropped as superseded, regardless of partition count or logical-key equality: compaction is strictly partition-local and byte-exact.
- A surviving candidate with `value is None` is a tombstone. With `expire_tombstones=True` (full delete-retention horizon) it is dropped; with `expire_tombstones=False` the marker is kept. Prior values for that `(partition, key_bytes)` were already superseded by the tombstone.
- Remaining records stay in offset order.

Not modelled: segments and the active (uncleaned) segment, partially cleaned logs, `delete.retention.ms` clock, transaction markers/last stable offset, aborted transactions, record headers, timestamps, compaction of keys present only in the clean section, and `cleanup.policy=compact,delete` time-based deletion. The model describes the eventual clean state, not transient states.

## 7. Reference vectors

`fixtures/vectors/reference_vectors.json` (generated by `experiments/make_reference_vectors.py`) contains:

- **Confluent table** (`confluent_table`, 6 partitions): the four `my_key_1..4` rows from Confluent's "Importance of Standardized Hashing Across Producers" (Aug 2023): published "Murmur2 Hash", Java partition, CRC32 hash. The article's "Murmur2 Hash" column equals `toPositive(Utils.murmur2(key))` (e.g. `my_key_2` is `201614428`, while signed `Utils.murmur2` returns `-1945869220`); both `murmur2_published` and `murmur2_signed` are recorded. The article does not print CRC32 partitions, so `librdkafka_consistent_partition` is recorded as `CRC32 % 6` from the pinned librdkafka. `verify-vectors` checks these rows against Java, KafkaJS default, librdkafka `murmur2`/`murmur2_random`/`consistent`, kafka-python and the references.
- **30 recorded vectors**: UTF-8 keys (empty, lengths 1–7, multibyte Latin/Cyrillic/CJK/emoji, 109-byte), raw bytes (including NUL), fixed-width integers (BE/LE, int64 large/negative), constant `empty` and `null` keys, and Avro record/string keys with local schema IDs. For each keyed vector it records key hex, murmur2 hashes from all implementations that expose them, CRC32 and FNV-1a, and partitions at 6 and 12 partitions for 13 partitioner implementations (including `consistent_random` and `fnv1a*`); null-key vectors record partitions only.

Recorded vectors are outputs of the pinned implementations for regression and cross-language comparison; they are **not** independent ground truth. The Confluent table is the independent published reference; `fastavro` and standard Murmur2/CRC32/FNV-1a test values provide independent checks for encodings/hashes.

## 8. 100,000-key benchmark

`experiments/run_benchmark.py` builds a deterministic corpus of exactly 100,000 unique, non-null, non-empty keys:

| Family | Count | Construction |
|---|---:|---|
| `utf8_customer` | 40,000 | `customer-000000` … `customer-039999` |
| `utf8_event_varied_length` | 15,000 | `event-NNNNN-` + 0–16 `a` bytes (12–28 bytes) |
| `int64_be` | 15,000 | `i * 7919 - 50,000,000` |
| `int32_be` | 10,000 | `(i * 1,000,003) % 2,000,000,000 - 1,000,000,000` |
| `int32_le` | 10,000 | same logical values as `int32_be`, little-endian |
| `avro_record_schema_id_1001` | 10,000 | `CustomerKey{id: "cust-NNNNN"}`, Confluent wire format |

Each key is routed at partition counts **1, 2, 3, 6, 7, 12, 24, 48, 256** by `java.default`, `kafkajs.default`, `kafkajs.legacy`, `librdkafka.murmur2_random`, `librdkafka.consistent_random`, `kafka_python.default` and `ref.murmur2` — 6.3 M routing results, 900 k per implementation. All results are deterministic integers for this corpus; the benchmark asserts no indeterminate values.

Outputs:

- `reports/benchmark_100k_partition_matrix.csv`: one row per (partitioner, partition count) with mismatches vs `java.default`, mismatch/agreement rates, min/max partition load and chi-square statistic against a uniform load (diagnostic only; no uniformity claim is made).
- `reports/benchmark_100k.json`: the above plus corpus composition, driver versions, full 7×7 pairwise agreement count matrices for every partition count, and same-bytes tombstone effectiveness for selected migrations.
- `reports/benchmark_100k.md`: human-readable tables.

"Same-bytes tombstone effectiveness" for an ordered pair (old, new) is the fraction of keys for which both deterministic partitioners choose the same partition: with identical key bytes and a deterministic old write, a post-migration tombstone supersedes the old record exactly for those keys, and strands it for the rest.

## 9. Edge-case study

`experiments/run_study.py` evaluates all 15 partitioner implementations at 6 partitions for a non-empty key (`customer-42`), an empty non-null key (`b""`) and a null key (`None`). For live backends other than Java it also calls `Drivers.probe(..., count=64)` — repeated real calls, using fresh KafkaJS partitioner instances for the Node worker, repeated real C callbacks for librdkafka, and repeated real `DefaultPartitioner.partition` calls for kafka-python. A key class reported indeterminate is considered observed nondeterministic if those 64 calls produce at least two distinct partitions; a deterministic class is asserted to produce its exact partition on every probe call. For a uniform 6-partition random callback the false-negative probability is `(1/6)^63 ≈ 10^-49`. Java null-key sticky routing is not probed (no producer/cluster is started), as noted above.

`run_study.py` also evaluates every checked-in migration fixture live and writes `reports/fixture_results.{json,md}` and `reports/edge_cases.{json,md}`, with wall-clock timings stripped so regeneration is deterministic.

## 10. Tests and CI

- **Offline (`-m "not live"`, 143 tests)**: hashing vectors, encoders, Avro encoding vs `fastavro`, compaction model, config validation, migration logic with `ref.*` partitioners, minimizer, reports/CLI, structural/offline validation of every checked-in fixture and vector, and gate freshness/tamper/missing tests (`tests/test_gate.py`).
- **Live (`-m live`, 51 tests)**: version pins, Java/KafkaJS/librdkafka/kafka-python hashes and partitions against references, KafkaJS 2.0 migration reproduction and mismatch counts, librdkafka #4510 reproduction, null/empty probes, all reference vectors (1,057 checks), every fixture's `expected` block, minimized-fixture regeneration, `<5 s` cold CLI check of the minimal KafkaJS fixture, and cross-language agreement over a 1,800-key mixed corpus at 7 and 12 partitions.
- **Gate** (`GATE.md`, `experiments/check_gate.py`, `reports/gate.json`, 194 total tests): recomputes proposal batch-02 §2 success criteria S1–S5 and local kill checks K1–K3 from checked-in evidence; 1,813 offline reference-vector recomputation checks plus SHA-256 evidence hashes; fails closed on missing/malformed evidence and detects stale/tampered gate files. S5 re-measures the cold CLI live, so `--check` runs in the `live` CI job.
- **CI** (`.github/workflows/ci.yml`, `ubuntu-latest`): `unit` runs ruff and offline tests (including `tests/test_gate.py`); `live` restores/builds the pinned runtime, runs gate freshness (`check_gate.py --check`), runs the full suite, then regenerates the vectors and reports and asserts `git diff --exit-code` over the checked-in evidence. No secrets, brokers or paid services are used.

## 11. Prior art, honesty notes and what was not run

Prior-art sources and their relationship to keywake's results:

| Source | Status of the finding in keywake |
|---|---|
| Confluent, *The Importance of Standardized Hashing Across Producers* (2023) | Known behaviour; independently reproduced from the published table and over 100k keys (Java vs librdkafka default, and the `murmur2_random` fix). |
| KafkaJS 2.0 migration guide; tulios/kafkajs issue #357 (2019) | Known partitioner change/bug; keywake adds a 100k-key quantification (legacy mismatch ≈ 1 − 1/n) and compaction consequences. |
| confluentinc/librdkafka issue #4510 (2023, open) | Known issue; reproduced live on librdkafka 2.16.0. Not maintainer-confirmed by us; issue comments indicate maintainers acknowledge it and plan it for a future major release. |
| Confluent Schema Registry serializer docs | Known wire format; the schema-ID-bump fixture is an expected consequence, demonstrated end to end. |
| Apache Kafka design docs and `Cleaner.java` | Known compaction semantics; modelled deterministically, including dropping keyless records per current `Cleaner.shouldRetainRecord`. Not broker-verified. |
| HeyUtils / codezup partition calculators | Single-key inspection and Murmur2/CRC32 routing; no migration or compaction workflow. |
| hellpuffyt/partitionproof | Post-hoc analysis of exported topic keys/partitions (identifies partitioner, split keys, partition-count movement); no serialization comparison, compaction model, multi-client upstream execution or minimized migration fixtures. |

**What was run:** pinned Node/KafkaJS, JDK/kafka-clients, librdkafka (from source) and kafka-python partitioner code; 6.3 M benchmark routing decisions; 1,057 live vector checks plus 1,813 offline gate recomputation checks; 9 live fixture evaluations; edge-case probes; fastavro cross-checks; compaction model assertions; gate freshness/tamper/missing tests.

**What was not run:** no Kafka broker, no real log cleaner, no Schema Registry server, no Java `KafkaProducer` network/sticky-batch execution, no Protobuf/JSON Schema serializers, no Kafka Connect converters, no custom/user-defined partitioners, no production data. The prior-art search was bounded (targeted web/GitHub searches and reading the cited sources/issues), not a systematic review. No upstream issues or pull requests were filed.
