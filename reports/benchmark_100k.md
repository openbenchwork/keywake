# keywake 100,000-key partition matrix

100,000 deterministic keys encoded as UTF-8, fixed-width integers (int32/int64, big/little endian) and Confluent-wire-format Avro, routed across 9 partition counts (1, 2, 3, 6, 7, 12, 24, 48, 256) by 7 pinned implementations. Baseline = `java.default`.

## Corpus

| Key family | Keys |
|---|---:|
| utf8_customer | 40,000 |
| utf8_event_varied_length | 15,000 |
| int64_be | 15,000 |
| int32_be | 10,000 |
| int32_le | 10,000 |
| avro_record_schema_id_1001 | 10,000 |

## Mismatch rate versus `java.default`

| Partitioner | n=1 | n=2 | n=3 | n=6 | n=7 | n=12 | n=24 | n=48 | n=256 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `java.default` | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) |
| `kafkajs.default` | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) |
| `kafkajs.legacy` | 0 (0.00%) | 50,381 (50.38%) | 66,539 (66.54%) | 83,344 (83.34%) | 85,597 (85.60%) | 91,634 (91.63%) | 95,969 (95.97%) | 97,965 (97.97%) | 99,620 (99.62%) |
| `librdkafka.murmur2_random` | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) |
| `librdkafka.consistent_random` | 0 (0.00%) | 50,119 (50.12%) | 66,668 (66.67%) | 83,372 (83.37%) | 85,575 (85.58%) | 91,591 (91.59%) | 95,799 (95.80%) | 97,929 (97.93%) | 99,637 (99.64%) |
| `kafka_python.default` | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) |
| `ref.murmur2` | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) |

## Distribution diagnostics

| Partitioner | n | min load | max load | chi-square (n-1 df) |
|---|---:|---:|---:|---:|
| `java.default` | 6 | 16,487 | 16,785 | 4.267 |
| `java.default` | 12 | 8,197 | 8,444 | 8.202 |
| `java.default` | 48 | 1,995 | 2,178 | 43.696 |
| `kafkajs.default` | 6 | 16,487 | 16,785 | 4.267 |
| `kafkajs.default` | 12 | 8,197 | 8,444 | 8.202 |
| `kafkajs.default` | 48 | 1,995 | 2,178 | 43.696 |
| `kafkajs.legacy` | 6 | 16,531 | 16,786 | 3.429 |
| `kafkajs.legacy` | 12 | 8,140 | 8,474 | 14.678 |
| `kafkajs.legacy` | 48 | 1,968 | 2,209 | 50.445 |
| `librdkafka.murmur2_random` | 6 | 16,487 | 16,785 | 4.267 |
| `librdkafka.murmur2_random` | 12 | 8,197 | 8,444 | 8.202 |
| `librdkafka.murmur2_random` | 48 | 1,995 | 2,178 | 43.696 |
| `librdkafka.consistent_random` | 6 | 16,467 | 16,799 | 5.918 |
| `librdkafka.consistent_random` | 12 | 8,172 | 8,449 | 8.732 |
| `librdkafka.consistent_random` | 48 | 2,009 | 2,154 | 27.234 |
| `kafka_python.default` | 6 | 16,487 | 16,785 | 4.267 |
| `kafka_python.default` | 12 | 8,197 | 8,444 | 8.202 |
| `kafka_python.default` | 48 | 1,995 | 2,178 | 43.696 |
| `ref.murmur2` | 6 | 16,487 | 16,785 | 4.267 |
| `ref.murmur2` | 12 | 8,197 | 8,444 | 8.202 |
| `ref.murmur2` | 48 | 1,995 | 2,178 | 43.696 |

## Same-bytes tombstone effectiveness (compaction probability per key)

Both producers serialize identical key bytes; a tombstone is effective exactly when the new partitioner routes a key to the same partition as the old one (deterministic keys).

| Old producer | New producer | n=6 | n=12 | n=48 |
|---|---|---:|---:|---:|
| `kafkajs.legacy` | `kafkajs.default` | 16,656 effective / 83,344 stranded (16.66%) | 8,366 effective / 91,634 stranded (8.37%) | 2,035 effective / 97,965 stranded (2.04%) |
| `kafkajs.default` | `kafkajs.legacy` | 16,656 effective / 83,344 stranded (16.66%) | 8,366 effective / 91,634 stranded (8.37%) | 2,035 effective / 97,965 stranded (2.04%) |
| `java.default` | `kafkajs.default` | 100,000 effective / 0 stranded (100.00%) | 100,000 effective / 0 stranded (100.00%) | 100,000 effective / 0 stranded (100.00%) |
| `java.default` | `librdkafka.consistent_random` | 16,628 effective / 83,372 stranded (16.63%) | 8,409 effective / 91,591 stranded (8.41%) | 2,071 effective / 97,929 stranded (2.07%) |
| `librdkafka.consistent_random` | `kafkajs.default` | 16,628 effective / 83,372 stranded (16.63%) | 8,409 effective / 91,591 stranded (8.41%) | 2,071 effective / 97,929 stranded (2.07%) |
| `librdkafka.consistent_random` | `librdkafka.murmur2_random` | 16,628 effective / 83,372 stranded (16.63%) | 8,409 effective / 91,591 stranded (8.41%) | 2,071 effective / 97,929 stranded (2.07%) |
| `java.default` | `librdkafka.murmur2_random` | 100,000 effective / 0 stranded (100.00%) | 100,000 effective / 0 stranded (100.00%) | 100,000 effective / 0 stranded (100.00%) |
| `java.default` | `kafka_python.default` | 100,000 effective / 0 stranded (100.00%) | 100,000 effective / 0 stranded (100.00%) | 100,000 effective / 0 stranded (100.00%) |

## Pinned drivers

| Partitioner | Label | Driver |
|---|---|---|
| `java.default` | Apache Kafka Java client 3.9.2 DefaultPartitioner (keyed path) | `{"backend": "java", "jdk": "21.0.13.1", "kafka_clients": "3.9.2"}` |
| `kafkajs.default` | KafkaJS 2.2.4 DefaultPartitioner (Java-compatible, default since 2.0.0) | `{"backend": "kafkajs", "kafkajs": "2.2.4", "node": "v22.24.0"}` |
| `kafkajs.legacy` | KafkaJS 2.2.4 LegacyPartitioner (pre-2.0 default) | `{"backend": "kafkajs", "kafkajs": "2.2.4", "node": "v22.24.0"}` |
| `librdkafka.murmur2_random` | librdkafka 2.16.0 murmur2_random (Confluent-recommended Java-compatible setting) | `{"backend": "librdkafka", "version": "2.16.0"}` |
| `librdkafka.consistent_random` | librdkafka 2.16.0 consistent_random (librdkafka default: CRC32) | `{"backend": "librdkafka", "version": "2.16.0"}` |
| `kafka_python.default` | kafka-python 3.0.13 DefaultPartitioner | `{"backend": "kafka-python", "version": "3.0.13"}` |
| `ref.murmur2` | keywake pure-Python reference: Java DefaultPartitioner keyed path | `{"backend": "keywake-ref", "keywake": "0.1.0"}` |
