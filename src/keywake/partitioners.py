"""Registry of partitioner implementations and pure-Python reference models."""

from __future__ import annotations

from dataclasses import dataclass

from .hashing import crc32, murmur2, to_positive


@dataclass(frozen=True)
class PartitionerInfo:
    name: str
    backend: str  # java | node | native | python_kafka | ref
    label: str
    upstream: str
    null_key: str
    empty_key: str
    notes: str = ""



PARTITIONERS: dict[str, PartitionerInfo] = {
    "java.default": PartitionerInfo(
        name="java.default",
        backend="java",
        label="Apache Kafka Java client 3.9.2 DefaultPartitioner (keyed path)",
        upstream="org.apache.kafka.clients.producer.internals.BuiltInPartitioner.partitionForKey",
        null_key="indeterminate (sticky partition cache)",
        empty_key="murmur2(empty) % n",
        notes="DefaultPartitioner delegates non-null serialized keys to BuiltInPartitioner.partitionForKey; null keys use StickyPartitionCache and are reported as indeterminate.",
    ),
    "kafkajs.default": PartitionerInfo(
        name="kafkajs.default",
        backend="node",
        label="KafkaJS 2.2.4 DefaultPartitioner (Java-compatible, default since 2.0.0)",
        upstream="kafkajs/src/producer/partitioners/default (Long-based murmur2)",
        null_key="indeterminate (counter with random seed)",
        empty_key="murmur2(empty) % n",
        notes="Renamed from JavaCompatiblePartitioner in KafkaJS 2.0.0 and made the default.",
    ),
    "kafkajs.legacy": PartitionerInfo(
        name="kafkajs.legacy",
        backend="node",
        label="KafkaJS 2.2.4 LegacyPartitioner (pre-2.0 default)",
        upstream="kafkajs/src/producer/partitioners/legacy (JS Number arithmetic murmur2)",
        null_key="indeterminate (counter with random seed)",
        empty_key="legacy murmur2(empty) % n",
        notes="Uses JavaScript floating-point arithmetic and a non-floored length/4 loop, so it disagrees with Java-compatible murmur2 for many keys.",
    ),
    "librdkafka.murmur2_random": PartitionerInfo(
        name="librdkafka.murmur2_random",
        backend="native",
        label="librdkafka 2.16.0 murmur2_random (Confluent-recommended Java-compatible setting)",
        upstream="rd_kafka_msg_partitioner_murmur2_random in librdkafka",
        null_key="indeterminate (random)",
        empty_key="murmur2(empty) % n",
    ),
    "librdkafka.murmur2": PartitionerInfo(
        name="librdkafka.murmur2",
        backend="native",
        label="librdkafka 2.16.0 murmur2",
        upstream="rd_kafka_msg_partitioner_murmur2 in librdkafka",
        null_key="murmur2(empty) % n",
        empty_key="murmur2(empty) % n",
    ),
    "librdkafka.consistent_random": PartitionerInfo(
        name="librdkafka.consistent_random",
        backend="native",
        label="librdkafka 2.16.0 consistent_random (librdkafka default: CRC32)",
        upstream="rd_kafka_msg_partitioner_consistent_random in librdkafka",
        null_key="indeterminate (random)",
        empty_key="indeterminate (random)",
        notes="Randomizes both null and zero-length non-null keys (librdkafka issue #4510).",
    ),
    "librdkafka.consistent": PartitionerInfo(
        name="librdkafka.consistent",
        backend="native",
        label="librdkafka 2.16.0 consistent (CRC32)",
        upstream="rd_kafka_msg_partitioner_consistent in librdkafka",
        null_key="crc32(empty) % n = 0",
        empty_key="crc32(empty) % n = 0",
    ),
    "librdkafka.fnv1a_random": PartitionerInfo(
        name="librdkafka.fnv1a_random",
        backend="native",
        label="librdkafka 2.16.0 fnv1a_random",
        upstream="rd_kafka_msg_partitioner_fnv1a_random in librdkafka",
        null_key="indeterminate (random)",
        empty_key="fnv1a(empty) % n",
    ),
    "librdkafka.fnv1a": PartitionerInfo(
        name="librdkafka.fnv1a",
        backend="native",
        label="librdkafka 2.16.0 fnv1a",
        upstream="rd_kafka_msg_partitioner_fnv1a in librdkafka",
        null_key="fnv1a(empty) % n",
        empty_key="fnv1a(empty) % n",
    ),
    "librdkafka.random": PartitionerInfo(
        name="librdkafka.random",
        backend="native",
        label="librdkafka 2.16.0 random",
        upstream="rd_kafka_msg_partitioner_random in librdkafka",
        null_key="indeterminate (random)",
        empty_key="indeterminate (random)",
    ),
    "kafka_python.default": PartitionerInfo(
        name="kafka_python.default",
        backend="python_kafka",
        label="kafka-python 3.0.13 DefaultPartitioner",
        upstream="kafka.partitioner.default.DefaultPartitioner",
        null_key="indeterminate (random.choice)",
        empty_key="murmur2(empty) % n",
    ),
    "ref.murmur2": PartitionerInfo(
        name="ref.murmur2",
        backend="ref",
        label="keywake pure-Python reference: Java DefaultPartitioner keyed path",
        upstream="Utils.murmur2 + toPositive % n",
        null_key="indeterminate",
        empty_key="murmur2(empty) % n",
    ),
    "ref.crc32_consistent": PartitionerInfo(
        name="ref.crc32_consistent",
        backend="ref",
        label="keywake pure-Python reference: librdkafka consistent (CRC32)",
        upstream="crc32(key or empty) % n",
        null_key="crc32(empty) % n = 0",
        empty_key="crc32(empty) % n = 0",
    ),
    "ref.crc32_consistent_random": PartitionerInfo(
        name="ref.crc32_consistent_random",
        backend="ref",
        label="keywake pure-Python reference: librdkafka consistent_random (CRC32)",
        upstream="crc32(key) % n, random for null/empty",
        null_key="indeterminate",
        empty_key="indeterminate",
    ),
    "ref.random": PartitionerInfo(
        name="ref.random",
        backend="ref",
        label="keywake pure-Python reference: uniform random partitioner",
        upstream="random",
        null_key="indeterminate",
        empty_key="indeterminate",
    ),
}


def resolve_partitioner(name: str) -> PartitionerInfo:
    try:
        return PARTITIONERS[name]
    except KeyError as exc:
        known = ", ".join(sorted(PARTITIONERS))
        raise ValueError(f"unknown partitioner {name!r}; known: {known}") from exc


def ref_partition(impl: str, partitions: int, key: bytes | None) -> int | None:
    """Pure-Python reference partitioners (``ref.*``). ``None`` means indeterminate."""
    if partitions < 1:
        raise ValueError("partitions must be >= 1")
    if impl == "ref.random":
        return None
    if impl == "ref.murmur2":
        if key is None:
            return None
        return to_positive(murmur2(key)) % partitions
    if impl == "ref.crc32_consistent":
        return crc32(b"" if key is None else key) % partitions
    if impl == "ref.crc32_consistent_random":
        if key is None or len(key) == 0:
            return None
        return crc32(key) % partitions
    raise ValueError(f"not a reference partitioner: {impl!r}")


def impl_family(impl: str) -> str:
    """Strip the backend-specific suffix, used to tell "same algorithm" from "same backend"."""
    return impl.split(".", 1)[0]


def requires_live_runtime(impl: str) -> bool:
    info = resolve_partitioner(impl)
    return info.backend in {"java", "node", "native", "python_kafka"}
