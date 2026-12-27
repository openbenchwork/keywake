"""Driver around kafka-python's real DefaultPartitioner (no broker required)."""

from __future__ import annotations

from .hashing import to_signed32


class DriverUnavailable(RuntimeError):
    """Raised when the kafka-python backend cannot be imported."""


class _LocalCluster:
    """Minimal ClusterMetadata stand-in exposing the methods the partitioner reads."""

    def __init__(self, partitions: int, topic: str = "keywake") -> None:
        self._topic = topic
        self._topics = {topic}
        self._partitions = tuple(range(partitions))

    def topics(self) -> set[str]:
        return self._topics

    def partitions_for_topic(self, topic: str) -> tuple[int, ...] | None:
        return self._partitions if topic == self._topic else None

    def available_partitions_for_topic(self, topic: str) -> tuple[int, ...]:
        return self._partitions if topic == self._topic else ()


class KafkaPythonPartitioners:
    """Calls ``kafka.partitioner.default.DefaultPartitioner.partition`` directly."""

    def __init__(self) -> None:
        try:
            import kafka
            from kafka.partitioner.default import DefaultPartitioner
            from kafka.partitioner.default import murmur2 as kafka_python_murmur2
        except Exception as exc:  # pragma: no cover - dependency missing
            raise DriverUnavailable(f"kafka-python is not importable: {exc}") from exc
        self.version = getattr(kafka, "__version__", "unknown")
        self._partitioner = DefaultPartitioner()
        self._murmur2 = kafka_python_murmur2
        self._clusters: dict[int, _LocalCluster] = {}

    def partition(self, impl: str, partitions: int, key: bytes | None) -> int | None:
        if impl != "kafka_python.default":
            raise ValueError(f"unknown kafka-python partitioner {impl!r}")
        if partitions < 1:
            raise ValueError("partitions must be >= 1")
        if key is None:
            # DefaultPartitioner uses random.choice() for a null serialized key.
            return None
        cluster = self._clusters.get(partitions)
        if cluster is None:
            cluster = _LocalCluster(partitions)
            self._clusters[partitions] = cluster
        result = self._partitioner.partition(
            "keywake",
            key,
            key,
            None,
            None,
            cluster,
        )
        return int(result)

    def hash(self, key: bytes) -> int:
        return to_signed32(self._murmur2(key))

    def info(self) -> dict[str, object]:
        return {"backend": "kafka-python", "version": self.version}
