"""Partitioner driver backends: pinned Java/Node subprocess workers, librdkafka, kafka-python, and pure-Python refs."""

from __future__ import annotations

import os
import subprocess
import threading
from collections import deque
from pathlib import Path
from typing import Any, Iterable

from . import __version__
from .hashing import murmur2
from .kafka_python_backend import KafkaPythonPartitioners
from .librdkafka import DriverUnavailable, LibrdkafkaPartitioners
from .partitioners import PARTITIONERS, ref_partition, resolve_partitioner
from .runtime import (
    driver_dir,
    java_bin,
    kafka_classpath,
    kafkajs_path,
    node_bin,
    runtime_dir,
)

BATCH_TOKENS = 4096


def encode_token(key: bytes | None) -> str:
    """Wire token: N = null key, E = empty non-null key, otherwise hex bytes."""
    if key is None:
        return "N"
    if len(key) == 0:
        return "E"
    return key.hex()


class SubprocessWorker:
    """Line-oriented persistent worker with a background stderr drain."""

    def __init__(self, name: str, cmd: list[str], env: dict[str, str]) -> None:
        self.name = name
        try:
            self._proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                bufsize=1,
                env=env,
            )
        except OSError as exc:
            raise DriverUnavailable(f"cannot start {name} worker: {exc}") from exc
        self._lock = threading.Lock()
        self._stderr: deque[str] = deque(maxlen=20)
        self._drain = threading.Thread(target=self._drain_stderr, daemon=True)
        self._drain.start()

    def _drain_stderr(self) -> None:
        stream = self._proc.stderr
        if stream is None:
            return
        for line in stream:
            self._stderr.append(line.rstrip("\n"))

    def _stderr_tail(self) -> str:
        return " | ".join(self._stderr)

    def request(self, line: str) -> str:
        with self._lock:
            if self._proc.poll() is not None:
                raise DriverUnavailable(
                    f"{self.name} worker exited with {self._proc.returncode}: {self._stderr_tail()}"
                )
            assert self._proc.stdin is not None and self._proc.stdout is not None
            try:
                self._proc.stdin.write(line + "\n")
                self._proc.stdin.flush()
                response = self._proc.stdout.readline()
            except (BrokenPipeError, OSError) as exc:
                raise DriverUnavailable(f"{self.name} worker pipe failed: {exc}") from exc
            if not response:
                code = self._proc.poll()
                raise DriverUnavailable(
                    f"{self.name} worker closed stdout (exit {code}): {self._stderr_tail()}"
                )
            response = response.rstrip("\n")
            if response.startswith("ERR "):
                raise DriverUnavailable(f"{self.name} worker error: {response[4:]}")
            return response

    def close(self) -> None:
        proc = self._proc
        if proc.poll() is None:
            try:
                if proc.stdin:
                    proc.stdin.close()
                proc.wait(timeout=5)
            except Exception:
                proc.kill()
                proc.wait(timeout=5)
        for stream in (proc.stdout, proc.stderr):
            try:
                if stream:
                    stream.close()
            except Exception:
                pass


class JavaBackend:
    backend = "java"

    def __init__(self, runtime: Path) -> None:
        java = java_bin(runtime)
        classpath = kafka_classpath(runtime)
        missing = [str(p) for p in [java, *classpath] if not p.exists()]
        if missing:
            raise DriverUnavailable(
                "Java driver runtime missing ("
                + ", ".join(missing)
                + "); run scripts/setup_runtime.sh"
            )
        self._worker = SubprocessWorker(
            "java",
            [
                str(java),
                "-Xmx128m",
                "-XX:+UseSerialGC",
                "-XX:TieredStopAtLevel=1",
                "-cp",
                os.pathsep.join(str(p) for p in classpath),
                "KeywakeJavaWorker",
            ],
            env=dict(os.environ),
        )
        info = self._worker.request("INFO").split()
        # "java.default <java.version> kafka-clients <version>"
        self.version = info[1] if len(info) > 1 else "unknown"
        self.kafka_clients_version = info[3] if len(info) > 3 else "unknown"

    def partition_many(self, impl: str, partitions: int, keys: list[bytes | None]) -> list[int | None]:
        if impl != "java.default":
            raise ValueError(f"unknown Java partitioner {impl!r}")
        results: list[int | None] = []
        for start in range(0, len(keys), BATCH_TOKENS):
            chunk = keys[start : start + BATCH_TOKENS]
            line = f"P java.default {partitions} " + " ".join(encode_token(k) for k in chunk)
            tokens = self._worker.request(line).split()
            if len(tokens) != len(chunk):
                raise DriverUnavailable("Java worker returned a mismatched batch")
            results.extend(None if t == "R" else int(t) for t in tokens)
        return results

    def hash(self, impl: str, key: bytes | None) -> int | None:
        if impl != "java.default":
            raise ValueError(f"unknown Java hash {impl!r}")
        response = self._worker.request("H " + encode_token(key))
        return None if response == "N" else int(response)

    def info(self) -> dict[str, Any]:
        return {
            "backend": "java",
            "jdk": self.version,
            "kafka_clients": self.kafka_clients_version,
        }

    def close(self) -> None:
        self._worker.close()


class NodeBackend:
    backend = "node"

    def __init__(self, runtime: Path) -> None:
        node = node_bin(runtime)
        kafkajs = kafkajs_path(runtime)
        script = driver_dir() / "node" / "keywake_worker.js"
        missing = [str(p) for p in (node, kafkajs, script) if not p.exists()]
        if missing:
            raise DriverUnavailable(
                "Node driver runtime missing ("
                + ", ".join(missing)
                + "); run scripts/setup_runtime.sh"
            )
        env = dict(os.environ)
        env["KEYWAKE_KAFKAJS_PATH"] = str(kafkajs)
        self._worker = SubprocessWorker("node", [str(node), str(script)], env=env)
        info = self._worker.request("INFO").split()
        # "kafkajs.default <kafkajs.version> node <node.version>"
        self.kafkajs_version = info[1] if len(info) > 1 else "unknown"
        self.node_version = info[3] if len(info) > 3 else "unknown"

    def partition_many(self, impl: str, partitions: int, keys: list[bytes | None]) -> list[int | None]:
        if impl not in ("kafkajs.default", "kafkajs.legacy"):
            raise ValueError(f"unknown KafkaJS partitioner {impl!r}")
        results: list[int | None] = []
        for start in range(0, len(keys), BATCH_TOKENS):
            chunk = keys[start : start + BATCH_TOKENS]
            line = f"P {impl} {partitions} " + " ".join(encode_token(k) for k in chunk)
            tokens = self._worker.request(line).split()
            if len(tokens) != len(chunk):
                raise DriverUnavailable("Node worker returned a mismatched batch")
            results.extend(None if t == "R" else int(t) for t in tokens)
        return results

    def hash(self, impl: str, key: bytes | None) -> int | None:
        fn = {"kafkajs.default": "default", "kafkajs.legacy": "legacy"}.get(impl)
        if fn is None:
            raise ValueError(f"unknown KafkaJS hash {impl!r}")
        response = self._worker.request(f"H {fn} {encode_token(key)}")
        return None if response == "N" else int(response)

    def probe(self, impl: str, partitions: int, key: bytes | None, count: int) -> list[int]:
        """Repeated real partitioner calls with fresh instances (exposes null-key randomization)."""
        response = self._worker.request(f"PROBE {impl} {partitions} {encode_token(key)} {count}")
        return [int(t) for t in response.split()]

    def info(self) -> dict[str, Any]:
        return {"backend": "kafkajs", "kafkajs": self.kafkajs_version, "node": self.node_version}

    def close(self) -> None:
        self._worker.close()


class Drivers:
    """Lazy facade over all partitioner backends."""

    def __init__(self, runtime: Path | None = None) -> None:
        self.runtime = runtime or runtime_dir()
        self._backends: dict[str, Any] = {}
        self._java: JavaBackend | None = None
        self._node: NodeBackend | None = None

    # -- backend lifecycle -------------------------------------------------
    def _get(self, backend: str) -> Any:
        if backend in self._backends:
            return self._backends[backend]
        if backend == "java":
            self._java = JavaBackend(self.runtime)
            obj: Any = self._java
        elif backend == "node":
            self._node = NodeBackend(self.runtime)
            obj = self._node
        elif backend == "native":
            obj = LibrdkafkaPartitioners(self.runtime)
        elif backend == "python_kafka":
            obj = KafkaPythonPartitioners()
        else:
            raise ValueError(f"unknown backend {backend!r}")
        self._backends[backend] = obj
        return obj

    def close(self) -> None:
        for backend, obj in self._backends.items():
            try:
                if backend in ("java", "node"):
                    obj.close()
                elif backend == "native":
                    obj.close()
            except Exception:  # pragma: no cover - best effort
                pass
        self._backends.clear()

    def __enter__(self) -> Drivers:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- partition/hash API ------------------------------------------------
    def partition(self, impl: str, partitions: int, key: bytes | None) -> int | None:
        return self.partition_many(impl, partitions, [key])[0]

    def partition_many(
        self, impl: str, partitions: int, keys: Iterable[bytes | None]
    ) -> list[int | None]:
        if partitions < 1:
            raise ValueError("partitions must be >= 1")
        info = resolve_partitioner(impl)
        key_list = list(keys)
        if not key_list:
            return []
        if info.backend == "ref":
            return [ref_partition(impl, partitions, key) for key in key_list]
        obj = self._get(info.backend)
        if info.backend == "java":
            return obj.partition_many(impl, partitions, key_list)
        if info.backend == "node":
            return obj.partition_many(impl, partitions, key_list)
        return [obj.partition(impl, partitions, key) for key in key_list]

    def hash(self, impl: str, key: bytes | None) -> int | None:
        """Signed 32-bit hash as computed by the named implementation (where exposed)."""
        info = resolve_partitioner(impl)
        if info.backend == "native":
            raise ValueError(
                "librdkafka's exported partitioner API does not expose a standalone hash; "
                "use `keywake partition` instead"
            )
        if key is None and impl != "ref.murmur2":
            return None
        if impl == "ref.murmur2":
            return None if key is None else murmur2(key)
        if info.backend == "python_kafka":
            if key is None:
                return None
            return self._get("python_kafka").hash(key)
        if info.backend == "java":
            return self._get("java").hash(impl, key)
        if info.backend == "node":
            return self._get("node").hash(impl, key)
        raise ValueError(f"hash is not supported for {impl!r}")

    def probe(self, impl: str, partitions: int, key: bytes | None, count: int = 16) -> list[int]:
        """Repeated real calls, for live demonstration of nondeterministic routing."""
        info = resolve_partitioner(impl)
        if info.backend == "node":
            return self._get("node").probe(impl, partitions, key, count)
        if info.backend == "native":
            obj = self._get("native")
            return [obj.raw_call(impl, partitions, key) for _ in range(count)]
        if info.backend == "python_kafka":
            # Repeated real DefaultPartitioner calls: null serialized keys hit random.choice,
            # keyed (including empty) serialized keys hit the deterministic murmur2 path.
            from kafka.partitioner.default import DefaultPartitioner

            from .kafka_python_backend import _LocalCluster

            partitioner = DefaultPartitioner()
            cluster = _LocalCluster(partitions)
            out = []
            for _ in range(count):
                res = partitioner.partition("keywake", key, key, None, None, cluster)
                out.append(int(res))
            return out
        if info.backend == "ref":
            raise ValueError("probe is only meaningful for live backends")
        raise DriverUnavailable(f"probe is not implemented for backend {info.backend}")

    # -- metadata ----------------------------------------------------------
    def info_for(self, impl: str) -> dict[str, Any]:
        info = resolve_partitioner(impl)
        entry: dict[str, Any] = {
            "impl": impl,
            "label": info.label,
            "upstream": info.upstream,
            "backend": info.backend,
            "null_key": info.null_key,
            "empty_key": info.empty_key,
        }
        if info.backend in ("java", "node", "native", "python_kafka"):
            entry["driver"] = self._get(info.backend).info()
        else:
            entry["driver"] = {"backend": "keywake-ref", "keywake": __version__}
        return entry

    def versions(self) -> dict[str, Any]:
        out: dict[str, Any] = {"keywake": __version__, "runtime": str(self.runtime)}
        for backend, obj in self._backends.items():
            out[backend] = obj.info()
        return out


__all__ = [
    "Drivers",
    "DriverUnavailable",
    "PARTITIONERS",
    "encode_token",
]
