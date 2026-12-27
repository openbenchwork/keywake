"""ctypes bindings to librdkafka's exported partitioner functions.

The pinned librdkafka shared library is built from upstream source by
``scripts/setup_runtime.sh``. No broker or network connection is created: a
producer handle and topic handle are allocated only because the real exported
partitioner callbacks take them as arguments (the random partitioners inspect
topic availability).
"""

from __future__ import annotations

import ctypes
from pathlib import Path

from .runtime import librdkafka_so, runtime_dir

_RD_KAFKA_PRODUCER = 0
_P_FUNCS = (
    "consistent",
    "consistent_random",
    "murmur2",
    "murmur2_random",
    "fnv1a",
    "fnv1a_random",
    "random",
)
_RANDOM_ON_NULL = {"random", "consistent_random", "murmur2_random", "fnv1a_random"}
_RANDOM_ON_EMPTY = {"consistent_random"}
_RANDOM_ALWAYS = {"random"}


class DriverUnavailable(RuntimeError):
    """Raised when a pinned runtime or driver backend is not built/available."""


class LibrdkafkaPartitioners:
    """Real librdkafka partitioner callbacks called in-process through ctypes."""

    def __init__(self, runtime: Path | None = None) -> None:
        rt = runtime or runtime_dir()
        so = librdkafka_so(rt)
        if not so.exists():
            raise DriverUnavailable(
                f"librdkafka shared library not found at {so}; run scripts/setup_runtime.sh"
            )
        self._lib = ctypes.CDLL(str(so))
        self._lib.rd_kafka_version_str.restype = ctypes.c_char_p
        self._lib.rd_kafka_version_str.argtypes = []
        self.version = self._lib.rd_kafka_version_str().decode("ascii")

        self._lib.rd_kafka_conf_new.restype = ctypes.c_void_p
        self._lib.rd_kafka_conf_new.argtypes = []
        self._lib.rd_kafka_conf_set.restype = ctypes.c_int
        self._lib.rd_kafka_conf_set.argtypes = [
            ctypes.c_void_p,
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_size_t,
        ]
        self._lib.rd_kafka_new.restype = ctypes.c_void_p
        self._lib.rd_kafka_new.argtypes = [
            ctypes.c_int,
            ctypes.c_void_p,
            ctypes.c_char_p,
            ctypes.c_size_t,
        ]
        self._lib.rd_kafka_topic_new.restype = ctypes.c_void_p
        self._lib.rd_kafka_topic_new.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p]
        self._lib.rd_kafka_topic_destroy.argtypes = [ctypes.c_void_p]
        self._lib.rd_kafka_destroy.argtypes = [ctypes.c_void_p]

        conf = self._lib.rd_kafka_conf_new()
        if not conf:
            raise DriverUnavailable("rd_kafka_conf_new failed")
        err = ctypes.create_string_buffer(512)
        # silence the expected "No bootstrap.servers configured" warning
        self._lib.rd_kafka_conf_set(conf, b"log_level", b"0", err, len(err))
        self._rk = self._lib.rd_kafka_new(_RD_KAFKA_PRODUCER, conf, err, len(err))
        if not self._rk:
            raise DriverUnavailable(f"rd_kafka_new failed: {err.value.decode('utf-8', 'replace')}")
        self._rkt = self._lib.rd_kafka_topic_new(self._rk, b"keywake", None)
        if not self._rkt:
            self._lib.rd_kafka_destroy(self._rk)
            raise DriverUnavailable("rd_kafka_topic_new failed")

        self._fns: dict[str, ctypes._CFuncPtr] = {}
        argtypes = [
            ctypes.c_void_p,
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.c_int32,
            ctypes.c_void_p,
            ctypes.c_void_p,
        ]
        for name in _P_FUNCS:
            fn = getattr(self._lib, f"rd_kafka_msg_partitioner_{name}")
            fn.restype = ctypes.c_int32
            fn.argtypes = argtypes
            self._fns[name] = fn
        self._closed = False

    def _raw(self, name: str, partitions: int, key: bytes | None) -> int:
        fn = self._fns[name]
        if key is None:
            # NULL pointer, keylen 0: exactly what a producer passes for a null key
            return int(fn(self._rkt, None, 0, partitions, None, None))
        # A non-NULL buffer even for a zero-length key (distinguishes b"" from None)
        buf = ctypes.create_string_buffer(key, max(len(key), 1))
        return int(fn(self._rkt, buf, len(key), partitions, None, None))

    def partition(self, impl: str, partitions: int, key: bytes | None) -> int | None:
        """Model deterministic outcome; ``None`` means the real callback is nondeterministic here."""
        if partitions < 1:
            raise ValueError("partitions must be >= 1")
        name = impl.removeprefix("librdkafka.")
        if name not in self._fns:
            raise ValueError(f"unknown librdkafka partitioner {impl!r}")
        if name in _RANDOM_ALWAYS:
            return None
        if key is None and name in _RANDOM_ON_NULL:
            return None
        if key is not None and len(key) == 0 and name in _RANDOM_ON_EMPTY:
            return None
        return self._raw(name, partitions, key)

    def raw_call(self, impl: str, partitions: int, key: bytes | None) -> int:
        """Call the real C callback once, even where it is random (for probes/tests)."""
        name = impl.removeprefix("librdkafka.")
        if name not in self._fns:
            raise ValueError(f"unknown librdkafka partitioner {impl!r}")
        return self._raw(name, partitions, key)

    def info(self) -> dict[str, object]:
        return {"backend": "librdkafka", "version": self.version}

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._rkt:
            self._lib.rd_kafka_topic_destroy(self._rkt)
        if self._rk:
            self._lib.rd_kafka_destroy(self._rk)
        self._rkt = None
        self._rk = None

    def __del__(self) -> None:  # pragma: no cover - best effort cleanup
        try:
            self.close()
        except Exception:
            pass
