"""Locate the pinned driver runtimes under ``.runtime`` (never committed)."""

from __future__ import annotations

import os
from pathlib import Path

KAFKA_CLIENTS_VERSION = "3.9.2"
SLF4J_VERSION = "1.7.36"
KAFKAJS_VERSION = "2.2.4"
NODE_VERSION = "22.24.0"
LIBRDKAFKA_VERSION = "2.16.0"
JDK_VERSION = "21.0.13.1+2"


def runtime_dir() -> Path:
    """Runtime root: ``$KEYWAKE_RUNTIME`` or ``<repo>/.runtime``."""
    env = os.environ.get("KEYWAKE_RUNTIME")
    if env:
        return Path(env).expanduser().resolve()
    # src/keywake/runtime.py -> parents[2] is the repository root in a source checkout.
    return Path(__file__).resolve().parents[2] / ".runtime"


def driver_dir() -> Path:
    """Directory holding the Java/Node driver sources shipped inside the package."""
    return Path(__file__).resolve().parent / "drivers"


def node_bin(runtime: Path) -> Path:
    return runtime / "node" / "bin" / "node"


def kafkajs_path(runtime: Path) -> Path:
    return runtime / "nodejs" / "node_modules" / "kafkajs"


def java_bin(runtime: Path) -> Path:
    return runtime / "jdk" / "bin" / "java"


def java_classes(runtime: Path) -> Path:
    return runtime / "classes"


def jar_path(runtime: Path, name: str) -> Path:
    return runtime / "jars" / name


def kafka_classpath(runtime: Path) -> list[Path]:
    return [
        java_classes(runtime),
        jar_path(runtime, f"kafka-clients-{KAFKA_CLIENTS_VERSION}.jar"),
        jar_path(runtime, f"slf4j-api-{SLF4J_VERSION}.jar"),
        jar_path(runtime, f"slf4j-nop-{SLF4J_VERSION}.jar"),
    ]


def librdkafka_so(runtime: Path) -> Path:
    return runtime / "librdkafka" / "lib" / "librdkafka.so.1"


def backend_availability(runtime: Path | None = None) -> dict[str, dict[str, object]]:
    """Report which live backends are built locally, without starting them."""
    rt = runtime or runtime_dir()
    java_ok = java_bin(rt).exists() and all(p.exists() for p in kafka_classpath(rt))
    node_ok = node_bin(rt).exists() and kafkajs_path(rt).exists()
    native_ok = librdkafka_so(rt).exists()
    try:
        import kafka  # noqa: F401

        py_ok = True
        py_reason = ""
    except Exception as exc:  # pragma: no cover - dependency missing
        py_ok = False
        py_reason = str(exc)
    return {
        "java": {
            "available": java_ok,
            "detail": "pinned Temurin JDK 21 + kafka-clients 3.9.2 + compiled KeywakeJavaWorker"
            if java_ok
            else f"missing under {rt} (run scripts/setup_runtime.sh)",
        },
        "node": {
            "available": node_ok,
            "detail": f"pinned Node 22.24.0 + kafkajs {KAFKAJS_VERSION}"
            if node_ok
            else f"missing under {rt} (run scripts/setup_runtime.sh)",
        },
        "native": {
            "available": native_ok,
            "detail": f"pinned librdkafka {LIBRDKAFKA_VERSION} shared library"
            if native_ok
            else f"missing under {rt} (run scripts/setup_runtime.sh)",
        },
        "python_kafka": {
            "available": py_ok,
            "detail": "kafka-python 3.0.13 (installed Python dependency)" if py_ok else py_reason,
        },
        "ref": {"available": True, "detail": "pure-Python reference implementations"},
    }
