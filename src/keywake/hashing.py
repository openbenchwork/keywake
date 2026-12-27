"""Hash primitives shared by the pure-Python reference partitioners."""

from __future__ import annotations

import zlib

_MASK32 = 0xFFFFFFFF


def to_signed32(value: int) -> int:
    """Interpret the low 32 bits of ``value`` as a signed two's-complement int32."""
    value &= _MASK32
    return value - 0x100000000 if value >= 0x80000000 else value


def to_positive(value: int) -> int:
    """Kafka's ``Utils.toPositive``: clear the sign bit (not ``abs``)."""
    return value & 0x7FFFFFFF


def murmur2(data: bytes) -> int:
    """Signed 32-bit MurmurHash2, matching ``org.apache.kafka.common.utils.Utils.murmur2``.

    This is the hash used by the Java producer's DefaultPartitioner for keyed
    records, and by the Java-compatible partitioners in KafkaJS 2.x,
    kafka-python and librdkafka's ``murmur2``/``murmur2_random``.
    """
    length = len(data)
    seed = 0x9747B28C
    m = 0x5BD1E995
    r = 24

    h = (seed ^ length) & _MASK32
    length4 = length // 4
    for i in range(length4):
        i4 = i * 4
        k = (
            data[i4]
            | (data[i4 + 1] << 8)
            | (data[i4 + 2] << 16)
            | (data[i4 + 3] << 24)
        )
        k = (k * m) & _MASK32
        k ^= k >> r
        k = (k * m) & _MASK32
        h = (h * m) & _MASK32
        h ^= k
        h &= _MASK32

    extra = length % 4
    base = length - extra
    if extra >= 3:
        h ^= data[base + 2] << 16
    if extra >= 2:
        h ^= data[base + 1] << 8
    if extra >= 1:
        h ^= data[base]
        h = (h * m) & _MASK32

    h ^= h >> 13
    h = (h * m) & _MASK32
    h ^= h >> 15
    return to_signed32(h)


def murmur2_unsigned(data: bytes) -> int:
    """MurmurHash2 as an unsigned 32-bit integer (kafka-python's internal form)."""
    return murmur2(data) & _MASK32


def crc32(data: bytes) -> int:
    """Unsigned CRC32 (zlib polynomial), as used by librdkafka's ``consistent*`` partitioners."""
    return zlib.crc32(data) & _MASK32


def fnv1a(data: bytes) -> int:
    """librdkafka's ``rd_fnv1a``: FNV-1a 32-bit followed by signed absolute value.

    ``src/rdfnv1a.c`` computes the hash in a signed 32-bit int and negates it
    when negative, "to match the Sarama NewHashPartitioner implementation",
    then returns it as uint32.
    """
    h = 0x811C9DC5
    for byte in data:
        h ^= byte
        h = (h * 0x01000193) & _MASK32
    signed = to_signed32(h)
    if signed < 0:
        signed = -signed
    return signed & _MASK32
