"""Incident 05: partition key skew and ordering.

``job-postings-raw`` is keyed by ``source`` (the agreed design): all events of a source
land on one partition, so per-job ordering holds - but a hot source (e.g. linkedin with
60% of volume) makes one partition hot and caps consumer parallelism at 1 for it.

Also: the Java client uses murmur2 for keyed records; librdkafka (confluent-kafka in
Python) defaults to ``consistent_random`` (CRC32).  Mixed producers => same key, different
partition => ordering silently broken.  Set ``partitioner=murmur2_random`` in Python.
"""

from __future__ import annotations

import statistics
from collections import Counter


def murmur2(data: bytes) -> int:
    """Port of org.apache.kafka.common.utils.Utils.murmur2 (signed 32-bit result)."""
    length = len(data)
    seed, m, r = 0x9747B28C, 0x5BD1E995, 24
    mask = 0xFFFFFFFF
    h = (seed ^ length) & mask
    for i in range(length // 4):
        i4 = i * 4
        k = data[i4] | (data[i4 + 1] << 8) | (data[i4 + 2] << 16) | (data[i4 + 3] << 24)
        k = (k * m) & mask
        k ^= k >> r
        k = (k * m) & mask
        h = (h * m) & mask
        h ^= k
    tail = length % 4
    base = length & ~3
    if tail >= 3:
        h ^= data[base + 2] << 16
    if tail >= 2:
        h ^= data[base + 1] << 8
    if tail >= 1:
        h ^= data[base]
        h = (h * m) & mask
    h ^= h >> 13
    h = (h * m) & mask
    h ^= h >> 15
    return h - (1 << 32) if h & 0x80000000 else h


def partition_for(key: str, num_partitions: int) -> int:
    """Kafka default partitioner for a non-null key (toPositive(murmur2) % n)."""
    return (murmur2(key.encode("utf-8")) & 0x7FFFFFFF) % num_partitions


def partition_load(keys: list[str], num_partitions: int) -> list[int]:
    load = [0] * num_partitions
    for k in keys:
        load[partition_for(k, num_partitions)] += 1
    return load


def skew_ratio(load: list[int]) -> float:
    """max / mean over partitions; 1.0 is perfectly even."""
    mean = statistics.mean(load) if load else 0
    return max(load) / mean if mean else 0.0


def ordering_violations(records: list[dict], key: str = "job_id", seq: str = "seq") -> list[str]:
    """Keys whose consumed ``seq`` went backwards (records in consumption order)."""
    last: dict[str, int] = {}
    bad = []
    for r in records:
        if r[seq] < last.get(r[key], -1):
            bad.append(r[key])
        last[r[key]] = max(r[seq], last.get(r[key], -1))
    return bad


def hot_keys(keys: list[str], share: float = 0.3) -> list[str]:
    total = len(keys)
    return [k for k, c in Counter(keys).most_common() if total and c / total >= share]
