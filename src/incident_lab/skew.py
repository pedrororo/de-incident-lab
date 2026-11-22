"""Incident 12: Spark data skew + executor OOM (the EMR job).

The gold job joins postings with skills and aggregates per source.  60% of rows come from
one source (linkedin), so after the shuffle one task gets most of the data: the stage
sits at 199/200 for an hour and finally dies with ``OutOfMemoryError`` / ``Container killed
by YARN for exceeding memory limits``.  Fixes: AQE skew join, salting, broadcast the
small side, avoid ``collect_list`` on hot keys, right-size ``spark.sql.shuffle.partitions``.
"""

from __future__ import annotations

import statistics
from collections import Counter

MB = 1024 * 1024


def key_counts(keys: list[str]) -> Counter:
    return Counter(keys)


def skew_report(counts: Counter) -> dict:
    values = sorted(counts.values())
    if not values:
        return {"max_over_median": 0.0, "top_key": None, "top_share": 0.0}
    median = statistics.median(values)
    top_key, top = counts.most_common(1)[0]
    return {
        "max_over_median": top / median if median else float("inf"),
        "top_key": top_key,
        "top_share": top / sum(values),
    }


def is_skewed(counts: Counter, factor: float = 5.0) -> bool:
    """Same rule as AQE: a partition is skewed if > factor x median (and big)."""
    return skew_report(counts)["max_over_median"] > factor


def salted_key(key: str, row_id: int, buckets: int) -> str:
    return f"{key}#{row_id % buckets}"


def salt_plan(counts: Counter, target_rows: int) -> dict[str, int]:
    """Salt buckets per key so no bucket exceeds ``target_rows`` (1 == no salting)."""
    return {k: max(1, -(-c // target_rows)) for k, c in counts.items()}


def shuffle_partitions(total_shuffle_bytes: int, target_bytes: int = 128 * MB) -> int:
    return max(1, -(-total_shuffle_bytes // target_bytes))


def oom_risk(largest_partition_bytes: int, executor_memory_bytes: int,
             memory_fraction: float = 0.6, cores: int = 4) -> bool:
    """Execution memory per task ~= executor_memory * spark.memory.fraction / cores."""
    per_task = executor_memory_bytes * memory_fraction / cores
    return largest_partition_bytes > per_task
