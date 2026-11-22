"""Incident 11: the small-files problem.

A streaming or per-record writer (or ``repartition(200)`` on a tiny dataset) leaves
thousands of 2-10 KB Parquet files.  Every reader pays S3 LIST + GET + footer parsing per
file; Athena/Spark planning time explodes and costs follow.  Target: 128-512 MB files.
"""

from __future__ import annotations

from collections import defaultdict

MB = 1024 * 1024


def partition_of(key: str) -> str:
    return key.rsplit("/", 1)[0]


def small_file_report(files: list[dict], small_bytes: int = 32 * MB) -> dict:
    """``files``: {"key", "size"}."""
    if not files:
        return {"files": 0, "small_pct": 0.0, "avg_mb": 0.0, "files_per_partition": 0.0}
    small = sum(1 for f in files if f["size"] < small_bytes)
    parts = {partition_of(f["key"]) for f in files}
    total = sum(f["size"] for f in files)
    return {
        "files": len(files),
        "small_pct": small / len(files),
        "avg_mb": total / len(files) / MB,
        "files_per_partition": len(files) / len(parts),
    }


def plan_compaction(files: list[dict], target_bytes: int = 128 * MB) -> dict[str, list[list[str]]]:
    """First-fit-decreasing bin packing *within* each partition (never mix partitions)."""
    by_part: dict[str, list[dict]] = defaultdict(list)
    for f in files:
        by_part[partition_of(f["key"])].append(f)
    plan: dict[str, list[list[str]]] = {}
    for part, fs in by_part.items():
        bins: list[tuple[int, list[str]]] = []
        for f in sorted(fs, key=lambda x: -x["size"]):
            for i, (used, keys) in enumerate(bins):
                if used + f["size"] <= target_bytes:
                    bins[i] = (used + f["size"], keys + [f["key"]])
                    break
            else:
                bins.append((f["size"], [f["key"]]))
        plan[part] = [keys for _, keys in bins]
    return plan


def output_files_for(total_bytes: int, target_bytes: int = 128 * MB) -> int:
    """How many output files (coalesce/repartition N) a write should produce."""
    return max(1, -(-total_bytes // target_bytes))
