"""Incident 13: wrong partitioning.

``df.write.partitionBy("posted_at")`` on a *timestamp* creates one directory per distinct
second: millions of partitions, each with tiny files; the Glue crawler creates a table with
millions of partitions and every query times out.  Partitioning by ``job_id`` is the same
mistake.  Also: partitioning on a column nobody filters on gives zero pruning.
"""

from __future__ import annotations


def partition_values(rows: list[dict], cols: list[str]) -> set[tuple]:
    return {tuple(str(r.get(c)) for c in cols) for r in rows}


def estimated_files(rows: list[dict], cols: list[str], writer_tasks: int) -> int:
    """Worst case without a shuffle on the partition columns: tasks x partitions."""
    parts = len(partition_values(rows, cols))
    return parts * min(writer_tasks, max(1, len(rows)))


def check_scheme(rows: list[dict], cols: list[str], max_partitions: int = 2000,
                 min_rows_per_partition: int = 50) -> list[str]:
    """Guardrail returning human-readable problems (empty list == OK)."""
    problems = []
    n_parts = len(partition_values(rows, cols))
    if n_parts > max_partitions:
        problems.append(f"{n_parts} partitions > {max_partitions}")
    if rows and len(rows) / max(n_parts, 1) < min_rows_per_partition:
        problems.append(f"{len(rows) / n_parts:.1f} rows/partition < {min_rows_per_partition}")
    for c in cols:
        distinct = len({r.get(c) for r in rows})
        if rows and distinct / len(rows) > 0.5:
            problems.append(f"column {c!r} is near-unique ({distinct}/{len(rows)}): not a "
                            "partition key")
    return problems


def pruning_ratio(n_partitions: int, partitions_scanned: int) -> float:
    return 1 - partitions_scanned / n_partitions if n_partitions else 0.0

