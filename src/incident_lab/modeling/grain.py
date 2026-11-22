"""Incidents 15 and 18: grain violations.

15 - fan-out join: ``postings JOIN job_skill`` multiplies each posting by its number of
     skills; ``COUNT(*)`` per company is now "skill mentions", not postings, and
     ``SUM(salary_min)`` is inflated.  Detect: row count after join > row count of the
     driving table; fix: aggregate before joining or COUNT(DISTINCT job_sk).
18 - OBT mixing grains: a One-Big-Table with one row per (job, day seen) that analysts
     count as "jobs".  Star schema states the grain per fact; an OBT must state it too.
"""

from __future__ import annotations

from collections import Counter, defaultdict


def fanout_factor(left: list[dict], right: list[dict], key: str) -> float:
    """Rows produced by an inner join / rows of the left table (1.0 = grain preserved)."""
    right_counts = Counter(r[key] for r in right)
    joined = sum(right_counts.get(row[key], 0) for row in left)
    return joined / len(left) if left else 0.0


def join(left: list[dict], right: list[dict], key: str) -> list[dict]:
    index: dict[object, list[dict]] = defaultdict(list)
    for r in right:
        index[r[key]].append(r)
    return [{**lrow, **rrow} for lrow in left for rrow in index.get(lrow[key], [])]


def count_by(rows: list[dict], group: str, distinct: str | None = None) -> dict:
    if distinct is None:
        return dict(Counter(r[group] for r in rows))
    seen: dict[object, set] = defaultdict(set)
    for r in rows:
        seen[r[group]].add(r[distinct])
    return {g: len(v) for g, v in seen.items()}


def assert_grain(rows: list[dict], grain: tuple[str, ...]) -> None:
    dups = [k for k, c in Counter(tuple(r[g] for g in grain) for r in rows).items() if c > 1]
    if dups:
        raise AssertionError(f"grain {grain} violated by {len(dups)} keys, e.g. {dups[:3]}")
