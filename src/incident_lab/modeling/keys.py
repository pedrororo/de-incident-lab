"""Incident 16: missing surrogate keys / natural-key collisions.

Gupy and Workday both expose numeric ids ("48213").  A model keyed on ``job_id`` alone
merges two unrelated postings; SCD2 history and the skills bridge then point at the wrong
posting.  Fix: surrogate key = hash(source, job_id) (same recipe as
``dbt_utils.generate_surrogate_key``) + a UNIQUE(source, job_id) constraint.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict

NULL_TOKEN = "_dbt_utils_surrogate_key_null_"


def surrogate_key(*parts: object) -> str:
    """md5 of the parts joined by '-', NULL-safe, like dbt_utils.generate_surrogate_key."""
    joined = "-".join(NULL_TOKEN if p is None else str(p) for p in parts)
    return hashlib.md5(joined.encode("utf-8")).hexdigest()


def natural_key_collisions(rows: list[dict], key: str = "job_id",
                           scope: str = "source") -> dict[str, set[str]]:
    """Natural keys that appear under more than one scope value (e.g. two sources)."""
    seen: dict[str, set[str]] = defaultdict(set)
    for r in rows:
        seen[r[key]].add(r[scope])
    return {k: v for k, v in seen.items() if len(v) > 1}
