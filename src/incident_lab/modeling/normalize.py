"""Incident 19: normalization mistakes (skills stored as a delimited string).

``skills = "Python, SQL; spark,  PySpark "`` violates 1NF: you cannot index it, count it,
or join on it, and "spark" vs "Spark" vs "pyspark" fragments the dimension.  Fix: canonical
``dim_skill`` + ``job_skill`` bridge (many-to-many).  The opposite mistake - over-normalizing
the analytical layer into 3NF snowflakes - is discussed in the incident README.
"""

from __future__ import annotations

import re

ALIASES = {"pyspark": "spark", "apache spark": "spark", "glue": "aws glue", "emr": "aws emr",
           "postgres": "postgresql", "py": "python"}


def split_skills(raw: str | None) -> list[str]:
    if not raw:
        return []
    parts = [p.strip().lower() for p in re.split(r"[,;/|]", raw)]
    canon = {ALIASES.get(p, p) for p in parts if p}
    return sorted(canon)


def violates_1nf(values: list[str | None]) -> bool:
    return any(v and re.search(r"[,;/|]", v) for v in values)


def bridge_rows(job_sk: str, raw: str | list[str] | None) -> list[tuple[str, str]]:
    skills = raw if isinstance(raw, list) else split_skills(raw)
    return [(job_sk, ALIASES.get(s.lower(), s.lower())) for s in skills]
