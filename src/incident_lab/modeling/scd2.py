"""Incident 17: SCD2 overlaps and gaps.

Correct SCD2 uses *half-open* intervals [valid_from, valid_to): the next version's
valid_from == previous valid_to, and exactly one open (current) row per entity.

Classic bugs:
* ``valid_to = next_from - 1 day`` on timestamp data -> gaps (an as-of query at 15:00
  on the change day finds no row).
* closed intervals + ``BETWEEN`` -> the change instant matches two rows (overlap).
* a re-run that inserts a new version without closing the old -> two current rows.
* unchanged attributes creating a new version on every load -> "version spam".
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta

TRACKED = ("title", "location", "workplace", "salary")


def build_scd2(observations: list[dict], key: str = "job_sk", ts: str = "observed_at",
               tracked: tuple[str, ...] = TRACKED) -> list[dict]:
    """Collapse raw observations into SCD2 versions with half-open intervals."""
    by_key: dict[str, list[dict]] = defaultdict(list)
    for o in observations:
        by_key[o[key]].append(o)
    out = []
    for k, obs in by_key.items():
        obs.sort(key=lambda o: o[ts])
        versions: list[dict] = []
        for o in obs:
            attrs = {c: o.get(c) for c in tracked}
            if versions and all(versions[-1][c] == attrs[c] for c in tracked):
                continue  # no change -> no new version
            if versions:
                versions[-1]["valid_to"] = o[ts]
                versions[-1]["is_current"] = 0
            versions.append({key: k, "valid_from": o[ts], "valid_to": None, "is_current": 1,
                             **attrs})
        out.extend(versions)
    return out


def build_scd2_buggy(observations: list[dict], key: str = "job_sk",
                     ts: str = "observed_at") -> list[dict]:
    """The bug shipped to prod: valid_to = next valid_from minus one day."""
    rows = build_scd2(observations, key, ts)
    for r in rows:
        if r["valid_to"]:
            r["valid_to"] = (datetime.fromisoformat(r["valid_to"]) - timedelta(days=1)).isoformat()
    return rows


def check_scd2(rows: list[dict], key: str = "job_sk") -> dict[str, list[str]]:
    """Return {"overlaps", "gaps", "multiple_current", "bad_interval"} entity lists."""
    issues: dict[str, list[str]] = {"overlaps": [], "gaps": [], "multiple_current": [],
                                    "bad_interval": []}
    by_key: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        by_key[r[key]].append(r)
    for k, vs in by_key.items():
        vs.sort(key=lambda r: r["valid_from"])
        if sum(r["is_current"] for r in vs) != 1:
            issues["multiple_current"].append(k)
        for r in vs:
            if r["valid_to"] is not None and r["valid_to"] <= r["valid_from"]:
                issues["bad_interval"].append(k)
        for prev, nxt in zip(vs, vs[1:], strict=False):
            if prev["valid_to"] is None or prev["valid_to"] > nxt["valid_from"]:
                issues["overlaps"].append(k)
            elif prev["valid_to"] < nxt["valid_from"]:
                issues["gaps"].append(k)
    return {name: sorted(set(v)) for name, v in issues.items()}


def as_of(rows: list[dict], key_value: str, at: str, key: str = "job_sk") -> list[dict]:
    return [r for r in rows if r[key] == key_value and r["valid_from"] <= at
            and (r["valid_to"] is None or at < r["valid_to"])]
