"""Reusable data-quality guardrails (the "prevent" step of every incident)."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str = ""


def check_unique(rows: list[dict], keys: tuple[str, ...]) -> CheckResult:
    counts = Counter(tuple(r[k] for k in keys) for r in rows)
    dups = {k: c for k, c in counts.items() if c > 1}
    return CheckResult(f"unique{keys}", not dups, f"{len(dups)} duplicated keys")


def check_not_null(rows: list[dict], col: str) -> CheckResult:
    nulls = sum(1 for r in rows if r.get(col) in (None, ""))
    return CheckResult(f"not_null({col})", nulls == 0, f"{nulls} nulls")


def check_row_count_delta(previous: int, current: int, tolerance: float = 0.5) -> CheckResult:
    """Fail on a sudden drop or spike vs the previous run (classic silent-loss detector)."""
    if previous == 0:
        return CheckResult("row_count_delta", current >= 0, "no baseline")
    change = (current - previous) / previous
    return CheckResult("row_count_delta", abs(change) <= tolerance, f"{change:+.0%}")


def check_freshness(max_ts: str, now: datetime, max_age: timedelta) -> CheckResult:
    age = now - datetime.fromisoformat(max_ts)
    return CheckResult("freshness", age <= max_age, f"age={age}")


def check_referential(child: list[dict], fk: str, parent: list[dict], pk: str) -> CheckResult:
    parents = {p[pk] for p in parent}
    orphans = [c[fk] for c in child if c[fk] not in parents]
    return CheckResult(f"fk({fk}->{pk})", not orphans, f"{len(orphans)} orphans")


def run_all(checks: list[CheckResult]) -> None:
    failed = [c for c in checks if not c.passed]
    if failed:
        raise AssertionError("; ".join(f"{c.name}: {c.detail}" for c in failed))
