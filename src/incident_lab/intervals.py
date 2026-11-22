"""Incident 06: catchup / backfill explosion.

Airflow creates one DAG run per missed data interval between ``start_date`` and now
when ``catchup=True``.  A DAG copied with ``start_date=2025-01-01`` and deployed in
Nov 2026 schedules ~690 daily runs at once, saturating workers, the source API and
the warehouse.  Backfills must be explicit, bounded and throttled.
"""

from __future__ import annotations

from datetime import datetime, timedelta


def planned_runs(start: datetime, now: datetime, interval: timedelta, catchup: bool,
                 last_run_end: datetime | None = None) -> list[tuple[datetime, datetime]]:
    """Data intervals the scheduler would create (Airflow 2 semantics).

    A run for [s, s+interval) is only created once s+interval <= now.
    Without catchup only the latest complete interval is scheduled.
    """
    cursor = last_run_end or start
    runs = []
    while cursor + interval <= now:
        runs.append((cursor, cursor + interval))
        cursor += interval
    if not catchup and runs:
        return runs[-1:]
    return runs


class BackfillTooLarge(RuntimeError):
    pass


def guard_backfill(runs: list, max_runs: int = 31) -> None:
    """Guardrail: refuse to auto-schedule more than ``max_runs`` intervals."""
    if len(runs) > max_runs:
        first, last = runs[0][0], runs[-1][1]
        raise BackfillTooLarge(
            f"{len(runs)} runs from {first:%Y-%m-%d} to {last:%Y-%m-%d} exceed {max_runs}; "
            "use an explicit, throttled backfill (airflow dags backfill / max_active_runs)"
        )


def backfill_waves(runs: list, max_active_runs: int) -> list[list]:
    """Chunk a backfill into waves of at most ``max_active_runs`` concurrent runs."""
    return [runs[i:i + max_active_runs] for i in range(0, len(runs), max_active_runs)]
