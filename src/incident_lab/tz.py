"""Incident 09: timezone (UTC vs BRT) schedule bug.

The business asks for "the report at 06:00 every day" meaning 06:00 in São Paulo
(BRT = UTC-3, no DST since 2019).  ``schedule="0 6 * * *"`` with a UTC start_date fires
at 03:00 BRT - before the partner export lands at 05:00 BRT - so the report is built on
yesterday's data.  Second trap: the "daily partition" date differs between UTC and BRT
for events between 21:00 and 23:59 BRT.  Third trap: *backfilling* pre-2019 dates where
America/Sao_Paulo still had DST (UTC-2 in summer).
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

BRT = ZoneInfo("America/Sao_Paulo")
UTC = timezone.utc


def fire_time_local(cron_hour: int, schedule_tz: ZoneInfo | timezone, day: date,
                    view_tz: ZoneInfo = BRT) -> datetime:
    """When does ``0 <cron_hour> * * *`` evaluated in ``schedule_tz`` fire, seen in view_tz?"""
    fire = datetime.combine(day, time(cron_hour), tzinfo=schedule_tz)
    return fire.astimezone(view_tz)


def business_date(ts_utc: str, tz: ZoneInfo = BRT) -> str:
    """Partition date as the business sees it."""
    return datetime.fromisoformat(ts_utc).astimezone(tz).date().isoformat()


def utc_offset_hours(day: date, tz: ZoneInfo = BRT) -> float:
    dt = datetime.combine(day, time(12), tzinfo=tz)
    return dt.utcoffset() / timedelta(hours=1)


def runs_before_source_ready(cron_hour: int, schedule_tz, source_ready_local: time,
                             days: list[date]) -> list[date]:
    """Guardrail: days on which the schedule fires before the source data is available."""
    bad = []
    for d in days:
        fire = fire_time_local(cron_hour, schedule_tz, d)
        ready = datetime.combine(fire.date(), source_ready_local, tzinfo=BRT)
        if fire < ready:
            bad.append(d)
    return bad
