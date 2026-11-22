"""Guardrails for the Airflow incidents (06-09)."""

import sqlite3
from datetime import date, datetime, time, timedelta, timezone

import pytest

from incident_lab import intervals, pools, tz, warehouse

UTC = timezone.utc
DAY = timedelta(days=1)


# --- 06 catchup / backfill explosion --------------------------------------------------
def test_06_catchup_from_copied_start_date_explodes():
    runs = intervals.planned_runs(datetime(2025, 1, 1, tzinfo=UTC),
                                  datetime(2026, 11, 22, 8, tzinfo=UTC), DAY, catchup=True)
    assert len(runs) == 690
    with pytest.raises(intervals.BackfillTooLarge):
        intervals.guard_backfill(runs)


def test_06_no_catchup_schedules_only_latest_interval():
    runs = intervals.planned_runs(datetime(2025, 1, 1, tzinfo=UTC),
                                  datetime(2026, 11, 22, 8, tzinfo=UTC), DAY, catchup=False)
    assert runs == [(datetime(2026, 11, 21, tzinfo=UTC), datetime(2026, 11, 22, tzinfo=UTC))]


def test_06_explicit_backfill_is_throttled():
    runs = intervals.planned_runs(datetime(2026, 10, 1, tzinfo=UTC),
                                  datetime(2026, 11, 1, tzinfo=UTC), DAY, catchup=True)
    waves = intervals.backfill_waves(runs, max_active_runs=4)
    assert len(runs) == 31 and max(len(w) for w in waves) == 4


# --- 07 non-idempotent rerun ----------------------------------------------------------
@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    c.execute(warehouse.ddl())
    return c


def _count(conn, ds):
    return conn.execute("SELECT COUNT(*) FROM jobs_daily WHERE ds = ?", (ds,)).fetchone()[0]


def test_07_append_rerun_duplicates(conn, jobs):
    ds = jobs[0]["first_seen_at"][:10]
    rows = warehouse.rows_for_ds(jobs, ds)
    warehouse.load_append(conn, rows, ds)
    warehouse.load_append(conn, rows, ds)  # retry / "Clear" in the UI
    assert _count(conn, ds) == 2 * len(rows)


def test_07_partition_overwrite_is_idempotent(conn, jobs):
    ds = jobs[0]["first_seen_at"][:10]
    rows = warehouse.rows_for_ds(jobs, ds)
    for _ in range(3):
        warehouse.load_idempotent(conn, rows, ds)
    assert _count(conn, ds) == len(rows) > 0


# --- 08 sensor deadlock / pool starvation ---------------------------------------------
def _tasks():
    sensors = [pools.Task(f"wait_export_{i}", "sensor", waits_for=f"export_{i}") for i in range(4)]
    producers = [pools.Task(f"export_{i}", "producer", duration=2) for i in range(4)]
    return sensors + producers  # sensors get scheduled first


def test_08_poke_sensors_deadlock_the_pool():
    result = pools.simulate_pool(_tasks(), slots=4, sensor_mode="poke")
    assert result["deadlock"] and all(h.startswith("wait_") for h in result["holding"])


def test_08_reschedule_mode_releases_slots():
    result = pools.simulate_pool(_tasks(), slots=4, sensor_mode="reschedule")
    assert not result["deadlock"] and len(result["done"]) == 8


def test_08_guardrail_rule():
    assert pools.max_concurrent_sensors(slots=4, producers=4) == 0


# --- 09 timezone UTC vs BRT -----------------------------------------------------------
def test_09_utc_cron_fires_at_3am_brt():
    fire = tz.fire_time_local(6, UTC, date(2026, 11, 22))
    assert fire.hour == 3


def test_09_guardrail_schedule_after_source_ready():
    days = [date(2026, 11, d) for d in range(1, 8)]
    assert tz.runs_before_source_ready(6, UTC, time(5), days) == days  # bug: every day
    assert tz.runs_before_source_ready(6, tz.BRT, time(5), days) == []  # fix


def test_09_partition_date_differs_late_evening():
    assert tz.business_date("2026-11-22T01:30:00+00:00") == "2026-11-21"


def test_09_backfill_pre_2019_had_dst():
    assert tz.utc_offset_hours(date(2018, 1, 15)) == -2
    assert tz.utc_offset_hours(date(2026, 1, 15)) == -3
