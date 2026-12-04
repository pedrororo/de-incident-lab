"""Incident 23: late-arriving data + an incremental model with a watermark misses rows.

The dbt-style incremental model on Snowflake::

    {{ config(materialized='incremental') }}
    SELECT ... FROM raw_events
    {% if is_incremental() %}
      WHERE event_time > (SELECT MAX(event_time) FROM {{ this }})
    {% endif %}

``event_time`` is when the posting changed at the ATS; rows reach ``raw_events`` minutes to
hours later (API retries, a source that batches every 2 h, a Snowpipe backlog).  A row whose
``event_time`` is older than the target's high-water mark when it lands is never selected: the
model is silently incomplete and nothing fails.

The fix has two halves that only work together:

1. a **lookback window**: ``WHERE event_time > MAX(event_time) - INTERVAL '<lateness SLA>'``
   (or, better, a watermark on the *load* time ``loaded_at`` / ``METADATA$START_SCAN_TIME``);
2. an **idempotent MERGE** on the event key (``unique_key='event_id'``,
   ``incremental_strategy='merge'``), because the lookback re-reads rows already loaded -
   with a plain append the overlap becomes duplicates.

Plus a reconciliation check (target vs source counts per day) for rows later than the window.
The SQL is SQLite; ``DELETE`` + ``INSERT`` in one transaction has the same end state as MERGE.
"""

from __future__ import annotations

import random
import sqlite3
from datetime import datetime, timedelta

FMT = "%Y-%m-%dT%H:%M:%S"


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE raw_events (event_id TEXT PRIMARY KEY, job_key TEXT, event_time TEXT, "
                 "loaded_at TEXT, title TEXT)")
    conn.execute("CREATE TABLE fct_events (event_id TEXT, job_key TEXT, event_time TEXT, title TEXT)")
    return conn


def sample_events(n: int = 240, seed: int = 23, day: str = "2026-11-24") -> list[dict]:
    """Most rows land 2-10 min after the event, ~15% are 30-150 min late, one is 6 h late."""
    rng = random.Random(seed)
    start = datetime.fromisoformat(day)
    out = []
    for i in range(n):
        ev = start + timedelta(seconds=rng.randrange(0, 86_400 - 3600))
        delay = timedelta(minutes=rng.randint(30, 150) if rng.random() < 0.15 else rng.randint(2, 10))
        if i == n // 2:
            delay = timedelta(hours=6)
        out.append({"event_id": f"e{i:04}", "job_key": f"gupy:{rng.randint(1, 60)}",
                    "event_time": ev.strftime(FMT), "loaded_at": (ev + delay).strftime(FMT),
                    "title": rng.choice(["Data Engineer", "Analytics Engineer", "Senior Data Engineer"])})
    return out


def land(conn: sqlite3.Connection, events: list[dict]) -> None:
    conn.executemany("INSERT INTO raw_events VALUES (:event_id, :job_key, :event_time, :loaded_at, :title)",
                     events)


def _batch(conn, run_at: str, lookback_min: int):
    hwm = conn.execute("SELECT MAX(event_time) FROM fct_events").fetchone()[0]
    since = ("" if hwm is None else
             (datetime.strptime(hwm, FMT) - timedelta(minutes=lookback_min)).strftime(FMT))
    # rows visible to this run = rows already loaded at run time
    return conn.execute("SELECT event_id, job_key, event_time, title FROM raw_events "
                        "WHERE loaded_at <= ? AND event_time > ?", (run_at, since)).fetchall()


def run_watermark(conn: sqlite3.Connection, run_at: str) -> int:
    """The bug: ``WHERE event_time > MAX(event_time)`` + append."""
    rows = _batch(conn, run_at, lookback_min=0)
    conn.executemany("INSERT INTO fct_events VALUES (?, ?, ?, ?)", rows)
    conn.commit()
    return len(rows)


def run_lookback_append(conn: sqlite3.Connection, run_at: str, lookback_min: int = 180) -> int:
    """Half a fix: the window catches late rows but re-appends the overlap (duplicates)."""
    rows = _batch(conn, run_at, lookback_min)
    conn.executemany("INSERT INTO fct_events VALUES (?, ?, ?, ?)", rows)
    conn.commit()
    return len(rows)


def run_lookback_merge(conn: sqlite3.Connection, run_at: str, lookback_min: int = 180) -> int:
    """The fix: lookback window + MERGE on ``event_id`` -> rerunnable, late rows picked up."""
    rows = _batch(conn, run_at, lookback_min)
    try:
        conn.executemany("DELETE FROM fct_events WHERE event_id = ?", [(r[0],) for r in rows])
        conn.executemany("INSERT INTO fct_events VALUES (?, ?, ?, ?)", rows)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return len(rows)


def hourly_runs(day: str = "2026-11-24", hours: int = 30) -> list[str]:
    start = datetime.fromisoformat(day)
    return [(start + timedelta(hours=h)).strftime(FMT) for h in range(1, hours + 1)]


def reconcile(conn: sqlite3.Connection) -> dict[str, int]:
    """The DQ check: per event day, source rows the target does not have (0 everywhere = complete)."""
    rows = conn.execute("""
        SELECT substr(r.event_time, 1, 10) d, COUNT(*) FROM raw_events r
        WHERE NOT EXISTS (SELECT 1 FROM fct_events f WHERE f.event_id = r.event_id)
        GROUP BY d ORDER BY d""").fetchall()
    return dict(rows)


def duplicates(conn: sqlite3.Connection) -> int:
    return conn.execute("SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM fct_events").fetchone()[0]


def max_lateness_minutes(conn: sqlite3.Connection) -> float:
    """Size the lookback from data, not from a guess: observed p100 of loaded_at - event_time."""
    return conn.execute("SELECT MAX((julianday(loaded_at) - julianday(event_time)) * 1440) "
                        "FROM raw_events").fetchone()[0]
