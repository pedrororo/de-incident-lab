"""Incident 01: at-least-once delivery and idempotent sinks.

Kafka consumers commit offsets *after* processing (at-least-once).  A crash between
"write to sink" and "commit offset" makes the broker redeliver the uncommitted tail.
Exactly-once *end to end* therefore needs an idempotent (or transactional) sink:
dedup by posting id, keep the newest version.
"""

from __future__ import annotations

import sqlite3
from collections import Counter


def simulate_at_least_once(
    events: list[dict], commit_every: int, crash_after: int | None
) -> list[dict]:
    """Return the sequence of events the *sink* sees.

    The consumer processes events in order, commits every ``commit_every`` events and
    crashes once after processing ``crash_after`` events (before committing).  On restart
    it resumes from the last committed offset, so the uncommitted tail is delivered twice.
    """
    delivered: list[dict] = []
    committed = 0
    pos = 0
    crashed = False
    while pos < len(events):
        delivered.append(events[pos])
        pos += 1
        if not crashed and crash_after is not None and len(delivered) == crash_after:
            crashed = True
            pos = committed  # restart from last committed offset
            continue
        if pos % commit_every == 0:
            committed = pos
    return delivered


class AppendSink:
    """The bug: blindly appends every delivered event."""

    def __init__(self) -> None:
        self.rows: list[dict] = []

    def write(self, event: dict) -> None:
        self.rows.append(event["payload"])


class IdempotentSink:
    """The fix: upsert by job_id, ignore replays (event_id) and stale versions (seq)."""

    def __init__(self) -> None:
        self.rows: dict[str, dict] = {}
        self._versions: dict[str, int] = {}
        self._seen: set[str] = set()

    def write(self, event: dict) -> bool:
        if event["event_id"] in self._seen:
            return False
        self._seen.add(event["event_id"])
        job_id = event["payload"]["job_id"]
        if self._versions.get(job_id, -1) >= event["seq"]:
            return False  # out-of-order or replayed older version
        self._versions[job_id] = event["seq"]
        self.rows[job_id] = event["payload"]
        return True


def duplicate_keys(rows: list[dict], key: str = "job_id") -> dict[str, int]:
    counts = Counter(r[key] for r in rows)
    return {k: c for k, c in counts.items() if c > 1}


# --- SQLite sink used by the real consumer (runtime/consumer.py) -----------------

DDL = """
CREATE TABLE IF NOT EXISTS job_postings (
    job_id TEXT {pk},
    seq INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    company TEXT, title TEXT, location TEXT, workplace TEXT,
    posted_at TEXT, first_seen_at TEXT, last_seen_at TEXT,
    source TEXT, salary TEXT
)
"""
COLS = ("job_id", "seq", "event_id", "company", "title", "location", "workplace",
        "posted_at", "first_seen_at", "last_seen_at", "source", "salary")


def create_table(conn: sqlite3.Connection, idempotent: bool) -> None:
    conn.execute(DDL.format(pk="PRIMARY KEY" if idempotent else "NOT NULL"))


def _row(event: dict) -> tuple:
    p = event["payload"]
    salary = p.get("salary")
    return (p["job_id"], event["seq"], event["event_id"], p.get("company"), p.get("title"),
            p.get("location"), p.get("workplace"), p.get("posted_at"), p.get("first_seen_at"),
            p.get("last_seen_at"), p.get("source"), None if salary is None else str(salary))


def write_events(conn: sqlite3.Connection, events: list[dict], idempotent: bool) -> None:
    placeholders = ",".join("?" * len(COLS))
    if idempotent:
        updates = ",".join(f"{c}=excluded.{c}" for c in COLS if c != "job_id")
        sql = (f"INSERT INTO job_postings ({','.join(COLS)}) VALUES ({placeholders}) "
               f"ON CONFLICT(job_id) DO UPDATE SET {updates} WHERE excluded.seq > job_postings.seq")
    else:
        sql = f"INSERT INTO job_postings ({','.join(COLS)}) VALUES ({placeholders})"
    with conn:
        conn.executemany(sql, [_row(e) for e in events])
