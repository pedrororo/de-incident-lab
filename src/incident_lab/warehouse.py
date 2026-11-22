"""Incident 07: non-idempotent task rerun duplicates data.

``INSERT INTO daily SELECT ...`` is fine on the happy path.  When the task is retried
(timeout after the insert committed, manual "Clear", backfill) the partition is inserted
again.  The idempotent pattern overwrites the *whole partition* for the run's ``ds`` in
one transaction (DELETE+INSERT, MERGE, or INSERT OVERWRITE PARTITION).

Works with any DB-API connection: sqlite3 in tests, psycopg2 in Airflow.
"""

from __future__ import annotations

COLUMNS = ("ds", "job_id", "company", "title", "source", "workplace")


def ddl() -> str:
    cols = ", ".join(f"{c} TEXT NOT NULL" for c in COLUMNS)
    return f"CREATE TABLE IF NOT EXISTS jobs_daily ({cols})"


def _ph(paramstyle: str) -> str:
    return "?" if paramstyle == "qmark" else "%s"


def _rows(rows: list[dict], ds: str) -> list[tuple]:
    return [(ds, r["job_id"], r["company"], r["title"], r["source"], r["workplace"]) for r in rows]


def load_append(conn, rows: list[dict], ds: str, paramstyle: str = "qmark") -> None:
    """The bug: a retry or clear appends the same partition again."""
    ph = ",".join([_ph(paramstyle)] * len(COLUMNS))
    cur = conn.cursor()
    cur.executemany(f"INSERT INTO jobs_daily ({','.join(COLUMNS)}) VALUES ({ph})", _rows(rows, ds))
    conn.commit()


def load_idempotent(conn, rows: list[dict], ds: str, paramstyle: str = "qmark") -> None:
    """The fix: replace the run's partition atomically -> rerunning N times == running once."""
    p = _ph(paramstyle)
    ph = ",".join([p] * len(COLUMNS))
    cur = conn.cursor()
    try:
        cur.execute(f"DELETE FROM jobs_daily WHERE ds = {p}", (ds,))
        cur.executemany(f"INSERT INTO jobs_daily ({','.join(COLUMNS)}) VALUES ({ph})",
                        _rows(rows, ds))
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def rows_for_ds(jobs: list[dict], ds: str) -> list[dict]:
    """Jobs first seen on ``ds`` (UTC date) - the daily batch."""
    return [j for j in jobs if j["first_seen_at"][:10] == ds]
