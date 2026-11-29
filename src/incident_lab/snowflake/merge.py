"""Incident 20: ``MERGE`` from a stream inserts duplicates.

A Snowflake stream on the raw table returns *every* change since the last consumption, so one
posting can appear several times in one batch (created, then edited twice).  ``MERGE`` decides
MATCHED / NOT MATCHED against the target *as it was when the statement started*: if the key is
new, every source version is NOT MATCHED and every one is inserted -> duplicates.  If the key
already exists, several source rows update the same target row; Snowflake raises
"Duplicate row detected during DML action" (``ERROR_ON_NONDETERMINISTIC_MERGE = TRUE``, the
default) or, with the parameter off, picks an arbitrary version.

The fix is to reduce the source to one row per key *before* the ``MERGE``::

    MERGE INTO dim_posting t
    USING (SELECT * FROM posting_stream
           QUALIFY ROW_NUMBER() OVER (PARTITION BY job_key ORDER BY updated_at DESC, seq DESC) = 1) s
    ON t.job_key = s.job_key
    WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET ...
    WHEN NOT MATCHED THEN INSERT ...

SQLite has no ``QUALIFY`` and no ``MERGE``: the dedup is a ``ROW_NUMBER`` subquery and the
merge is the two statements Snowflake evaluates against one snapshot (UPDATE matched, INSERT
not matched), which reproduces both the bug and the fix exactly.
"""

from __future__ import annotations

import sqlite3

COLUMNS = ("job_key", "title", "workplace", "salary", "updated_at", "seq")


class NondeterministicMerge(Exception):
    """Snowflake: 100090 (42P18): Duplicate row detected during DML action."""


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    cols = "job_key TEXT NOT NULL, title TEXT, workplace TEXT, salary REAL, updated_at TEXT, seq INTEGER"
    conn.execute(f"CREATE TABLE dim_posting ({cols})")
    conn.execute(f"CREATE TABLE posting_stream ({cols}, metadata_action TEXT DEFAULT 'INSERT')")
    return conn


def load_stream(conn: sqlite3.Connection, rows: list[dict]) -> None:
    conn.execute("DELETE FROM posting_stream")  # a stream is emptied once a DML consumes it
    conn.executemany(f"INSERT INTO posting_stream ({','.join(COLUMNS)}) VALUES ({','.join('?' * 6)})",
                     [tuple(r[c] for c in COLUMNS) for r in rows])


DEDUP_SQL = """
SELECT {cols} FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY job_key ORDER BY updated_at DESC, seq DESC) AS rn
  FROM posting_stream) WHERE rn = 1
"""


def _merge(conn: sqlite3.Connection, source_sql: str, strict: bool) -> None:
    cols = ",".join(COLUMNS)
    conn.execute("DROP TABLE IF EXISTS _src")
    conn.execute(f"CREATE TEMP TABLE _src AS {source_sql.format(cols=cols)}")
    if strict:
        hit = conn.execute("SELECT s.job_key FROM _src s JOIN dim_posting t USING (job_key) "
                           "GROUP BY s.job_key HAVING COUNT(*) > 1 LIMIT 1").fetchone()
        if hit:
            raise NondeterministicMerge(f"Duplicate row detected during DML action: {hit[0]}")
    # snapshot semantics: decide NOT MATCHED before any row is written
    new = conn.execute(f"SELECT {cols} FROM _src s WHERE NOT EXISTS "
                       "(SELECT 1 FROM dim_posting t WHERE t.job_key = s.job_key)").fetchall()
    conn.execute("""
        UPDATE dim_posting AS t SET title = s.title, workplace = s.workplace, salary = s.salary,
               updated_at = s.updated_at, seq = s.seq
        FROM _src AS s WHERE t.job_key = s.job_key AND s.updated_at >= t.updated_at""")
    conn.executemany(f"INSERT INTO dim_posting ({cols}) VALUES ({','.join('?' * 6)})", new)
    conn.commit()


def merge_naive(conn: sqlite3.Connection, strict: bool = False) -> None:
    """The bug: ``MERGE ... USING posting_stream`` straight from the stream."""
    _merge(conn, "SELECT {cols} FROM posting_stream", strict)


def merge_dedup(conn: sqlite3.Connection, strict: bool = True) -> None:
    """The fix: ``QUALIFY ROW_NUMBER() ... = 1`` on the source, then ``MERGE``."""
    _merge(conn, DEDUP_SQL, strict)


def duplicate_keys(conn: sqlite3.Connection) -> list[str]:
    """The guardrail query (dbt ``unique`` test on the merge key)."""
    return [r[0] for r in conn.execute(
        "SELECT job_key FROM dim_posting GROUP BY job_key HAVING COUNT(*) > 1 ORDER BY 1")]


def stream_batch() -> list[dict]:
    """One stream batch: j1 created + edited twice, j2 created, j3 created + edited once."""
    def r(k, title, ts, seq, salary=None, wp="remote"):
        return {"job_key": k, "title": title, "workplace": wp, "salary": salary, "updated_at": ts,
                "seq": seq}
    return [
        r("gupy:101", "Data Engineer", "2026-11-20T09:00:00", 1),
        r("gupy:101", "Data Engineer II", "2026-11-20T11:00:00", 2),
        r("gupy:101", "Senior Data Engineer", "2026-11-20T15:00:00", 3, salary=18000.0),
        r("lever:7", "Analytics Engineer", "2026-11-20T10:00:00", 4, wp="hybrid"),
        r("workday:55", "Data Platform Engineer", "2026-11-20T08:00:00", 5),
        r("workday:55", "Data Platform Engineer", "2026-11-20T08:00:00", 6, salary=15000.0),
    ]
