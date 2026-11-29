"""Incident 24: an accidental DELETE, recovered with Time Travel - and the governance gaps behind it.

Time Travel in Snowflake: every DML creates a new table version (micro-partitions are
immutable); old versions stay queryable for ``DATA_RETENTION_TIME_IN_DAYS`` (default 1, up to 90
on Enterprise; 0 disables it, TRANSIENT/TEMPORARY tables allow at most 1).  After that, 7 days of
Fail-safe that only Snowflake Support can restore from.  Recovery recipes::

    SELECT * FROM fct_job_snapshot AT(OFFSET => -60*30);                -- 30 min ago
    SELECT * FROM fct_job_snapshot BEFORE(STATEMENT => '<query_id>');   -- just before the DELETE
    INSERT INTO fct_job_snapshot
      SELECT * FROM fct_job_snapshot BEFORE(STATEMENT => '<query_id>')
      EXCEPT SELECT * FROM fct_job_snapshot;                           -- put back only what is gone
    CREATE TABLE fct_job_snapshot_restored CLONE fct_job_snapshot BEFORE(STATEMENT => '<query_id>');
    UNDROP TABLE fct_job_snapshot;                                      -- for a DROP

The local stand-in: :class:`VersionedTable` keeps a copy of the table after every DML
(``<table>__v<N>`` in SQLite, stamped with a timestamp and a statement id) and enforces the
retention window, which is exactly the behaviour you reason about in the incident.

Governance, the "why could this happen at all" half:

* role hierarchy + grants (``GRANT SELECT ... TO ROLE ANALYST``; roles inherit the roles granted
  to them).  The incident: someone "fixed" a permission error with ``GRANT ALL``;
* a masking policy on salary, evaluated per querying role::

    CREATE MASKING POLICY salary_mask AS (v NUMBER) RETURNS NUMBER ->
      CASE WHEN IS_ROLE_IN_SESSION('HR_ANALYST') THEN v ELSE NULL END;
    ALTER TABLE fct_job_snapshot MODIFY COLUMN salary SET MASKING POLICY salary_mask;
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta


class TimeTravelUnavailable(Exception):
    """Snowflake: 000707 (02000): Time travel data is not available for table ..."""


class VersionedTable:
    def __init__(self, conn: sqlite3.Connection, name: str, columns: tuple[str, ...],
                 retention_days: int = 1):
        self.conn, self.name, self.columns, self.retention_days = conn, name, columns, retention_days
        self.versions: list[tuple[int, datetime, str]] = []  # (version, committed_at, statement_id)
        conn.execute(f"CREATE TABLE {name} ({', '.join(columns)})")

    def _snapshot(self, at: datetime, statement_id: str) -> None:
        v = len(self.versions)
        self.conn.execute(f"CREATE TABLE {self.name}__v{v} AS SELECT * FROM {self.name}")
        self.versions.append((v, at, statement_id))
        self.conn.commit()

    def dml(self, sql: str, params=(), *, at: datetime, statement_id: str) -> int:
        """Run INSERT/UPDATE/DELETE on the live table; a new version is kept after it."""
        n = self.conn.execute(sql, params).rowcount
        self._snapshot(at, statement_id)
        return n

    def insert_rows(self, rows: list[dict], *, at: datetime, statement_id: str) -> None:
        cols = ",".join(self.columns)
        marks = ",".join("?" * len(self.columns))
        self.conn.executemany(f"INSERT INTO {self.name} ({cols}) VALUES ({marks})",
                              [tuple(r[c] for c in self.columns) for r in rows])
        self._snapshot(at, statement_id)

    def _check_retention(self, target: datetime, now: datetime) -> None:
        if self.retention_days == 0 or target < now - timedelta(days=self.retention_days):
            raise TimeTravelUnavailable(
                f"Time travel data is not available for table {self.name.upper()} "
                f"(retention {self.retention_days} d, asked for {now - target} ago)")

    def _version_at(self, ts: datetime) -> int:
        live = [v for v, at, _ in self.versions if at <= ts]
        if not live:
            raise TimeTravelUnavailable(f"{self.name} did not exist at {ts}")
        return live[-1]

    def at(self, ts: datetime, now: datetime) -> str:
        """``AT(TIMESTAMP => ts)``: name of the table holding that version."""
        self._check_retention(ts, now)
        return f"{self.name}__v{self._version_at(ts)}"

    def before(self, statement_id: str, now: datetime) -> str:
        """``BEFORE(STATEMENT => id)``: the version just before that statement committed."""
        idx = next(i for i, (_, _, s) in enumerate(self.versions) if s == statement_id)
        if idx == 0:
            raise TimeTravelUnavailable(f"nothing before {statement_id}")
        self._check_retention(self.versions[idx][1], now)
        return f"{self.name}__v{self.versions[idx - 1][0]}"

    def restore_missing(self, source_version: str, *, at: datetime, statement_id: str) -> int:
        """``INSERT INTO t SELECT * FROM t BEFORE(...) EXCEPT SELECT * FROM t``: idempotent."""
        cols = ",".join(self.columns)
        return self.dml(f"INSERT INTO {self.name} ({cols}) SELECT {cols} FROM {source_version} "
                        f"EXCEPT SELECT {cols} FROM {self.name}", at=at, statement_id=statement_id)

    def count(self, table: str | None = None) -> int:
        return self.conn.execute(f"SELECT COUNT(*) FROM {table or self.name}").fetchone()[0]


# --- governance ------------------------------------------------------------------------
WRITE_PRIVS = {"INSERT", "UPDATE", "DELETE", "TRUNCATE", "OWNERSHIP"}
ALL_TABLE_PRIVS = {"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES"}

# role -> roles granted to it (it inherits their privileges); mirrors the system-role pattern
ROLE_GRANTS = {"SYSADMIN": ["TRANSFORMER"], "TRANSFORMER": ["ANALYST"], "HR_ANALYST": ["ANALYST"],
               "ANALYST": []}
TABLE = "analytics.fct_job_snapshot"
_DML = {"SELECT", "INSERT", "UPDATE", "DELETE"}
GRANTS_BROKEN = {("ANALYST", TABLE): {"ALL"}, ("TRANSFORMER", TABLE): _DML}  # GRANT ALL ... TO ROLE ANALYST
GRANTS_FIXED = {("ANALYST", TABLE): {"SELECT"}, ("TRANSFORMER", TABLE): _DML}
READ_ONLY_ROLES = {"ANALYST", "HR_ANALYST"}


def role_closure(role: str, role_grants: dict[str, list[str]] = ROLE_GRANTS) -> set[str]:
    seen, todo = set(), [role]
    while todo:
        r = todo.pop()
        if r not in seen:
            seen.add(r)
            todo += role_grants.get(r, [])
    return seen


def effective_privileges(role: str, obj: str, grants: dict, role_grants=ROLE_GRANTS) -> set[str]:
    privs: set[str] = set()
    for r in role_closure(role, role_grants):
        p = grants.get((r, obj), set())
        privs |= ALL_TABLE_PRIVS if "ALL" in p else p
    return privs


def can(role: str, priv: str, obj: str, grants: dict, role_grants=ROLE_GRANTS) -> bool:
    return priv in effective_privileges(role, obj, grants, role_grants)


def least_privilege_violations(grants: dict, read_only_roles=READ_ONLY_ROLES,
                               role_grants=ROLE_GRANTS) -> list[str]:
    """The guardrail over ``SHOW GRANTS``: read-only roles must not be able to change data."""
    out = []
    objects = sorted({o for _, o in grants})
    for role in sorted(read_only_roles):
        for obj in objects:
            bad = effective_privileges(role, obj, grants, role_grants) & WRITE_PRIVS
            if bad:
                out.append(f"{role} can {','.join(sorted(bad))} on {obj}")
    return out


def retention_problems(tables: dict[str, int], min_days: int = 1) -> list[str]:
    """Production tables need Time Travel at least as long as the time to notice a mistake."""
    return [f"{t}: DATA_RETENTION_TIME_IN_DAYS = {d} < {min_days}" for t, d in sorted(tables.items())
            if d < min_days]


def mask_salary(value: float | None, session_roles: set[str]) -> float | None:
    """``salary_mask`` policy: only HR_ANALYST (directly or inherited) sees the number."""
    roles = set().union(*(role_closure(r) for r in session_roles)) if session_roles else set()
    return value if "HR_ANALYST" in roles else None


def sample_rows(n: int = 50) -> list[dict]:
    wp = ("remote", "hybrid", "onsite")
    return [{"job_key": f"gupy:{i}", "company": f"Company {i % 7}", "workplace": wp[i % 3],
             "salary": 9000.0 + 100 * i} for i in range(n)]


COLUMNS = ("job_key", "company", "workplace", "salary")
