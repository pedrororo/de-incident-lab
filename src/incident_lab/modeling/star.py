"""Build the jobs ER model (models/jobs_model.sql) in SQLite from generated postings."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from .keys import surrogate_key
from .normalize import bridge_rows
from .scd2 import build_scd2

MODEL_SQL = Path(__file__).resolve().parents[3] / "models" / "jobs_model.sql"


def connect(sql_path: Path = MODEL_SQL) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.executescript(sql_path.read_text())
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def load(conn: sqlite3.Connection, jobs: list[dict], observations: list[dict] | None = None):
    """Load dims, posting, bridge and SCD2 snapshots.  Returns the connection."""
    with conn:
        for s in sorted({j["source"] for j in jobs}):
            conn.execute("INSERT INTO dim_source VALUES (?, ?)", (surrogate_key(s), s))
        for c in sorted({j["company"] for j in jobs}):
            conn.execute("INSERT INTO dim_company VALUES (?, ?)", (surrogate_key(c), c))
        skills = set()
        for j in jobs:
            sk = surrogate_key(j["source"], j["job_id"])
            conn.execute(
                "INSERT INTO job_posting VALUES (?, ?, ?, ?, ?, ?)",
                (sk, j["job_id"], surrogate_key(j["source"]), surrogate_key(j["company"]),
                 j["posted_at"], j["first_seen_at"]),
            )
            for job_sk, skill in bridge_rows(sk, j.get("skills")):
                if skill not in skills:
                    conn.execute("INSERT INTO dim_skill VALUES (?, ?)", (surrogate_key(skill), skill))
                    skills.add(skill)
                conn.execute("INSERT OR IGNORE INTO job_skill VALUES (?, ?)",
                             (job_sk, surrogate_key(skill)))
        obs = observations if observations is not None else [
            {"job_sk": surrogate_key(j["source"], j["job_id"]), "observed_at": j["first_seen_at"],
             **{c: j.get(c) for c in ("title", "location", "workplace", "salary")}}
            for j in jobs
        ]
        for r in build_scd2(obs):
            conn.execute(
                "INSERT INTO job_snapshot VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (r["job_sk"], r["valid_from"], r["valid_to"], r["is_current"], r["title"],
                 r["location"], r["workplace"], r["salary"]),
            )
    return conn


def fk_violations(conn: sqlite3.Connection) -> list[tuple]:
    return conn.execute("PRAGMA foreign_key_check").fetchall()
