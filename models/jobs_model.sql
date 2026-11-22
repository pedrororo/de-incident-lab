-- Jobs dimensional model (SQLite dialect for local tests; maps 1:1 to Glue/Athena/dbt).
-- Grain is written next to every table.  Intervals are half-open: [valid_from, valid_to).

PRAGMA foreign_keys = ON;

-- grain: one row per ingestion source (gupy, greenhouse, linkedin, ...)
CREATE TABLE dim_source (
    source_sk   TEXT PRIMARY KEY,
    source_name TEXT NOT NULL UNIQUE
);

-- grain: one row per normalized company name
CREATE TABLE dim_company (
    company_sk   TEXT PRIMARY KEY,
    company_name TEXT NOT NULL UNIQUE
);

-- grain: one row per posting per source.  job_id is the SOURCE's natural key and is only
-- unique within a source, hence the surrogate key and the composite unique constraint.
CREATE TABLE job_posting (
    job_sk      TEXT PRIMARY KEY,
    job_id      TEXT NOT NULL,
    source_sk   TEXT NOT NULL REFERENCES dim_source (source_sk),
    company_sk  TEXT NOT NULL REFERENCES dim_company (company_sk),
    posted_at   TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    UNIQUE (source_sk, job_id)
);

-- grain: one row per posting per version (SCD type 2 on mutable attributes)
CREATE TABLE job_snapshot (
    job_sk     TEXT NOT NULL REFERENCES job_posting (job_sk),
    valid_from TEXT NOT NULL,
    valid_to   TEXT,              -- NULL = current version (open interval)
    is_current INTEGER NOT NULL CHECK (is_current IN (0, 1)),
    title      TEXT NOT NULL,
    location   TEXT,
    workplace  TEXT,
    salary     TEXT,
    PRIMARY KEY (job_sk, valid_from)
);

-- grain: one row per canonical skill
CREATE TABLE dim_skill (
    skill_sk   TEXT PRIMARY KEY,
    skill_name TEXT NOT NULL UNIQUE
);

-- grain: one row per (posting, skill) - the many-to-many bridge
CREATE TABLE job_skill (
    job_sk   TEXT NOT NULL REFERENCES job_posting (job_sk),
    skill_sk TEXT NOT NULL REFERENCES dim_skill (skill_sk),
    PRIMARY KEY (job_sk, skill_sk)
);
