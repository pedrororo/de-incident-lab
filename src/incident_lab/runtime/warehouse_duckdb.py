"""Incidents 20, 21, 23, 24 replayed on DuckDB (``make sf-duckdb``): broken vs fixed side by side.

DuckDB is the closest local stand-in for the Snowflake SQL used here: it has ``QUALIFY``,
``TRY_CAST``, JSON extraction and ``CREATE TABLE ... AS``.  Where the syntax differs the
Snowflake form is in the comment above the statement (full scripts: ``warehouse/snowflake/``).
``MERGE INTO`` only exists from DuckDB 1.4; older versions use ``INSERT ... ON CONFLICT``, which
has the same end state for an upsert on a primary key.

Needs ``pip install duckdb`` (it is in the app image; locally: ``.venv/bin/pip install duckdb``).
In-memory only: no S3, no containers.
"""

from __future__ import annotations

import json

from incident_lab.snowflake import incremental, merge, timetravel, variant


def _show(con, title: str, sql: str) -> None:
    print(f"\n-- {title}")
    print(con.sql(sql))


def incident_20(con) -> None:
    con.execute("CREATE TABLE posting_stream (job_key VARCHAR, title VARCHAR, workplace VARCHAR, "
                "salary DOUBLE, updated_at TIMESTAMP, seq INTEGER)")
    con.executemany("INSERT INTO posting_stream VALUES (?, ?, ?, ?, ?, ?)",
                    [tuple(r[c] for c in merge.COLUMNS) for r in merge.stream_batch()])
    # broken: no key constraint, MERGE straight from the stream == insert every NOT MATCHED row
    con.execute("CREATE TABLE dim_posting_broken AS SELECT * FROM posting_stream WHERE false")
    con.execute("INSERT INTO dim_posting_broken SELECT s.* FROM posting_stream s "
                "ANTI JOIN dim_posting_broken t USING (job_key)")
    _show(con, "20 broken: MERGE from the raw stream",
          "SELECT job_key, COUNT(*) AS versions FROM dim_posting_broken GROUP BY 1 ORDER BY 1")
    # fixed: QUALIFY dedup, then upsert (Snowflake: MERGE INTO ... USING (...QUALIFY...) s ON ...)
    con.execute("CREATE TABLE dim_posting (job_key VARCHAR PRIMARY KEY, title VARCHAR, workplace VARCHAR, "
                "salary DOUBLE, updated_at TIMESTAMP, seq INTEGER)")
    con.execute("""
        INSERT INTO dim_posting
        SELECT * FROM posting_stream
        QUALIFY ROW_NUMBER() OVER (PARTITION BY job_key ORDER BY updated_at DESC, seq DESC) = 1
        ON CONFLICT (job_key) DO UPDATE SET title = excluded.title, salary = excluded.salary,
            updated_at = excluded.updated_at, seq = excluded.seq""")
    _show(con, "20 fixed: QUALIFY ROW_NUMBER() = 1 before the merge",
          "SELECT job_key, title, salary FROM dim_posting ORDER BY 1")


def incident_21(con) -> None:
    con.execute("CREATE TABLE raw_postings (payload JSON)")
    con.executemany("INSERT INTO raw_postings VALUES (?)",
                    [(json.dumps(p),) for p in variant.sample_payloads()])
    try:  # Snowflake: payload:salary::number
        con.sql("SELECT payload->>'$.job_id' AS job_id, CAST(payload->>'$.salary' AS DOUBLE) AS salary "
                "FROM raw_postings").fetchall()
        print("\n-- 21 broken: strict cast unexpectedly succeeded")
    except Exception as e:  # duckdb.ConversionException
        first_line = str(e).splitlines()[0][:110]
        print(f"\n-- 21 broken: strict cast fails the whole query\n{type(e).__name__}: {first_line}")
    # Snowflake: COALESCE(TRY_CAST(payload:salary::string AS NUMBER), payload:salary:max::number)
    con.execute("""
        CREATE VIEW v_postings AS
        SELECT payload->>'$.job_id' AS job_id, payload->>'$.source' AS source,
               NULLIF(payload->>'$.title', '') AS title,
               COALESCE(payload->>'$.location', payload->>'$.location_name') AS location,
               COALESCE(TRY_CAST(payload->>'$.salary' AS DOUBLE),
                        TRY_CAST(payload->>'$.salary.max' AS DOUBLE)) AS salary_max,
               payload
        FROM raw_postings""")
    con.execute("CREATE TABLE raw_postings_quarantine AS SELECT payload, "
                "'missing title or salary not numeric' AS reason FROM v_postings WHERE title IS NULL OR "
                "(payload->>'$.salary' IS NOT NULL AND salary_max IS NULL)")
    _show(con, "21 fixed: tolerant view (good rows by source) + quarantine",
          "SELECT source, COUNT(*) n_rows, MAX(salary_max) max_salary, COUNT(location) with_location "
          "FROM v_postings WHERE title IS NOT NULL GROUP BY 1 ORDER BY 1")
    _show(con, "21 quarantine", "SELECT payload, reason FROM raw_postings_quarantine")


def incident_23(con) -> None:
    con.execute("CREATE TABLE raw_events (event_id VARCHAR, job_key VARCHAR, event_time TIMESTAMP, "
                "loaded_at TIMESTAMP, title VARCHAR)")
    con.executemany("INSERT INTO raw_events VALUES (?, ?, ?, ?, ?)",
                    [tuple(e[c] for c in ("event_id", "job_key", "event_time", "loaded_at", "title"))
                     for e in incremental.sample_events()])
    for name, lookback in (("fct_watermark", "0 minutes"), ("fct_lookback", "180 minutes")):
        con.execute(f"CREATE TABLE {name} (event_id VARCHAR PRIMARY KEY, event_time TIMESTAMP)")
        for run_at in incremental.hourly_runs():
            # Snowflake/dbt: WHERE event_time > (SELECT MAX(event_time) - INTERVAL '...' FROM {{ this }})
            con.execute(f"""
                INSERT INTO {name}
                SELECT event_id, event_time FROM raw_events
                WHERE loaded_at <= '{run_at}'
                  AND event_time > COALESCE((SELECT MAX(event_time) FROM {name}) - INTERVAL {lookback},
                                            TIMESTAMP '1970-01-01')
                ON CONFLICT (event_id) DO UPDATE SET event_time = excluded.event_time""")
    _show(con, "23 rows missing from the incremental model (reconciliation vs raw)",
          "SELECT 'watermark' AS model, COUNT(*) FROM raw_events ANTI JOIN fct_watermark USING (event_id) "
          "UNION ALL SELECT 'lookback 180 min + merge', COUNT(*) FROM raw_events "
          "ANTI JOIN fct_lookback USING (event_id)")


def incident_24(con) -> None:
    con.execute("CREATE TABLE fct_job_snapshot (job_key VARCHAR, company VARCHAR, workplace VARCHAR, "
                "salary DOUBLE)")
    con.executemany("INSERT INTO fct_job_snapshot VALUES (?, ?, ?, ?)",
                    [tuple(r[c] for c in timetravel.COLUMNS) for r in timetravel.sample_rows()])
    # Time Travel stand-in: the version Snowflake keeps automatically, kept here by hand
    con.execute("CREATE TABLE fct_job_snapshot__v1 AS SELECT * FROM fct_job_snapshot")
    con.execute("DELETE FROM fct_job_snapshot WHERE workplace = 'remote'")
    _show(con, "24 after the accidental DELETE", "SELECT COUNT(*) AS n_rows FROM fct_job_snapshot")
    # Snowflake: INSERT INTO t SELECT * FROM t BEFORE(STATEMENT => '<id>') EXCEPT SELECT * FROM t
    for _ in range(2):  # run twice: idempotent
        con.execute("INSERT INTO fct_job_snapshot SELECT * FROM fct_job_snapshot__v1 "
                    "EXCEPT SELECT * FROM fct_job_snapshot")
    _show(con, "24 restored from the snapshot (ran twice)",
          "SELECT COUNT(*) AS n_rows, COUNT(DISTINCT job_key) AS keys FROM fct_job_snapshot")


def main() -> None:
    import duckdb

    con = duckdb.connect()
    print("duckdb", duckdb.__version__)
    for step in (incident_20, incident_21, incident_23, incident_24):
        step(con)


if __name__ == "__main__":
    main()
