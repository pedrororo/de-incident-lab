"""Snowflake-style warehouse incidents (20-24), stdlib only.

Snowflake itself is not needed: the SQL runs on ``sqlite3`` (window functions, JSON1, UPSERT)
with the Snowflake construct it stands in for named in every docstring.  The same scenarios
in real Snowflake syntax live in ``warehouse/snowflake/*.sql`` (see docs/snowflake_trial.md),
and ``incident_lab.runtime.warehouse_duckdb`` replays them on DuckDB, which has ``QUALIFY``.
"""
