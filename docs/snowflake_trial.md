# Appendix: incidents 20-24 on a real Snowflake trial (optional)

Everything in incidents 20-24 runs locally (`make sf-report`, `make sf-cost`, `make sf-duckdb`,
`make test`). This appendix is for when you want real Snowflake output - query IDs, error codes,
`ACCOUNT_USAGE` rows, screenshots - for your postmortems and interview stories.

## Local stand-ins vs Snowflake

| Snowflake | Local stand-in | Same behaviour? |
|---|---|---|
| `MERGE INTO ... USING stream` | SQLite: UPDATE matched + INSERT not-matched against one snapshot (`snowflake/merge.py`); DuckDB `INSERT ... ON CONFLICT` | yes for the duplicate / nondeterministic cases |
| `QUALIFY ROW_NUMBER() ... = 1` | DuckDB: identical; SQLite: `ROW_NUMBER()` subquery | yes |
| Streams (`METADATA$ACTION`, offset advances on DML) | a table emptied after each merge | simplified (no `METADATA$ISUPDATE` pairs) |
| `VARIANT`, `payload:salary::number`, `TRY_TO_NUMBER`, `IS_OBJECT`, `FLATTEN` | Python dicts (`snowflake/variant.py`); DuckDB `JSON`, `->>`, `TRY_CAST` | same failure mode (one bad row fails the query) |
| Credits, `AUTO_SUSPEND`, 60 s minimum, `STATEMENT_TIMEOUT_IN_SECONDS`, resource monitors | `snowflake/credits.py` over a mock `QUERY_HISTORY` CSV | a model of the bill, not the bill (`WAREHOUSE_METERING_HISTORY` is) |
| Incremental model + `MERGE` | SQLite DELETE + INSERT per batch (`snowflake/incremental.py`) | yes |
| Time Travel `AT` / `BEFORE` / `CLONE` / `UNDROP`, retention, Fail-safe | a copy of the table after every DML (`snowflake/timetravel.py`) | yes for recovery and the retention window; no Fail-safe |
| Roles, grants, role hierarchy, masking policies | Python dicts + a masking function | logic only; no `SHOW GRANTS` parsing |

## Run on a trial

1. Sign up for the 30-day trial (Standard is enough for 20-23; **masking policies need Enterprise**,
   and the trial lets you pick it). Pick any cloud/region. No credit card is needed for the trial.
2. In a worksheet (or SnowSQL / `snow sql -f`), run in order:
   - `warehouse/snowflake/00_setup.sql` - XS warehouse, `AUTO_SUSPEND = 60`, `STATEMENT_TIMEOUT_IN_SECONDS = 900`
     and a 5-credit resource monitor *before anything else*.
   - `20_merge_stream.sql` ... `24_time_travel_governance.sql` - each has the broken statement, the
     symptom query, the fix and the guardrail query. Read the comments: 20 needs the stream recreated
     between the broken and the fixed `MERGE`.
   - `99_teardown.sql` when done.
3. For incident 22, export query 2 of `22_warehouse_cost.sql` as CSV and feed it to the local estimator:
   `make sf-cost CSV=path/to/export.csv` (column names match `ACCOUNT_USAGE.QUERY_HISTORY`; set the
   warehouse configs in `snowflake/credits.py` to yours).

Expected cost: well under 1 credit for all five scripts on an XS warehouse; the resource monitor
suspends at 5. `ACCOUNT_USAGE` views lag by up to ~3 h; use `INFORMATION_SCHEMA.QUERY_HISTORY()` for
immediate results.

## Not executed here

The SQL in `warehouse/snowflake/` was written against the Snowflake documentation and has **not** been
run on an account from this repo (no Snowflake credentials). The local stand-ins are what `make test`
verifies. If you run the scripts, note any fixes in the practice log in [ROADMAP.md](ROADMAP.md).
