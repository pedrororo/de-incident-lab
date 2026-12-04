# 20 - MERGE from a stream produces duplicates

**Stack:** Snowflake streams + `MERGE`, `QUALIFY ROW_NUMBER()` (local: SQLite / DuckDB)  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

The `dim_posting` table is fed every 15 minutes by a task that runs
`MERGE INTO dim_posting USING posting_stream ...`. The stream sits on `raw_posting_changes`, where the
ATS connector writes one row per *change*: a posting created at 09:00 and edited at 11:00 and 15:00
shows up three times in the same batch. The day a new ATS was onboarded, the "open postings" tile
jumped 40% and a downstream join started fanning out.

## Symptoms

- `make break-20 && make sf-report`: `dim_posting rows: 6 | distinct keys: 3 | duplicate keys: ['gupy:101', 'workday:55']`.
- On a key that already exists, the next run fails with `100090 (42P18): Duplicate row detected during DML action`
  (or, with `ERROR_ON_NONDETERMINISTIC_MERGE = FALSE`, silently keeps an arbitrary version).
- `make sf-duckdb`: the first table shows 3 versions of `gupy:101` in the target.

## Break it

```bash
make break-20 && make sf-report
make sf-duckdb                       # broken vs fixed on DuckDB
make reset-20 && make sf-report
```

`make reset-20` applies the reference fix (turns the switch off). Try to diagnose with the real
tooling *before* opening the hints, and write your own fix on a branch before reading
[`solution/SOLUTION.md`](solution/SOLUTION.md).

## Your tasks

1. **Detect** - which signal/alert would have told you? Write it down.
2. **Diagnose** - prove the root cause with tooling output (paste it into your postmortem).
3. **Fix** - change the code/config; explain the trade-off you chose.
4. **Validate** - show the symptom is gone (same commands as above).
5. **Prevent** - make the guardrail test below fail on the broken behaviour and pass on yours.
6. **Communicate** - fill [`docs/postmortem_template.md`](../../docs/postmortem_template.md) in <= 15 lines.

## Hints

<details><summary>Hint 1</summary>

When does `MERGE` decide MATCHED vs NOT MATCHED: per source row as it goes, or once against the target as it was when the statement started?
</details>

<details><summary>Hint 2</summary>

How many rows per key does the `USING` clause return? What should it return?
</details>

<details><summary>Hint 3</summary>

`QUALIFY` filters on a window function. Which ordering picks the latest version, and what breaks ties?
</details>

## Guardrail

`tests/test_warehouse.py::test_20_*`: the naive merge inserts every version; a second batch on existing keys raises the nondeterministic-merge error; the `QUALIFY` dedup keeps the latest version (tie broken by `seq`); a replayed or stale batch changes nothing.

Run without Docker: `make test` (or `pytest -k test_20`).

Real Snowflake syntax for this incident: [`warehouse/snowflake/`](../../warehouse/snowflake/) (optional trial run: [`docs/snowflake_trial.md`](../../docs/snowflake_trial.md)).

## Interview questions this prepares you for

- How do Snowflake streams and tasks work? What happens to the stream offset when a DML reads it?
- Why can a `MERGE` insert duplicates or fail with 'Duplicate row detected'? How do you make it deterministic?
- How do you implement CDC / upserts into a dimension in Snowflake (or Delta)?

See [`docs/interview_map.md`](../../docs/interview_map.md#20) for the STAR skeleton and a senior answer outline.
