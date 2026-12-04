# 23 - Late-arriving data: a watermark-based incremental model misses rows

**Stack:** dbt-style incremental model on Snowflake, high-water mark, lookback window, `MERGE` (local: SQLite / DuckDB)  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

`fct_events` is an incremental model that runs hourly and selects
`WHERE event_time > (SELECT MAX(event_time) FROM fct_events)`. Most events land within 10 minutes,
but one source batches every couple of hours and a few rows are hours late. Weekly totals in the
model are 14% lower than a full recompute; no run ever failed.

## Symptoms

- `make break-23 && make sf-report`: `missing per day: {'2026-11-24': 33} | duplicates: 0`.
- Nothing fails, nothing alerts: the model is simply incomplete. A `--full-refresh` "fixes" it until the next late batch.
- Adding a lookback alone makes the count right on day 1 and then *too high* (duplicates from the overlap).

## Break it

```bash
make break-23 && make sf-report
make sf-duckdb                       # watermark vs lookback + merge, reconciliation
make reset-23 && make sf-report
```

`make reset-23` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Which clock does the watermark use: when the event happened or when the row arrived?
</details>

<details><summary>Hint 2</summary>

If you re-read the last N hours every run, what must the write be so re-reading is harmless?
</details>

<details><summary>Hint 3</summary>

How do you choose N, and what catches the rows later than N?
</details>

## Guardrail

`tests/test_warehouse.py::test_23_*`: the watermark silently misses 33 late rows; a lookback with append duplicates the overlap; lookback + MERGE is complete and rerunnable; a window shorter than the observed lateness is caught by the reconciliation check.

Run without Docker: `make test` (or `pytest -k test_23`).

Real Snowflake syntax for this incident: [`warehouse/snowflake/`](../../warehouse/snowflake/) (optional trial run: [`docs/snowflake_trial.md`](../../docs/snowflake_trial.md)).

## Interview questions this prepares you for

- How do you handle late-arriving data in incremental pipelines?
- How do dbt incremental models work (`is_incremental()`, `unique_key`, strategies)? What can go wrong?
- Event time vs processing time; watermarks in batch and in streaming.

See [`docs/interview_map.md`](../../docs/interview_map.md#23) for the STAR skeleton and a senior answer outline.
