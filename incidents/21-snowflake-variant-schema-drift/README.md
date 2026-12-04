# 21 - VARIANT/JSON schema drift breaks a flattened view

**Stack:** `VARIANT`, `payload:path::type`, `TRY_TO_NUMBER`, `IS_OBJECT`, `FLATTEN` (local: Python + DuckDB JSON)  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

Raw postings land as JSON in a `VARIANT` column via `COPY INTO`/Snowpipe, and every dashboard
reads `v_postings`, which flattens them with hard casts (`payload:salary::number`). On Monday one ATS
starts sending `"salary": {"min": 9000, "max": 12000, "currency": "BRL"}` and renames `location`
to `location_name`. Every query on the view fails; the BI team reports "Snowflake is down".

## Symptoms

- `make break-21 && make sf-report`: `SELECT * FROM v_postings -> ERROR: Failed to cast variant value {...} to FIXED`.
- One drifted source breaks the view for *all* sources, not only for its own rows.
- Rows from the renamed field come back with `location = NULL` and nobody is told.

## Break it

```bash
make break-21 && make sf-report
make sf-duckdb                       # strict cast error, then the tolerant view + quarantine
make reset-21 && make sf-report
```

`make reset-21` applies the reference fix (turns the switch off). Try to diagnose with the real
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

`::number` vs `TRY_TO_NUMBER` / `TRY_CAST`: which one fails the query, which one returns NULL?
</details>

<details><summary>Hint 2</summary>

A NULL from `TRY_CAST` is silent data loss unless you count it. Where do the rows that fail the contract go?
</details>

<details><summary>Hint 3</summary>

How do you find keys that have never been seen before in a `VARIANT` column (`FLATTEN`)?
</details>

## Guardrail

`tests/test_warehouse.py::test_21_*`: the strict view fails the whole query; the tolerant extraction reads both salary shapes and the location alias; non-conforming rows are quarantined with reasons, not dropped; alerts fire on quarantine share and unknown keys.

Run without Docker: `make test` (or `pytest -k test_21`).

Real Snowflake syntax for this incident: [`warehouse/snowflake/`](../../warehouse/snowflake/) (optional trial run: [`docs/snowflake_trial.md`](../../docs/snowflake_trial.md)).

## Interview questions this prepares you for

- How do you handle semi-structured data and schema evolution in Snowflake?
- Schema-on-read vs schema-on-write: where do you enforce the contract?
- How do you stop one bad source from breaking every consumer?

See [`docs/interview_map.md`](../../docs/interview_map.md#21) for the STAR skeleton and a senior answer outline.
