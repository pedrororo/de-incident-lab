# 24 - Accidental DELETE recovered with Time Travel (+ roles, grants, masking)

**Stack:** Time Travel (`AT`, `BEFORE`, `CLONE`, `UNDROP`), retention, Fail-safe, RBAC role hierarchy, masking policies (local: snapshot table in SQLite / DuckDB)  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

Friday 18:00: an analyst cleaning a scratch table runs
`DELETE FROM fct_job_snapshot WHERE workplace = 'remote'` in the production schema; 17 of 50 rows (in
the lab) disappear. They could, because months ago someone fixed a permission error with
`GRANT ALL ON TABLE ... TO ROLE ANALYST`. It is noticed on Monday. Whether the data comes back
depends on one table parameter.

## Symptoms

- `make break-24 && make sf-report`: `ERROR: Time travel data is not available ... (retention 0 d ...)` and `ANALYST can DELETE: True`.
- With the fix (`DATA_RETENTION_TIME_IN_DAYS = 7`, least-privilege grants): `restored, 50 rows`, `ANALYST can DELETE: False`.
- `make sf-duckdb`: the same recovery done by hand from a snapshot, run twice to show it is idempotent.

## Break it

```bash
make break-24 && make sf-report
make sf-duckdb
make reset-24 && make sf-report
```

`make reset-24` applies the reference fix (turns the switch off). Try to diagnose with the real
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

`BEFORE(STATEMENT => '<query_id>')` vs `AT(OFFSET => ...)`: which is more precise, and where do you find the query id?
</details>

<details><summary>Hint 2</summary>

Default retention is 1 day. Friday to Monday is 3. What else (Fail-safe, edition, transient tables) changes the answer?
</details>

<details><summary>Hint 3</summary>

Recovery is half the answer. Which grant made it possible, and what would `SHOW GRANTS TO ROLE ANALYST` show?
</details>

## Guardrail

`tests/test_warehouse.py::test_24_*`: `BEFORE(STATEMENT)` restores exactly the 17 deleted rows and re-running restores 0; an expired or zero retention raises; a retention lint; `GRANT ALL` lets a read-only role delete; role inheritance; the masking policy hides salary from non-HR roles (admins included).

Run without Docker: `make test` (or `pytest -k test_24`).

Real Snowflake syntax for this incident: [`warehouse/snowflake/`](../../warehouse/snowflake/) (optional trial run: [`docs/snowflake_trial.md`](../../docs/snowflake_trial.md)).

## Interview questions this prepares you for

- What is Time Travel / Fail-safe in Snowflake and how would you recover a deleted table or rows?
- How do you design roles and grants in Snowflake (RBAC, role hierarchy, future grants)?
- How do you protect PII: masking policies, row access policies, secure views?

See [`docs/interview_map.md`](../../docs/interview_map.md#24) for the STAR skeleton and a senior answer outline.
