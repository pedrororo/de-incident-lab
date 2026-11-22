# 07 - Non-idempotent task rerun duplicates data

**Stack:** Airflow retries / Clear, Postgres `lab.jobs_daily`  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

`load` inserts the day's postings and then times out (the INSERT had already committed).
Airflow retries - as configured - and inserts the same partition again. The `check` task fails the
next morning; a colleague "fixes" it by clearing the whole DAG run, which adds a third copy.

## Symptoms

- `check` fails: `rows=2N distinct=N`.
- `load` shows try 1 failed (TimeoutError) and try 2 succeeded.
- `SELECT ds, COUNT(*), COUNT(DISTINCT job_id) FROM jobs_daily GROUP BY ds` shows doubled days.

## Break it

```bash
make up-airflow && make break-07
# UI: unpause + trigger jobs_daily_ingest (or wait for the schedule)
docker compose exec postgres psql -U lab -d lab -c \
  "select ds, count(*), count(distinct job_id) from jobs_daily group by ds order by ds desc limit 5" 
```

`make reset-07` applies the reference fix (turns the switch off). Try to diagnose with the real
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

What does a retry *re-execute*, and what state did try 1 leave behind?
</details>

<details><summary>Hint 2</summary>

Define idempotent: running the task N times for the same `ds` gives the same result as once.
</details>

<details><summary>Hint 3</summary>

Which unit should the task own and replace atomically?
</details>

## Guardrail

`tests/test_orchestration.py::test_07_*` runs the loader three times against SQLite: append duplicates, partition overwrite (`DELETE WHERE ds` + `INSERT` in one transaction) does not.

Run without Docker: `make test` (or `pytest -k test_07`).

## Interview questions this prepares you for

- What does idempotent mean for a pipeline task? Give examples of making loads idempotent.
- How do you handle reruns and backfills in Airflow without duplicates?
- MERGE vs INSERT OVERWRITE PARTITION vs DELETE+INSERT - when each?

See [`docs/interview_map.md`](../../docs/interview_map.md#07) for the STAR skeleton.
