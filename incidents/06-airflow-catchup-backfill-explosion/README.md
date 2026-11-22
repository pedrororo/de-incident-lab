# 06 - Catchup / backfill explosion

**Stack:** Airflow scheduler, `start_date`, `catchup`, `max_active_runs`, pools  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

A new `jobs_daily_ingest` DAG was created by copying an old one. It still has
`start_date=2025-01-01` and `catchup=True`. The moment it was unpaused the scheduler created ~690
DAG runs; workers are saturated, the source API starts returning 429 and other DAGs miss their SLAs.

## Symptoms

- Browse -> DAG Runs: hundreds of `queued`/`running` runs with logical dates in 2025.
- Every other DAG is stuck in `scheduled`: no free slots (`parallelism=8`).
- Postgres `lab.jobs_daily` receives partitions for dates nobody asked for.

## Break it

```bash
make up-airflow        # http://localhost:8080  (airflow / airflow)
make break-06          # DAG file re-parses within ~15 s
# UI: unpause jobs_daily_ingest -> watch Browse > DAG Runs
airflow dags list-runs -d jobs_daily_ingest | wc -l   # inside: docker compose exec airflow ...
```

`make reset-06` applies the reference fix (turns the switch off). Try to diagnose with the real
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

How many data intervals lie between `start_date` and now? Which flag tells the scheduler to create them all?
</details>

<details><summary>Hint 2</summary>

What limits concurrent runs of one DAG? And of the whole installation?
</details>

<details><summary>Hint 3</summary>

How do you stop the bleeding *now* without losing the runs you do want? (pause, mark failed, delete runs)
</details>

<details><summary>Hint 4</summary>

When you *do* need a backfill: `airflow dags backfill -s ... -e ...` with `max_active_runs`, a pool, and a dry run first.
</details>

## Guardrail

`tests/test_orchestration.py::test_06_*`: `planned_runs` reproduces Airflow's interval math (690 runs), `guard_backfill` fails above 31 runs, backfill waves are bounded by `max_active_runs`. Put the same check in a DAG-integrity test that imports every DAG.

Run without Docker: `make test` (or `pytest -k test_06`).

## Interview questions this prepares you for

- What is `catchup` and when would you want it?
- How do you run a backfill safely? How do you make it idempotent?
- `logical_date` / `data_interval_start` / `data_interval_end` - what does a daily run on 2026-11-21 process?
- How do you protect a source system from a backfill (pools, rate limits)?

See [`docs/interview_map.md`](../../docs/interview_map.md#06) for the STAR skeleton.
