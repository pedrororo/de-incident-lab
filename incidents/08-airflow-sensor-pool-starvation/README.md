# 08 - Sensor deadlock / pool starvation

**Stack:** Airflow sensors (`mode=poke` vs `reschedule`), pools  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

`jobs_wait_exports` waits for 4 partner exports with sensors; `partner_export` produces them.
Both use `lake_pool` (3 slots). One morning the waiting DAG started first: the sensors took every
slot and the exports have been "scheduled" for an hour. Nothing fails - it just never progresses.

## Symptoms

- Admin -> Pools: `lake_pool` 3/3 running, all of them `wait_*` sensors.
- `export_*` tasks in `scheduled`/`queued` with 'Not scheduling since there are 0 open slots in pool'.
- No errors until the sensor timeout (default would be 7 days).

## Break it

```bash
make up-airflow && make airflow-pool && make break-08
# UI: unpause both DAGs; trigger jobs_wait_exports FIRST, then partner_export
# Admin > Pools: watch lake_pool
```

`make reset-08` applies the reference fix (turns the switch off). Try to diagnose with the real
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

What does a sensor in `poke` mode do with its slot between pokes?
</details>

<details><summary>Hint 2</summary>

Draw the wait-for graph: sensors wait for exports, exports wait for slots held by sensors.
</details>

<details><summary>Hint 3</summary>

Options: `mode='reschedule'`, deferrable sensors (triggerer), separate pools, dataset/Asset scheduling instead of sensors.
</details>

## Guardrail

`tests/test_orchestration.py::test_08_*`: a tick simulation of a pool shows poke sensors deadlock 4 slots while reschedule mode completes all 8 tasks; rule `max_concurrent_sensors = slots - producers`.

Run without Docker: `make test` (or `pytest -k test_08`).

## Interview questions this prepares you for

- What is the difference between poke, reschedule and deferrable sensors?
- What are pools / `max_active_tis_per_dag` / `parallelism` and how can they starve each other?
- How would you replace cross-DAG sensors? (Datasets/Assets, TriggerDagRunOperator, events)

See [`docs/interview_map.md`](../../docs/interview_map.md#08) for the STAR skeleton.
