# 09 - Timezone bug: the 06:00 report runs at 03:00 BRT

**Stack:** Airflow timezone-aware `start_date`, cron, BRT (America/Sao_Paulo)  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

The commercial team in São Paulo wants the report at 06:00 every day, after the partner export
lands at 05:00 BRT. The DAG says `schedule="0 6 * * *"`. Every morning the report shows yesterday's
numbers. A related bug: daily partitions computed in UTC put 21:00-23:59 BRT postings into "tomorrow".

## Symptoms

- `build_report` fails: 'fired at 03:00 BRT, partner export lands at 05:00 BRT'.
- Next run in the UI is shown as 06:00 **UTC**.
- Counts per day differ between the dashboard (BRT) and the lake (UTC `dt`).

## Break it

```bash
make up-airflow && make break-09
# UI: jobs_brt_report -> Details: timezone / next run; trigger it and read the log
```

`make reset-09` applies the reference fix (turns the switch off). Try to diagnose with the real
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

In which timezone does Airflow evaluate a cron expression?
</details>

<details><summary>Hint 2</summary>

BRT is UTC-3 today. Was it always? (Backfilling 2018 data...)
</details>

<details><summary>Hint 3</summary>

Which date should a 22:30 BRT posting belong to? Who decides - and is it written down?
</details>

## Guardrail

`tests/test_orchestration.py::test_09_*`: fire time of a UTC cron seen in BRT, a 'fires before source ready' check, business-date vs UTC-date, and the pre-2019 DST offset.

Run without Docker: `make test` (or `pytest -k test_09`).

## Interview questions this prepares you for

- How does Airflow handle timezones? What is stored in the metadata DB?
- How do you choose partition dates for a business in another timezone?
- What breaks during DST transitions (or when a country abolishes DST, like Brazil in 2019)?

See [`docs/interview_map.md`](../../docs/interview_map.md#09) for the STAR skeleton.
