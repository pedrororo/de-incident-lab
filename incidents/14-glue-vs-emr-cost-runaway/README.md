# 14 - "Why Glue AND EMR?" - the cost runaway

**Stack:** Glue DPU pricing vs EMR Serverless / EMR on EC2 (+spot), budgets  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

To "standardise", the team moved every Spark job to Glue, including the heavy NLP skill
extraction and the two-year backfill. The AWS budget alarm fired at 120% mid-month and the gold job
now hits the Glue timeout during backfills.

## Symptoms

- `make cost-report` (with the flag): every job on Glue, total over the $300 budget.
- Gold job runtime 2.5 h at 8 workers; custom libraries packed as wheels with `--additional-python-modules` on every run.

## Break it

```bash
make break-14 && make cost-report
make reset-14 && make cost-report
```

`make reset-14` applies the reference fix (turns the switch off). Try to diagnose with the real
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

What does Glue give you that EMR does not (and vice versa)?
</details>

<details><summary>Hint 2</summary>

Price per DPU-hour vs per vCPU-hour + GB-hour; minimum billing; spot.
</details>

<details><summary>Hint 3</summary>

Which jobs are short and catalog-centric, which are long and library-heavy?
</details>

## Guardrail

`tests/test_lake.py::test_14_*`: the engine recommendation rule and a budget check on modelled monthly cost.

Run without Docker: `make test` (or `pytest -k test_14`).

## Interview questions this prepares you for

- Why would you use both Glue and EMR in the same platform?
- Glue vs EMR vs EMR Serverless vs Databricks - how do you choose?
- How do you control cost on Spark workloads in AWS?

See [`docs/interview_map.md`](../../docs/interview_map.md#14) for the STAR skeleton.
