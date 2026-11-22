# 18 - OBT mixing grains (star schema vs One Big Table)

**Stack:** Wide denormalised table vs star schema (fact + dimensions)  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

To speed up dashboards, a One-Big-Table `jobs_wide` was built with one row per posting **per day
seen**. The 'open jobs this week' tile reads `COUNT(*)` over the week: 1,200 'jobs' for 400 postings.

## Symptoms

- `make break-18 && make model-report`: 1200 vs 400.
- Weekly numbers are ~7x daily numbers for the same postings.

## Break it

```bash
make break-18 && make model-report
```

`make reset-18` applies the reference fix (turns the switch off). Try to diagnose with the real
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

What is the grain of the OBT? Is it written anywhere?
</details>

<details><summary>Hint 2</summary>

Which questions does a periodic snapshot answer well, and which does it not?
</details>

<details><summary>Hint 3</summary>

When is an OBT a good idea (and when is a star schema better)?
</details>

## Guardrail

`tests/test_modeling.py::test_18_*`: OBT row count vs distinct postings, and `assert_grain` on the declared OBT grain `(job_sk, seen_date)`.

Run without Docker: `make test` (or `pytest -k test_18`).

## Interview questions this prepares you for

- Star schema vs snowflake vs One Big Table - trade-offs?
- Transaction vs periodic snapshot vs accumulating snapshot facts.
- How do you prevent analysts from misusing a wide table?

See [`docs/interview_map.md`](../../docs/interview_map.md#18) for the STAR skeleton.
