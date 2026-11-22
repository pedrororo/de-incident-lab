# 16 - Missing surrogate keys: natural-key collisions across sources

**Stack:** Keys: natural (`job_id` from the ATS) vs surrogate (`job_sk`)  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

The model was keyed on `job_id`. Gupy and Workday both use numeric ids; posting `48213` from
Gupy (a data-engineering role in SP) and `48213` from Workday (a sales role) were merged. SCD2
history and skills of the two now interleave.

## Symptoms

- `make break-16 && make model-report`: '1 distinct postings for 2 real ones'.
- A posting's history shows title flipping between unrelated jobs.

## Break it

```bash
make break-16 && make model-report
```

`make reset-16` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Is `job_id` unique globally or only within a source?
</details>

<details><summary>Hint 2</summary>

What should the primary key of `job_posting` be, and which UNIQUE constraint still matters?
</details>

<details><summary>Hint 3</summary>

Hash-based surrogate keys vs sequences: which works in distributed/incremental loads?
</details>

## Guardrail

`tests/test_modeling.py::test_16_*`: collision detector, deterministic NULL-safe surrogate key (dbt_utils recipe), and the model's `UNIQUE(source_sk, job_id)` rejects a duplicate.

Run without Docker: `make test` (or `pytest -k test_16`).

## Interview questions this prepares you for

- Natural keys vs surrogate keys - when and why?
- How do you generate surrogate keys in a lake/warehouse without sequences?
- How do you handle the same entity coming from multiple sources (entity resolution)?

See [`docs/interview_map.md`](../../docs/interview_map.md#16) for the STAR skeleton.
