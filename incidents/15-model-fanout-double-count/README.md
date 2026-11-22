# 15 - Fan-out join double-counting (wrong grain)

**Stack:** Dimensional model: `job_posting` x `job_skill` bridge  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

The 'postings per company' tile shows 1,365 postings while the platform only has 400. An
analyst added a skills filter by joining `job_posting` to the `job_skill` bridge and kept `COUNT(*)`.

## Symptoms

- `make break-15 && make model-report`: total per company (1365) > postings in the dimension (400).
- Numbers jump whenever skill extraction finds more skills per posting.

## Break it

```bash
make break-15 && make model-report
make reset-15 && make model-report
```

`make reset-15` applies the reference fix (turns the switch off). Try to diagnose with the real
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

What is the grain of `job_posting`? Of `job_skill`? Of the join result?
</details>

<details><summary>Hint 2</summary>

Compare `COUNT(*)` with `COUNT(DISTINCT job_sk)` after the join.
</details>

<details><summary>Hint 3</summary>

Can you aggregate the bridge *before* joining?
</details>

## Guardrail

`tests/test_modeling.py::test_15_*`: `fanout_factor > 1` after the join, `assert_grain` fails on the joined set, distinct counting matches the dimension.

Run without Docker: `make test` (or `pytest -k test_15`).

## Interview questions this prepares you for

- What is the grain of a fact table and why declare it first?
- How do you model many-to-many relationships (bridge tables) and avoid double counting?
- Chasm / fan traps - what are they?

See [`docs/interview_map.md`](../../docs/interview_map.md#15) for the STAR skeleton.
