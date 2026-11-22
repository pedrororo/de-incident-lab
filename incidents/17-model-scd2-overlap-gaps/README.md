# 17 - SCD2 overlaps and gaps

**Stack:** `job_snapshot` (SCD type 2): `valid_from`, `valid_to`, `is_current`  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

'How many remote jobs were open on 5 Nov at 10:00?' returns a number that's too low. The SCD2
build sets `valid_to = next valid_from - 1 day` - copied from a date-grain model - on timestamp data.
A rerun of the snapshot job also appended a new current row without closing the old one.

## Symptoms

- `make break-17 && make model-report`: as-of query returns 0 rows; check reports `gaps: ['j1']`.
- Some postings have two `is_current = 1` rows (after a rerun).

## Break it

```bash
make break-17 && make model-report
```

`make reset-17` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Closed `[from, to]` or half-open `[from, to)` intervals? What does `BETWEEN` do at the boundary?
</details>

<details><summary>Hint 2</summary>

Write the three invariants of a correct SCD2 per entity.
</details>

<details><summary>Hint 3</summary>

How do you make the SCD2 load idempotent (#07 again)?
</details>

## Guardrail

`tests/test_modeling.py::test_17_*`: half-open build has no gaps/overlaps and exactly one current row; the -1 day bug creates gaps; a blind append creates overlap + two current rows; `as_of` query semantics.

Run without Docker: `make test` (or `pytest -k test_17`).

## Interview questions this prepares you for

- Explain SCD types 1, 2, 3 (and 4/6). When do you use type 2?
- How do you implement SCD2 with MERGE in Spark/Delta or dbt snapshots?
- How do you query 'as of' a point in time?

See [`docs/interview_map.md`](../../docs/interview_map.md#17) for the STAR skeleton.
