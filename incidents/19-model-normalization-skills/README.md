# 19 - Normalization mistake: skills as a delimited string

**Stack:** 1NF, `dim_skill` + `job_skill` bridge, canonicalisation  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

`skills` was stored as the raw string from the posting: `"Python, SQL; spark"`. The 'top skills'
chart splits on commas only, so `"SQL; spark"` is one skill, `"PySpark/sql"` another, `"python"` and
`"Python"` are different, and `"glue"` is not `"aws glue"`.

## Symptoms

- `make break-19 && make model-report`: 6 'distinct skills' including `SQL; spark` and `PySpark/sql`.
- Top-skills ranking changes when a recruiter changes punctuation.

## Break it

```bash
make break-19 && make model-report
```

`make reset-19` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Which normal form does a delimited list violate?
</details>

<details><summary>Hint 2</summary>

What tables do you need for a many-to-many between postings and skills?
</details>

<details><summary>Hint 3</summary>

Where does canonicalisation (aliases, case) live - ingestion, silver, or a dimension?
</details>

<details><summary>Hint 4</summary>

Counter-question: when is *denormalising* the right call (analytics, OBT, arrays in Parquet)?
</details>

## Guardrail

`tests/test_modeling.py::test_19_*`: 1NF violation detector, canonical splitter with aliases, and the loaded `dim_skill` contains only canonical, non-delimited names.

Run without Docker: `make test` (or `pytest -k test_19`).

## Interview questions this prepares you for

- Explain 1NF/2NF/3NF with an example. When do you denormalise?
- How do you model tags/skills (many-to-many)?
- Arrays/structs in Parquet vs bridge tables in a warehouse?

See [`docs/interview_map.md`](../../docs/interview_map.md#19) for the STAR skeleton.
