# 10 - Glue job bookmark: reprocessing (and the silent missed file)

**Stack:** Glue 4.0 job, `transformation_ctx`, `job.init/commit`, bookmark emulation on S3  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

The `bronze_to_silver` Glue job appends to silver and relies on job bookmarks for exactly-once.
A refactor removed `job.commit()` from the happy path. Every run now re-reads all bronze files and
silver grows by the full history each day. Separately, a file that landed in the same second as the
last watermark was never processed at all.

## Symptoms

- `[bookmark] N bronze files, N new since None` on every run (watermark never advances).
- `make silver-count`: rows grows each run while distinct postings stays flat.
- Glue console on AWS: bookmark 'Reset' state / run history shows full reads every time.

## Break it

```bash
make up-lake
make spark-stream       # (needs up-kafka + produce) or: make consume-bronze
make break-10
make glue-silver && make glue-silver
make silver-count       # rows > distinct postings
```

`make reset-10` applies the reference fix (turns the switch off). Try to diagnose with the real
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

What three things must be true for a Glue bookmark to work? (bookmark enabled, `transformation_ctx`, `job.commit()`)
</details>

<details><summary>Hint 2</summary>

Bookmarks for S3 track file modification time. What happens with two files in the same second?
</details>

<details><summary>Hint 3</summary>

Even with bookmarks: what happens if the job fails after writing silver but before commit?
</details>

## Guardrail

`tests/test_lake.py::test_10_*`: no commit => reprocess; missing ctx => no bookmark; commit => no reprocess; strict `>` misses a same-second file while the (hwm, keys-at-hwm) strategy does not; 5 incremental runs process every file exactly once.

Run without Docker: `make test` (or `pytest -k test_10`).

## Interview questions this prepares you for

- How do Glue job bookmarks work? What are their limitations?
- How do you make an incremental Glue job idempotent if a run fails halfway?
- How would you reprocess a specific day (bookmark rewind / reset)?

See [`docs/interview_map.md`](../../docs/interview_map.md#10) for the STAR skeleton.
