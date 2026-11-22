# 11 - The small-files problem

**Stack:** Glue/Spark writers, `repartition`, S3 LIST/GET costs, Athena planning  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

Someone added `repartition(200)` to "parallelise the write". Silver now has up to 200 files of a
few KB per `dt` partition. Athena queries that took 3 s take 40 s, the Glue crawler takes 20 minutes
and the S3 request bill tripled.

## Symptoms

- `make lake-files PREFIX=silver/`: `avg_mb` ~0.01, `files_per_partition` > 100.
- `make query` noticeably slower; Spark UI shows thousands of tiny tasks for the read.

## Break it

```bash
make up-lake && make break-11
make glue-silver
make lake-files PREFIX=silver/job_postings/
```

`make reset-11` applies the reference fix (turns the switch off). Try to diagnose with the real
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

How many output files does `df.repartition(200).write.partitionBy('dt')` create, at most?
</details>

<details><summary>Hint 2</summary>

What is the per-file overhead for S3 and Parquet readers?
</details>

<details><summary>Hint 3</summary>

What is a good target file size, and how do you compute N for `coalesce/repartition`?
</details>

## Guardrail

`tests/test_lake.py::test_11_*`: small-file report, a bin-packing compaction plan that never mixes partitions and respects the target size, and `output_files_for(total_bytes)`.

Run without Docker: `make test` (or `pytest -k test_11`).

## Interview questions this prepares you for

- What is the small-files problem and how do you fix it?
- `coalesce` vs `repartition`? `maxRecordsPerFile`? Compaction jobs vs table formats (Iceberg/Delta OPTIMIZE)?
- Glue: `groupFiles`/`groupSize` for reading many small files.

See [`docs/interview_map.md`](../../docs/interview_map.md#11) for the STAR skeleton.
