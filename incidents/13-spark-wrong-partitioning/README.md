# 13 - Wrong partitioning (partitionBy a timestamp)

**Stack:** Spark/Glue writers, Hive-style partitions, Glue Catalog, Athena partition pruning  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

`postings_by_day` was written with `partitionBy("posted_at")` - a timestamp with second precision.
The lake now has one directory per second, the crawler created a table with tens of thousands of
partitions, and `MSCK REPAIR`/crawls time out. Queries filtering by day scan everything anyway.

## Symptoms

- `make lake-files PREFIX=gold/postings_by_day/`: one file per partition, thousands of partitions.
- Directory names like `posted_at=2026-10-03 14%3A22%3A05`.

## Break it

```bash
make break-13 && make spark-gold
make lake-files PREFIX=gold/postings_by_day/   # reference run: 989 partitions vs 30 after the fix
```

`make reset-13` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Cardinality of the partition column vs number of rows?
</details>

<details><summary>Hint 2</summary>

Which column do queries actually filter on?
</details>

<details><summary>Hint 3</summary>

Rule of thumb: partitions should hold at least ~128 MB-1 GB in production.
</details>

## Guardrail

`tests/test_lake.py::test_13_*`: `check_scheme` rejects near-unique / too-many partitions and accepts `posted_date`; `estimated_files` shows tasks x partitions explosion without a partition-aligned shuffle.

Run without Docker: `make test` (or `pytest -k test_13`).

## Interview questions this prepares you for

- How do you choose partition columns for a data lake table?
- Partitioning vs bucketing vs Z-order/clustering?
- How does partition pruning work in Athena/Spark? Partition projection in Athena?

See [`docs/interview_map.md`](../../docs/interview_map.md#13) for the STAR skeleton.
