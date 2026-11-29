# 20 - Solution: MERGE from a stream produces duplicates

## 1. Detect

A `unique` test on `dim_posting.job_key` after every task run (dbt test or a DQ query:
`SELECT job_key FROM dim_posting GROUP BY 1 HAVING COUNT(*) > 1`), plus row count vs
`COUNT(DISTINCT job_key)` on the dashboard source. A `100090 Duplicate row detected during DML action`
failure on the task is the other half of the same bug.

## 2. Diagnose

Count rows per key in the stream batch (`SELECT job_key, COUNT(*) FROM posting_stream GROUP BY 1 HAVING COUNT(*) > 1`):
several versions per key. `MERGE` evaluates NOT MATCHED against the target as it was when the
statement started, so every version of a new key is inserted; for existing keys several source rows
update one target row (nondeterministic -> error by default). `make sf-report` with the flag: 6 rows, 3 keys.

## 3. Fix

Reduce the source to one row per key before the merge, and never let an older version overwrite a newer one:

```sql
MERGE INTO dim_posting t
USING (SELECT * FROM posting_stream
       WHERE METADATA$ACTION = 'INSERT'
       QUALIFY ROW_NUMBER() OVER (PARTITION BY job_key ORDER BY updated_at DESC, seq DESC) = 1) s
ON t.job_key = s.job_key
WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT ...;
```

`seq` (or the connector's offset / `METADATA$ROW_ID` ordering) breaks ties on equal timestamps.
Keep `ERROR_ON_NONDETERMINISTIC_MERGE = TRUE`: it turns a silent wrong answer into a loud failure.
Repair: `CREATE TABLE dim_posting_fixed AS SELECT * FROM dim_posting QUALIFY ROW_NUMBER() OVER
(PARTITION BY job_key ORDER BY updated_at DESC, seq DESC) = 1`, then swap (`ALTER TABLE ... SWAP WITH`).
Locally: `snowflake/merge.py::merge_dedup`.

## 4. Validate

`make reset-20 && make sf-report`: 3 rows, 3 keys, no duplicates. Replay the same batch: no change.

## 5. Prevent

`tests/test_warehouse.py::test_20_*`; `unique` + `not_null` tests on every merge key; code review rule:
the `USING` clause of a `MERGE` must be unique on the `ON` key (a `QUALIFY` or a `GROUP BY`).

## 6. Communicate (postmortem summary)

Impact: open postings over-counted ~40% for N hours after the new ATS was onboarded. Root cause: a
`MERGE` fed by a stream with several versions per key. Fix: latest-version dedup before the merge,
version guard on update, table repaired with a swap. Follow-ups: uniqueness tests on all merge targets.
