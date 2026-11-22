# 13 - Solution: Wrong partitioning (partitionBy a timestamp)

## 1. Detect

Partition-count / files-per-partition checks; crawler duration; Athena 'too many partitions' errors.

## 2. Diagnose

List the prefix; distinct values of `posted_at` ~ rows.

## 3. Fix

Derive a low-cardinality column (`posted_date`, in the business timezone, see #09) and partition by
it; rewrite the table; drop and recreate the catalog table (or use Athena partition projection).

## 4. Validate

`make reset-13 && make spark-gold`: ~30 partitions for a 30-day window.

## 5. Prevent

Partition-scheme check in code review / CI on writer helpers; Glue table creation via IaC with explicit partition keys.

## 6. Communicate (postmortem summary)

Impact: catalog and queries unusable for table X. Root cause: timestamp partition key. Fix: date partition + rewrite. Follow-ups: scheme check.
