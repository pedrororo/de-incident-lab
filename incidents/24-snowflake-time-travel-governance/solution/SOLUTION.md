# 24 - Solution: Accidental DELETE recovered with Time Travel (+ roles, grants, masking)

## 1. Detect

Row-count anomaly check on `fct_job_snapshot` (drop > 10% day over day), and an alert on DML by
non-service roles in production schemas (`ACCESS_HISTORY` / `QUERY_HISTORY` where `role_name` is a
human role and `query_type` in DELETE/UPDATE/TRUNCATE).

## 2. Diagnose

`QUERY_HISTORY` filtered on the table and `query_type = 'DELETE'`: query id, user, role, time,
`rows_deleted`. `SHOW GRANTS TO ROLE ANALYST`: `ALL` on the table. `SHOW TABLES LIKE 'FCT_JOB_SNAPSHOT'`:
`retention_time` - 0 in the broken lab (a transient table created to save storage), 1 by default.

## 3. Fix

Recover (if inside retention):

```sql
INSERT INTO fct_job_snapshot
  SELECT * FROM fct_job_snapshot BEFORE(STATEMENT => '<delete query id>')
  EXCEPT SELECT * FROM fct_job_snapshot;              -- idempotent: re-running inserts 0
-- or compare first: CREATE TABLE ..._restored CLONE fct_job_snapshot BEFORE(STATEMENT => '...');
```

If retention expired: Fail-safe (7 days, via Snowflake Support, no SLA) or rebuild from raw - which is
why raw/bronze must be replayable. Then the governance fix:

- `DATA_RETENTION_TIME_IN_DAYS = 7` (or more on Enterprise) on critical permanent tables; transient
  only for re-buildable staging.
- Least privilege: `REVOKE ALL`, `GRANT SELECT` (+ future grants) to `ANALYST`; DML only through the
  `TRANSFORMER` role used by the pipeline; role hierarchy rolled up to `SYSADMIN`.
- Masking policy on salary for non-HR roles; humans use a dev clone (`CREATE DATABASE dev CLONE prod`)
  for experiments.

## 4. Validate

`make reset-24 && make sf-report`: `restored, 50 rows`, `ANALYST can DELETE: False`.

## 5. Prevent

`tests/test_warehouse.py::test_24_*` (least-privilege and retention lints run against `SHOW GRANTS`
/ `SHOW TABLES` output in CI); grants managed in Terraform; row-count anomaly alert.

## 6. Communicate (postmortem summary)

Impact: 34% of snapshot rows missing from Friday 18:00 to Monday 10:00; restored in 15 min with
Time Travel. Root cause: a read-only role with `ALL` privileges. Fix: least-privilege grants,
7-day retention, masking policy. Follow-ups: grants as code, dev clones for ad hoc work.
