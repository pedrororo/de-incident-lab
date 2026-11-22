# 06 - Solution: Catchup / backfill explosion

## 1. Detect

Run-count/queued-task alert; other DAGs missing SLAs; spike in source API 429s.

## 2. Diagnose

DAG details show `catchup=True`, `start_date=2025-01-01`; `planned_runs(...)` = 690. The copy-paste is in git blame.

## 3. Fix

Immediate: pause the DAG, mark the unwanted runs failed / delete them. Code: real `start_date`,
`catchup=False`, `max_active_runs=2` (`dags/jobs_daily_ingest.py` when the flag is off). If history
is needed, run an explicit, throttled backfill in waves and only after the task is idempotent (#07).

## 4. Validate

`make reset-06`, re-parse, unpause: exactly one run for the latest interval.

## 5. Prevent

DAG-integrity test in CI asserting `catchup=False` (or an explicit allow-list) and `start_date` within N days; `guard_backfill` in the deploy pipeline; a pool for the source API.

## 6. Communicate (postmortem summary)

Impact: X DAGs delayed by H hours, source API throttled. Root cause: copied DAG with old start_date + catchup. Fix: catchup off, bounded backfill. Follow-ups: DAG lint in CI, source pool.
