# 07 - Solution: Non-idempotent task rerun duplicates data

## 1. Detect

Post-load uniqueness/row-count check (`check` task) and daily DQ on the warehouse.

## 2. Diagnose

Task-instance log: try 1 raised *after* the commit; try 2 appended again. Row counts per ds are exact multiples.

## 3. Fix

`warehouse.load_idempotent`: delete the run's `ds` partition and insert in one transaction
(the warehouse equivalents: `MERGE`, `INSERT OVERWRITE ... PARTITION (ds=...)`, Delta `replaceWhere`).
Clean up: rerun the fixed task for the affected dates - it overwrites them.

## 4. Validate

`make reset-07`, clear `load` three times: counts unchanged, `check` green.

## 5. Prevent

Idempotency test for every loader (run twice, assert equal); uniqueness DQ; code review rule: no blind INSERT keyed by run date.

## 6. Communicate (postmortem summary)

Impact: N days double-counted in the jobs dashboard. Root cause: append-only load + retry after a post-commit timeout. Fix: partition overwrite + rerun. Follow-ups: loader idempotency tests.
