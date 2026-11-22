# 17 - Solution: SCD2 overlaps and gaps

## 1. Detect

SCD2 invariants as tests (`check_scd2`): no overlaps, no gaps, one current row.

## 2. Diagnose

Find entities violating invariants; inspect boundaries of consecutive versions.

## 3. Fix

Half-open intervals (`valid_to` = next `valid_from`), `valid_to IS NULL` for current, change detection on tracked columns only (no version spam), MERGE that closes the previous version in the same transaction.

## 4. Validate

`make reset-17 && make model-report`: 1 row as-of, checks empty.

## 5. Prevent

SCD2 invariant tests in CI and as DQ; rerun-twice test for the snapshot job.

## 6. Communicate (postmortem summary)

Impact: historical counts understated. Root cause: date-grain interval logic on timestamps + non-idempotent rerun. Fix: half-open intervals + MERGE. Follow-ups: invariant tests.
