# 16 - Solution: Missing surrogate keys: natural-key collisions across sources

## 1. Detect

Uniqueness test on `(source, job_id)` and a 'history flips' anomaly check.

## 2. Diagnose

`natural_key_collisions(rows)` lists ids present in more than one source.

## 3. Fix

`job_sk = md5(source || '-' || job_id)` as the PK, natural key kept with `UNIQUE(source_sk, job_id)`; rebuild dependent tables (snapshot, bridge).

## 4. Validate

`make reset-16 && make model-report`: 2 postings.

## 5. Prevent

Key policy in the modeling guide; generic test 'unique(source, natural_key)' on every source-derived entity.

## 6. Communicate (postmortem summary)

Impact: N postings merged, wrong histories. Root cause: natural key assumed global. Fix: surrogate key + rebuild. Follow-ups: key policy.
