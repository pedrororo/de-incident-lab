# 19 - Solution: Normalization mistake: skills as a delimited string

## 1. Detect

Test: no delimiter characters in dimension names; cardinality alert on `dim_skill`.

## 2. Diagnose

Distinct values of the raw column; count delimiter characters.

## 3. Fix

Split + canonicalise at silver (`normalize.split_skills`), `dim_skill` (one row per canonical skill) and `job_skill` bridge; keep an alias table owned by the domain team.

## 4. Validate

`make reset-19 && make model-report`: 4 canonical skills.

## 5. Prevent

1NF test on dimension columns; alias table under review; unknown-skill report.

## 6. Communicate (postmortem summary)

Impact: wrong skill rankings published. Root cause: non-atomic column. Fix: bridge + canonical dim. Follow-ups: alias governance.
