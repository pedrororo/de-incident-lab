# 15 - Solution: Fan-out join double-counting (wrong grain)

## 1. Detect

Reconciliation test: metric total vs dimension count; grain test on every mart.

## 2. Diagnose

Fan-out factor of the join (~3.4 skills per posting).

## 3. Fix

Count distinct posting keys, or pre-aggregate the bridge to posting grain (e.g. `has_skill_x` flags) before joining; document the grain in the model (see `models/jobs_model.sql`).

## 4. Validate

`make reset-15 && make model-report`: total == postings.

## 5. Prevent

dbt-style tests: unique on the declared grain of every model, reconciliation against dimensions.

## 6. Communicate (postmortem summary)

Impact: KPI overstated 3.4x for N days. Root cause: join to bridge changed grain. Fix: distinct/pre-aggregation. Follow-ups: grain tests.
