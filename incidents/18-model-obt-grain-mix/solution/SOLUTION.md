# 18 - Solution: OBT mixing grains (star schema vs One Big Table)

## 1. Detect

Reconciliation vs `job_posting` count; semantic layer metric definitions.

## 2. Diagnose

Group the OBT by `job_sk`: multiple rows per posting (one per day).

## 3. Fix

Declare the grain in the table name/docs (`jobs_daily_snapshot`), expose metrics through a semantic layer (`COUNT(DISTINCT job_sk)`), keep the star schema (`job_posting` + `job_snapshot`) as the source of truth and build OBTs per use-case.

## 4. Validate

`make reset-18 && make model-report`: 400.

## 5. Prevent

Grain documented + tested for every model; metrics defined once (dbt metrics / semantic layer).

## 6. Communicate (postmortem summary)

Impact: weekly KPI overstated. Root cause: OBT grain not declared. Fix: distinct metric + renamed model. Follow-ups: grain tests, semantic layer.
