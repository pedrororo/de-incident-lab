# 14 - Solution: "Why Glue AND EMR?" - the cost runaway

## 1. Detect

AWS Budgets alarm (see `aws/terraform/budget.tf`), Cost Explorer by tag `job`.

## 2. Diagnose

Cost by job: the long gold and backfill jobs dominate; their DPU-hours vs equivalent EMR Serverless vCPU/GB-hours.

## 3. Fix

Keep Glue for short, bursty, catalog/bookmark-driven ETL (bronze->silver); run heavy/long jobs
with custom libraries on EMR Serverless (or EMR on EC2 with spot for big backfills). Orchestrate
both from Airflow (`GlueJobOperator`, `EmrServerlessStartJobRunOperator`). See `docs/glue_vs_emr.md`.

## 4. Validate

`make reset-14 && make cost-report`: under budget.

## 5. Prevent

Cost tags per job, budget alarms, an engine-selection ADR, monthly cost review.

## 6. Communicate (postmortem summary)

Impact: +X% monthly spend. Root cause: one-engine-fits-all decision. Fix: workload-based engine choice. Follow-ups: ADR + budgets.
