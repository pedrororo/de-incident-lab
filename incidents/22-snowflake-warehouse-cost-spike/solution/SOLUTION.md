# 22 - Solution: Warehouse cost spike - runaway query, no auto-suspend

A filled postmortem for this incident is in [POSTMORTEM.md](POSTMORTEM.md).

## 1. Detect

A resource monitor (`NOTIFY` at 75%, `SUSPEND` at 100% of a daily/monthly quota) and a daily
credits-by-warehouse report from `WAREHOUSE_METERING_HISTORY`. Here neither existed: finance noticed.

## 2. Diagnose

1. Credits per warehouse per day (`WAREHOUSE_METERING_HISTORY`): `ADHOC_WH` is the outlier.
2. Longest queries (`QUERY_HISTORY` ordered by `TOTAL_ELAPSED_TIME`): one 5 h 10 min join on the wrong key.
3. Billed vs busy time: `make sf-cost` with the flag shows 12.5 billed hours for 5.2 busy hours (58% idle)
   -> `SHOW WAREHOUSES` shows `auto_suspend` NULL. Statement timeout still the 2-day default.
4. `PARTITIONS_SCANNED / PARTITIONS_TOTAL` = 0.96 on the dashboard query: no pruning
   (`TO_DATE(posted_at)` on a column the table is not clustered by).

## 3. Fix

- Stop the bleeding: `SYSTEM$CANCEL_QUERY`, `ALTER WAREHOUSE ADHOC_WH SUSPEND`.
- `AUTO_SUSPEND = 60` (ad hoc/ETL; BI can keep a few minutes to keep the cache warm), `AUTO_RESUME = TRUE`.
- `STATEMENT_TIMEOUT_IN_SECONDS = 3600` on ad hoc and ETL warehouses, 600 on BI.
- Resource monitor per warehouse with `SUSPEND` / `SUSPEND_IMMEDIATE` triggers.
- Pruning: filter on `posted_date` and `CLUSTER BY (posted_date)` only if the table is large and the
  filter is common (automatic clustering costs credits too); right-size the ad hoc warehouse (Medium).
- Ownership: only a platform role can `ALTER WAREHOUSE`; warehouses are defined in Terraform.

## 4. Validate

`make reset-22 && make sf-cost`: 23.5 credits (was 114.6), no config problems, monitor quiet.

## 5. Prevent

`tests/test_warehouse.py::test_22_*` (config lint rejects disabled auto-suspend and two-day timeouts);
the same lint in CI for the warehouse Terraform; resource monitors on every warehouse; a weekly
"top 10 queries by credits" review.

## 6. Communicate (postmortem summary)

Impact: ~$270 over a normal day (4.9x). Root cause: a runaway query on a warehouse with auto-suspend
disabled and no statement timeout. Fix: suspend after 60 s, 1 h timeout, resource monitors.
Follow-ups: warehouse config in code with a lint, pruning fix for the dashboard query.
