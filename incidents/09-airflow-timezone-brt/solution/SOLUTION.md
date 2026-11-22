# 09 - Solution: Timezone bug: the 06:00 report runs at 03:00 BRT

## 1. Detect

Freshness check: report built before source landed; reconciliation between dashboard and lake per day.

## 2. Diagnose

`fire_time_local(6, UTC, day)` = 03:00 BRT. DAG `start_date` is UTC so cron is evaluated in UTC.

## 3. Fix

Timezone-aware `start_date=pendulum.datetime(..., tz="America/Sao_Paulo")` (cron is then evaluated
in BRT). Store timestamps in UTC, derive `dt` explicitly with `business_date()` in BRT and document it.
Better still: trigger on data arrival (dataset/sensor) instead of wall clock.

## 4. Validate

`make reset-09`: next run at 06:00 BRT (09:00 UTC); report task succeeds.

## 5. Prevent

Unit test 'schedule fires after source ready'; a convention doc: UTC storage, BRT business date, tz-aware DAGs only (DAG lint).

## 6. Communicate (postmortem summary)

Impact: report used D-1 data for N days. Root cause: cron evaluated in UTC. Fix: tz-aware DAG. Follow-ups: freshness check, tz convention.
