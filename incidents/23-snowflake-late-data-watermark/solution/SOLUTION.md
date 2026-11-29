# 23 - Solution: Late-arriving data misses a watermark-based incremental model

## 1. Detect

A reconciliation check after each run: source rows per event day vs model rows per event day
(`snowflake/incremental.py::reconcile`). Any non-zero difference older than the lateness SLA alerts.
A weekly full-refresh diff in CI is a cheap second net.

## 2. Diagnose

Find missing rows (`raw_events` anti-join `fct_events`) and compare their `event_time` with
`loaded_at`: every missing row arrived after the model's `MAX(event_time)` had already passed it.
`max_lateness_minutes` on the raw table gives the real lateness (360 min here).

## 3. Fix

Both halves together:

1. Lookback window: `WHERE event_time > MAX(event_time) - INTERVAL '<p99 lateness + margin>'`; better,
   when available, a watermark on the load time (`loaded_at`, Snowpipe's load metadata, or a stream on
   the raw table), which is immune to event-time lateness.
2. Idempotent write: `MERGE` on `event_id` (dbt: `unique_key='event_id'`, `incremental_strategy='merge'`)
   so the overlap is re-read harmlessly. A lookback with append only trades missing rows for duplicates.

Rows later than the window are caught by the reconciliation and fixed by a scheduled
`--full-refresh` or a bounded backfill of the affected days (safe because the write is a MERGE).
Locally: `snowflake/incremental.py::run_lookback_merge`; SQL: `warehouse/snowflake/23_late_data_watermark.sql`.

## 4. Validate

`make reset-23 && make sf-report`: nothing missing, no duplicates. Rerunning the last run changes nothing.

## 5. Prevent

`tests/test_warehouse.py::test_23_*`; reconciliation as a DQ task; lookback sized from observed
lateness and reviewed when a source changes; dbt `unique` test on `event_id`.

## 6. Communicate (postmortem summary)

Impact: fact table ~14% short for late sources for N weeks; no failed runs. Root cause: event-time
watermark with no lookback. Fix: 3 h lookback + MERGE, affected days backfilled. Follow-ups:
reconciliation alert, lateness monitoring per source.
