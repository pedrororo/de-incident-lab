-- Incident 23: late-arriving rows missed by a watermark-based incremental model.
USE SCHEMA LAB_DB.ANALYTICS;

CREATE OR REPLACE TABLE raw_events (event_id STRING, job_key STRING, event_time TIMESTAMP_NTZ,
  loaded_at TIMESTAMP_NTZ, title STRING);
CREATE OR REPLACE TABLE fct_events (event_id STRING, job_key STRING, event_time TIMESTAMP_NTZ, title STRING);

-- BROKEN (what dbt compiles for `event_time > (select max(event_time) from {{ this }})` + append)
INSERT INTO fct_events
SELECT event_id, job_key, event_time, title FROM raw_events
WHERE event_time > (SELECT COALESCE(MAX(event_time), '1970-01-01'::TIMESTAMP_NTZ) FROM fct_events);

-- FIXED: lookback window sized from observed lateness + MERGE on the event key
SET lookback_minutes = 180;
MERGE INTO fct_events t
USING (
  SELECT event_id, job_key, event_time, title FROM raw_events
  WHERE event_time > (SELECT DATEADD('minute', -$lookback_minutes,
                                     COALESCE(MAX(event_time), '1970-01-01'::TIMESTAMP_NTZ)) FROM fct_events)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY loaded_at DESC) = 1
) s ON t.event_id = s.event_id
WHEN MATCHED THEN UPDATE SET job_key = s.job_key, event_time = s.event_time, title = s.title
WHEN NOT MATCHED THEN INSERT VALUES (s.event_id, s.job_key, s.event_time, s.title);

-- size the window from data (p99 / max lateness), not from a guess
SELECT APPROX_PERCENTILE(DATEDIFF('minute', event_time, loaded_at), 0.99) AS p99_min,
       MAX(DATEDIFF('minute', event_time, loaded_at)) AS max_min
FROM raw_events WHERE loaded_at >= DATEADD('day', -14, CURRENT_TIMESTAMP());

-- reconciliation (DQ task): source rows missing from the model, per event day
SELECT TO_DATE(r.event_time) AS d, COUNT(*) AS missing
FROM raw_events r LEFT JOIN fct_events f USING (event_id)
WHERE f.event_id IS NULL GROUP BY 1 ORDER BY 1;

-- dbt equivalent of the fix:
-- {{ config(materialized='incremental', unique_key='event_id', incremental_strategy='merge') }}
-- where event_time > (select dateadd('minute', -180, max(event_time)) from {{ this }})
