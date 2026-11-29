-- Incident 22: warehouse cost spike - runaway query + a warehouse that never suspends.
-- Read-only diagnosis queries need ACCOUNTADMIN (or a role granted SNOWFLAKE.ACCOUNT_USAGE).
USE ROLE ACCOUNTADMIN;

-- 1. which warehouse burned the credits (latency: up to ~3 h)
SELECT warehouse_name, DATE_TRUNC('day', start_time) AS day, SUM(credits_used) AS credits
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
GROUP BY 1, 2 ORDER BY credits DESC;

-- 2. the longest queries and how badly they pruned (export this to CSV for `make sf-cost`)
SELECT query_id, warehouse_name, warehouse_size, user_name,
       TO_VARCHAR(start_time::TIMESTAMP_NTZ, 'YYYY-MM-DD"T"HH24:MI:SS') AS start_time,   -- ISO for the script
       TO_VARCHAR(end_time::TIMESTAMP_NTZ, 'YYYY-MM-DD"T"HH24:MI:SS') AS end_time, total_elapsed_time,
       execution_status, partitions_scanned, partitions_total, LEFT(query_text, 200) AS query_text
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -1, CURRENT_TIMESTAMP()) AND warehouse_name IS NOT NULL
ORDER BY total_elapsed_time DESC LIMIT 100;

-- 3. the configuration that allowed it
SHOW WAREHOUSES;                               -- look at auto_suspend (NULL/0 = never)
SHOW PARAMETERS LIKE 'STATEMENT_TIMEOUT_IN_SECONDS' IN WAREHOUSE LAB_WH;

-- stop the bleeding
-- SELECT SYSTEM$CANCEL_QUERY('<query_id>');
ALTER WAREHOUSE LAB_WH SUSPEND;

-- FIX: suspend fast, cap statements, cap the budget
ALTER WAREHOUSE LAB_WH SET AUTO_SUSPEND = 60 AUTO_RESUME = TRUE STATEMENT_TIMEOUT_IN_SECONDS = 3600;
CREATE OR REPLACE RESOURCE MONITOR ADHOC_DAILY WITH CREDIT_QUOTA = 20 FREQUENCY = DAILY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 75 PERCENT DO NOTIFY ON 100 PERCENT DO SUSPEND ON 110 PERCENT DO SUSPEND_IMMEDIATE;
ALTER WAREHOUSE LAB_WH SET RESOURCE_MONITOR = ADHOC_DAILY;

-- the full-scan dashboard query: cluster on the column it filters by, then check pruning
-- (fct_job_snapshot is created by 24_time_travel_governance.sql; clustering pays off on large tables only)
ALTER TABLE LAB_DB.ANALYTICS.fct_job_snapshot CLUSTER BY (posted_date);
SELECT SYSTEM$CLUSTERING_INFORMATION('LAB_DB.ANALYTICS.fct_job_snapshot', '(posted_date)');
-- and rewrite TO_DATE(posted_at) >= ... as posted_date >= ... so pruning can use min/max metadata
