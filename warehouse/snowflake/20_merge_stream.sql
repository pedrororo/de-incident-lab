-- Incident 20: MERGE from a stream inserts duplicates (several versions per key in one batch).
USE SCHEMA LAB_DB.ANALYTICS;

CREATE OR REPLACE TABLE raw_posting_changes (job_key STRING, title STRING, workplace STRING,
  salary NUMBER(12,2), updated_at TIMESTAMP_NTZ, seq INTEGER);
CREATE OR REPLACE TABLE dim_posting LIKE raw_posting_changes;
CREATE OR REPLACE STREAM posting_stream ON TABLE raw_posting_changes;

INSERT INTO raw_posting_changes VALUES
  ('gupy:101', 'Data Engineer',          'remote', NULL,  '2026-11-20 09:00:00', 1),
  ('gupy:101', 'Data Engineer II',       'remote', NULL,  '2026-11-20 11:00:00', 2),
  ('gupy:101', 'Senior Data Engineer',   'remote', 18000, '2026-11-20 15:00:00', 3),
  ('lever:7',  'Analytics Engineer',     'hybrid', NULL,  '2026-11-20 10:00:00', 4),
  ('workday:55','Data Platform Engineer','remote', NULL,  '2026-11-20 08:00:00', 5),
  ('workday:55','Data Platform Engineer','remote', 15000, '2026-11-20 08:00:00', 6);

-- BROKEN: straight from the stream. New keys -> every version is NOT MATCHED -> 6 rows, 3 keys.
-- (Run it once, check, then recreate dim_posting and the stream before the fixed version:
--  consuming the stream in a DML advances its offset.)
MERGE INTO dim_posting t
USING posting_stream s ON t.job_key = s.job_key
WHEN MATCHED THEN UPDATE SET title = s.title, salary = s.salary, updated_at = s.updated_at, seq = s.seq
WHEN NOT MATCHED THEN INSERT (job_key, title, workplace, salary, updated_at, seq)
  VALUES (s.job_key, s.title, s.workplace, s.salary, s.updated_at, s.seq);

SELECT job_key, COUNT(*) FROM dim_posting GROUP BY 1 HAVING COUNT(*) > 1;   -- symptom

-- FIXED: one row per key before the MERGE, and never let an older version win.
MERGE INTO dim_posting t
USING (
  SELECT * FROM posting_stream
  WHERE METADATA$ACTION = 'INSERT'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY job_key ORDER BY updated_at DESC, seq DESC) = 1
) s ON t.job_key = s.job_key
WHEN MATCHED AND s.updated_at >= t.updated_at THEN
  UPDATE SET title = s.title, workplace = s.workplace, salary = s.salary, updated_at = s.updated_at, seq = s.seq
WHEN NOT MATCHED THEN INSERT (job_key, title, workplace, salary, updated_at, seq)
  VALUES (s.job_key, s.title, s.workplace, s.salary, s.updated_at, s.seq);

-- guardrail (dbt `unique` test on job_key)
SELECT job_key FROM dim_posting GROUP BY 1 HAVING COUNT(*) > 1;   -- must return 0 rows
SHOW PARAMETERS LIKE 'ERROR_ON_NONDETERMINISTIC_MERGE' IN ACCOUNT; -- keep TRUE
