-- Incident 24: accidental DELETE recovered with Time Travel + the governance that prevents it.
USE ROLE SYSADMIN;
USE SCHEMA LAB_DB.ANALYTICS;

CREATE OR REPLACE TABLE fct_job_snapshot (job_key STRING, company STRING, workplace STRING, salary NUMBER(12,2))
  DATA_RETENTION_TIME_IN_DAYS = 7;   -- max 1 on Standard edition / transient tables; up to 90 on Enterprise
INSERT INTO fct_job_snapshot
  SELECT 'gupy:' || SEQ4(), 'Company ' || MOD(SEQ4(), 7), DECODE(MOD(SEQ4(), 3), 0, 'remote', 1, 'hybrid', 'onsite'),
         9000 + 100 * SEQ4()
  FROM TABLE(GENERATOR(ROWCOUNT => 50));

-- the accident
DELETE FROM fct_job_snapshot WHERE workplace = 'remote';
SET oops = LAST_QUERY_ID();

-- diagnose: who, when, how many rows
SELECT query_id, user_name, role_name, start_time, rows_deleted
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY()) WHERE query_id = $oops;

-- recover: peek, then put back only what is missing (idempotent), or clone to compare first
SELECT COUNT(*) FROM fct_job_snapshot BEFORE(STATEMENT => $oops);
INSERT INTO fct_job_snapshot
  SELECT * FROM fct_job_snapshot BEFORE(STATEMENT => $oops)
  EXCEPT SELECT * FROM fct_job_snapshot;
CREATE OR REPLACE TABLE fct_job_snapshot_at_oops CLONE fct_job_snapshot BEFORE(STATEMENT => $oops);
-- DROP TABLE by mistake? UNDROP TABLE fct_job_snapshot;

-- governance: least privilege (the incident started with GRANT ALL ... TO ROLE ANALYST)
USE ROLE SECURITYADMIN;
CREATE ROLE IF NOT EXISTS ANALYST;
CREATE ROLE IF NOT EXISTS TRANSFORMER;
CREATE ROLE IF NOT EXISTS HR_ANALYST;
GRANT ROLE ANALYST TO ROLE TRANSFORMER;
GRANT ROLE TRANSFORMER TO ROLE SYSADMIN;
GRANT ROLE ANALYST TO ROLE HR_ANALYST;
GRANT USAGE ON DATABASE LAB_DB TO ROLE ANALYST;
GRANT USAGE ON SCHEMA LAB_DB.ANALYTICS TO ROLE ANALYST;
REVOKE ALL PRIVILEGES ON TABLE LAB_DB.ANALYTICS.fct_job_snapshot FROM ROLE ANALYST;
GRANT SELECT ON ALL TABLES IN SCHEMA LAB_DB.ANALYTICS TO ROLE ANALYST;
GRANT SELECT ON FUTURE TABLES IN SCHEMA LAB_DB.ANALYTICS TO ROLE ANALYST;
GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA LAB_DB.ANALYTICS TO ROLE TRANSFORMER;
SHOW GRANTS TO ROLE ANALYST;   -- guardrail input: no INSERT/UPDATE/DELETE/TRUNCATE/OWNERSHIP

-- masking policy (Enterprise edition feature): only HR sees salaries
USE ROLE SYSADMIN;
CREATE OR REPLACE MASKING POLICY salary_mask AS (v NUMBER) RETURNS NUMBER ->
  CASE WHEN IS_ROLE_IN_SESSION('HR_ANALYST') THEN v ELSE NULL END;
ALTER TABLE fct_job_snapshot MODIFY COLUMN salary SET MASKING POLICY salary_mask;
