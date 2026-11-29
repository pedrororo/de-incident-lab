-- Incident 21: VARIANT schema drift breaks a flattened view.
USE SCHEMA LAB_DB.ANALYTICS;

CREATE OR REPLACE TABLE raw_postings (payload VARIANT, loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP());
INSERT INTO raw_postings (payload)
  SELECT PARSE_JSON(column1) FROM VALUES
  ('{"job_id": 1, "source": "gupy", "title": "Data Engineer", "location": "Sao Paulo", "salary": 12001}'),
  ('{"job_id": 100, "source": "lever", "title": "Analytics Engineer", "location_name": "Belo Horizonte",
     "salary": {"min": 9000, "max": 12000, "currency": "BRL"}}'),
  ('{"job_id": 200, "source": "workday", "title": "", "salary": "a combinar"}');

-- BROKEN: hard casts. Fails the whole query on the object salary:
--   100071 (22000): Failed to cast variant value {...} to FIXED
CREATE OR REPLACE VIEW v_postings_strict AS
SELECT payload:job_id::string AS job_id, payload:source::string AS source,
       payload:title::string AS title, payload:location::string AS location,
       payload:salary::number AS salary
FROM raw_postings;
SELECT * FROM v_postings_strict;

-- FIXED: tolerant extraction (known shapes + aliases), contract flag, quarantine.
CREATE OR REPLACE VIEW v_postings_extracted AS
SELECT payload:job_id::string AS job_id,
       payload:source::string AS source,
       NULLIF(payload:title::string, '') AS title,
       COALESCE(payload:location::string, payload:location_name::string) AS location,
       IFF(IS_OBJECT(payload:salary), payload:salary:min::number, TRY_TO_NUMBER(payload:salary::string)) AS salary_min,
       IFF(IS_OBJECT(payload:salary), payload:salary:max::number, TRY_TO_NUMBER(payload:salary::string)) AS salary_max,
       payload:salary:currency::string AS currency,
       (title IS NULL OR job_id IS NULL
        OR (payload:salary IS NOT NULL AND NOT IS_NULL_VALUE(payload:salary) AND salary_max IS NULL)) AS breaks_contract,
       payload, loaded_at
FROM raw_postings;

CREATE OR REPLACE VIEW v_postings AS
SELECT * EXCLUDE (payload, breaks_contract) FROM v_postings_extracted WHERE NOT breaks_contract;

CREATE OR REPLACE TABLE raw_postings_quarantine AS
SELECT payload, loaded_at, CURRENT_TIMESTAMP() AS quarantined_at FROM v_postings_extracted WHERE breaks_contract;

-- drift detection: keys never seen before (alert if any, or if quarantine share > 1%)
SELECT DISTINCT f.key FROM raw_postings, LATERAL FLATTEN(input => payload) f
WHERE f.key NOT IN ('job_id', 'source', 'title', 'location', 'location_name', 'salary', 'currency',
                    'workplace', 'posted_at');
SELECT COUNT_IF(breaks_contract) / COUNT(*) AS quarantine_share FROM v_postings_extracted;
