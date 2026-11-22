-- Athena-style queries over the lake (run with: make query).  DuckDB speaks the same SQL
-- you would write in Athena for these, minus Glue Catalog table names.

-- silver: one row per posting (grain check: must return 0 rows)
SELECT job_id, source, COUNT(*) AS c
FROM read_parquet('s3://lake/silver/job_postings/*/*.parquet', hive_partitioning = true)
GROUP BY 1, 2 HAVING COUNT(*) > 1 LIMIT 10;

-- silver: postings per business date (BRT) and workplace
SELECT dt, workplace, COUNT(*) AS postings
FROM read_parquet('s3://lake/silver/job_postings/*/*.parquet', hive_partitioning = true)
GROUP BY 1, 2 ORDER BY 1 DESC, 3 DESC LIMIT 20;

-- gold: demand per skill per source
SELECT skill, source, postings, median_salary_min
FROM read_parquet('s3://lake/gold/skill_demand/*.parquet')
ORDER BY postings DESC LIMIT 20;
