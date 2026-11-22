# 10 - Solution: Glue job bookmark: reprocessing (and the silent missed file)

## 1. Detect

Silver uniqueness check `(source, job_id)` and row-count delta check; bookmark watermark in run logs.

## 2. Diagnose

Run logs show `since None`; code diff shows `job.commit()` missing; the state file `_bookmarks/glue_bronze_to_silver.json` never changes.

## 3. Fix

Restore `job.commit()` and keep `transformation_ctx` on every source; treat bookmarks as an
*optimisation*, not a correctness guarantee: merge-and-overwrite the touched `dt` partitions with a
dedupe by `(source, job_id)` latest `seq` (`glue_jobs/bronze_to_silver.py` fixed path). Use a
watermark plus the set of keys at the watermark to avoid missing same-second files.

## 4. Validate

`make reset-10`, run the job twice: second run reads 0 files, `silver-count` rows == postings.

## 5. Prevent

Uniqueness DQ on silver in the Airflow DAG (`data_quality` task), integration test running the job twice, alert if watermark does not advance for 2 runs.

## 6. Communicate (postmortem summary)

Impact: silver inflated Nx, downstream gold double counted. Root cause: bookmark never committed + append writes. Fix: commit + idempotent partition merge. Follow-ups: DQ uniqueness, rerun test.
