# 11 - Solution: The small-files problem

## 1. Detect

Files-per-partition / avg file size check in the DAG `data_quality` task; Athena query-time trend.

## 2. Diagnose

Lake listing + report; job code shows `repartition(200)` before a partitioned write.

## 3. Fix

Repartition **by the partition column** (`repartition("dt")`) so each task writes one partition, or
size N with `output_files_for(bytes, 128 MB)`; add a compaction job (`plan_compaction`) for the
existing partitions; on read, Glue `groupFiles='inPartition'`. Table formats (Iceberg/Delta) give
`OPTIMIZE`/rewrite_data_files.

## 4. Validate

`make reset-11 && make glue-silver && make lake-files`: ~1 file per partition.

## 5. Prevent

Small-files DQ threshold in the DAG; writer helper that sizes output; scheduled compaction.

## 6. Communicate (postmortem summary)

Impact: queries 10x slower, S3 requests 3x. Root cause: repartition(200) before partitioned write. Fix: partition-aligned writes + compaction. Follow-ups: file-size check.
