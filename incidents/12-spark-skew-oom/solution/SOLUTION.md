# 12 - Solution: Spark data skew + executor OOM (the EMR gold job)

## 1. Detect

Job duration SLA alert; Spark UI / EMR step logs; Ganglia/CloudWatch executor memory.

## 2. Diagnose

Stage summary: max >> median; key distribution of `source` (`skew_report`) shows linkedin 60%.

## 3. Fix

In order of preference: broadcast the small dimension (no shuffle); enable AQE
(`spark.sql.adaptive.enabled`, `skewJoin.enabled`) so skewed partitions are split; avoid
`collect_list` on hot keys (aggregate instead); salt the hot key (`salted_key`, two-stage aggregation)
when the join is big-big; right-size `spark.sql.shuffle.partitions`. Only then tune memory.

## 4. Validate

`make reset-12 && make spark-gold`: task durations even, job completes.

## 5. Prevent

Skew check on join keys in DQ, job-duration alert, AQE on by default in the cluster config (EMR configuration classification `spark-defaults`).

## 6. Communicate (postmortem summary)

Impact: gold late by H hours / failed. Root cause: hot key + shuffle join + collect_list. Fix: broadcast + AQE. Follow-ups: skew monitoring.
