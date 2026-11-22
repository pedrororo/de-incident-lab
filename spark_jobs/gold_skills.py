"""EMR stand-in #2: silver -> gold (skill extraction, salary normalisation, aggregations).

    make spark-gold                 # local[2], 1 GB driver, AMPLIFY=50 rows per posting
    open http://localhost:4040      # Spark UI: Stages -> look at task duration / shuffle read

Break switches:
 12 skew + OOM: AQE off, no broadcast, sort-merge join on the hot ``source`` key and a
    ``collect_list`` per source -> one giant task -> OutOfMemoryError / stage stuck at 199/200.
 13 wrong partitioning: postings_by_day written partitionBy("posted_at") (a timestamp).
"""

import argparse

from common import lake, session
from pyspark.sql import functions as F

from incident_lab import flags


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--amplify", type=int, default=50, help="fake prod volume: rows x N")
    a = ap.parse_args()
    skewed = flags.is_broken("12")
    conf = ({"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1",
             "spark.sql.shuffle.partitions": "8"} if skewed else
            {"spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.skewJoin.enabled": "true",
             "spark.sql.adaptive.coalescePartitions.enabled": "true"})
    spark = session("gold_skills", conf)
    root = lake()

    silver = spark.read.parquet(f"{root}/silver/job_postings")
    big = silver.crossJoin(spark.range(a.amplify).withColumnRenamed("id", "replica"))
    skills = (big.withColumn("skill", F.explode(F.split("skills_csv", ",")))
              .withColumn("skill", F.lower(F.trim("skill"))).filter("skill != ''"))

    source_dim = silver.groupBy("source").agg(F.countDistinct("job_id").alias("source_postings"))
    if skewed:
        joined = skills.join(source_dim, "source")  # shuffle join on 6 keys, 60% on one
        per_source = joined.groupBy("source").agg(
            F.collect_list(F.struct("job_id", "skill", "title", "company")).alias("rows"))
        per_source.select("source", F.size("rows").alias("n")).show()  # forces the hot task
    else:
        joined = skills.join(F.broadcast(source_dim), "source")  # tiny dim -> broadcast, no shuffle

    demand = (joined.groupBy("skill", "source")
              .agg(F.countDistinct("job_id").alias("postings"),
                   F.percentile_approx("salary_min", 0.5).alias("median_salary_min")))
    demand.coalesce(1).write.mode("overwrite").parquet(f"{root}/gold/skill_demand")

    by_day = silver.withColumn("posted_date", F.substring("posted_at", 1, 10))
    part_col = "posted_at" if flags.is_broken("13") else "posted_date"
    (by_day.repartition(part_col).write.mode("overwrite").partitionBy(part_col)
     .parquet(f"{root}/gold/postings_by_day"))
    print(f"[gold] skill_demand rows={demand.count()} partitioned postings_by_day by {part_col}")


if __name__ == "__main__":
    main()
