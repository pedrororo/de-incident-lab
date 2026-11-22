"""Glue 4.0 job: bronze (raw JSON events) -> silver (clean, deduped Parquet, partitioned by dt).

Runs unchanged-in-spirit on real Glue: GlueContext, Job.init/commit, DynamicFrames,
transformation_ctx.  Locally the bookmark is *emulated* (state JSON in the lake) because
the Glue libs image has no Glue service to persist it - see incidents/10.

    make glue-silver            # = docker compose run --rm glue spark-submit ...

Break switches: 10 never commits the bookmark and appends blindly;
11 writes ``repartition(200)`` -> hundreds of tiny files per partition.
"""

import json
import os
import sys

sys.path.insert(0, os.environ.get("LAB_SRC", "/home/glue_user/workspace/src"))

from awsglue.context import GlueContext  # noqa: E402
from awsglue.dynamicframe import DynamicFrame  # noqa: E402
from awsglue.job import Job  # noqa: E402
from awsglue.utils import getResolvedOptions  # noqa: E402
from pyspark.conf import SparkConf  # noqa: E402
from pyspark.context import SparkContext  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from incident_lab import bookmarks, flags, lakefs  # noqa: E402
from incident_lab.schema import upcast  # noqa: E402
from incident_lab.tz import business_date  # noqa: E402

CTX = "bronze_job_postings"
BOOKMARK_KEY = "_bookmarks/glue_bronze_to_silver.json"

SILVER_SCHEMA = T.StructType([
    T.StructField(n, T.StringType()) for n in (
        "job_id", "company", "title", "location", "workplace", "posted_at", "first_seen_at",
        "last_seen_at", "source", "seniority", "skills_csv", "event_id", "dt")
] + [T.StructField("seq", T.IntegerType()), T.StructField("salary_min", T.IntegerType()),
     T.StructField("salary_max", T.IntegerType())])


def parse(line: str):
    """Raw event line -> canonical silver row (or None for undecodable lines)."""
    try:
        ev = upcast(json.loads(line))
    except Exception:  # poison pills were already DLQ'd upstream; skip defensively
        return None
    p, sal = ev["payload"], ev["payload"].get("salary") or {}
    return (p["job_id"], p["company"], p["title"], p.get("location"), p.get("workplace"),
            p["posted_at"], p["first_seen_at"], p["last_seen_at"], p["source"], p.get("seniority"),
            ",".join(p.get("skills") or []), ev["event_id"], business_date(p["first_seen_at"]),
            int(ev["seq"]), sal.get("min"), sal.get("max"))


def main():
    opts = ["JOB_NAME"] + (["LAKE_ROOT"] if "--LAKE_ROOT" in sys.argv else [])
    args = getResolvedOptions(sys.argv, opts)  # on AWS: --LAKE_ROOT s3://<bucket> (job default arg)
    lake = args.get("LAKE_ROOT") or os.environ.get("LAKE_ROOT", "s3a://lake")
    # Python workers are separate processes: ship incident_lab's path to them (on AWS use
    # --extra-py-files instead, see aws/terraform/glue.tf)
    sc = SparkContext(conf=SparkConf().set(
        "spark.executorEnv.PYTHONPATH", os.environ.get("LAB_SRC", "/home/glue_user/workspace/src")))
    hconf = sc._jsc.hadoopConfiguration()
    if os.environ.get("S3_ENDPOINT"):
        hconf.set("fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
        hconf.set("fs.s3a.path.style.access", "true")
        hconf.set("fs.s3a.connection.ssl.enabled", "false")
        hconf.set("fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        hconf.set("fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    glue = GlueContext(sc)
    spark = glue.spark_session
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    job = Job(glue)
    job.init(args["JOB_NAME"], args)  # on real Glue this loads the bookmark for the job

    state = lakefs.read_json(lake, BOOKMARK_KEY)
    objects = lakefs.list_objects(lake, "bronze/job_postings/")
    new = bookmarks.select_new(objects, state, CTX)
    print(f"[bookmark] {len(objects)} bronze files, {len(new)} new since {state.get(CTX, {}).get('hwm')}")
    if not new:
        job.commit()
        return

    lines = spark.read.text([lakefs.uri(lake, o["key"]) for o in new]).rdd.map(lambda r: r.value)
    df = spark.createDataFrame(lines.map(parse).filter(lambda r: r is not None), SILVER_SCHEMA)
    latest = Window.partitionBy("source", "job_id").orderBy(F.col("seq").desc())
    df = df.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")

    silver = lakefs.uri(lake, "silver/job_postings")
    if flags.is_broken("10"):
        # BUG: rely on bookmarks for exactly-once, append, and... forget job.commit().
        dyf = DynamicFrame.fromDF(df.repartition("dt"), glue, "silver_dyf")
        glue.write_dynamic_frame.from_options(
            frame=dyf, connection_type="s3", format="glueparquet",
            connection_options={"path": silver, "partitionKeys": ["dt"]}, transformation_ctx="silver_sink")
        print("[bookmark] NOT committed")
        return

    # Fix (defence in depth): merge with the existing rows of the touched partitions, dedupe,
    # overwrite only those partitions.  Rerunning the job is now a no-op.
    touched = [r.dt for r in df.select("dt").distinct().collect()]
    try:
        existing = spark.read.schema(SILVER_SCHEMA).parquet(silver).where(F.col("dt").isin(touched))
        df = df.unionByName(existing)
        df = df.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1").drop("_rn")
    except Exception as exc:  # first run: no silver yet
        print("[silver] no existing data:", type(exc).__name__)
    df = df.localCheckpoint(eager=True)  # never overwrite a path while lazily reading it
    out = df.repartition(200) if flags.is_broken("11") else df.repartition("dt")
    out.write.mode("overwrite").partitionBy("dt").parquet(silver)

    lakefs.write_json(lake, BOOKMARK_KEY, bookmarks.commit(state, CTX, new))
    job.commit()
    print(f"[silver] wrote {df.count()} rows into {len(touched)} partitions; bookmark committed")


if __name__ == "__main__":
    main()
