"""EMR stand-in #1: Spark Structured Streaming  job-postings-raw  ->  bronze (raw JSON lines).

The file sink + checkpoint gives exactly-once *files* (the _spark_metadata log), even though
Kafka delivery into Spark is at-least-once.  ``trigger(availableNow=True)`` drains what is on
the topic and stops - the cheap "streaming as a scheduled batch" pattern (EMR step / Airflow).

Undecodable records go to bronze/_quarantine instead of breaking the stream (incident 03).
Deleting the checkpoint = replaying the topic from ``startingOffsets`` = duplicates in bronze
(incident 01, streaming flavour); silver's dedupe by (source, job_id, seq) absorbs that.

    make spark-stream
"""

from common import lake, session
from pyspark.sql import functions as F


def main():
    spark = session("stream_to_bronze")
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:9092")
           .option("subscribe", "job-postings-raw")
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 5000)
           .load())
    value = F.col("value").cast("string")
    emitted = F.get_json_object(value, "$.emitted_at")
    out = raw.select(
        value.alias("value"),
        F.when(emitted.isNull(), F.lit("_quarantine")).otherwise(F.substring(emitted, 1, 10)).alias("dt"),
    )
    query = (out.writeStream.format("text").partitionBy("dt")
             .option("path", f"{lake()}/bronze/job_postings")
             .option("checkpointLocation", f"{lake()}/_checkpoints/stream_to_bronze")
             .trigger(availableNow=True)
             .start())
    query.awaitTermination()
    print("[bronze] progress:", query.lastProgress and query.lastProgress.get("numInputRows"))


if __name__ == "__main__":
    main()
