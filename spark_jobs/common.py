"""Shared SparkSession builder for the EMR stand-in jobs."""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.environ.get("LAB_SRC", "/opt/lab/src"))

from pyspark.sql import SparkSession  # noqa: E402


def session(app: str, extra: dict | None = None) -> SparkSession:
    # Python workers are separate processes: they need incident_lab on their path too
    worker_path = ":".join([os.environ.get("LAB_SRC", "/opt/lab/src"), os.path.dirname(__file__)])
    b = SparkSession.builder.appName(app).config("spark.executorEnv.PYTHONPATH", worker_path)
    if os.environ.get("S3_ENDPOINT"):
        # On EMR you would use s3:// (EMRFS) with an instance profile instead of keys.
        b = (b.config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
             .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
             .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"]))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    return b.getOrCreate()


def lake() -> str:
    return os.environ.get("LAKE_ROOT", "s3a://lake").rstrip("/")
