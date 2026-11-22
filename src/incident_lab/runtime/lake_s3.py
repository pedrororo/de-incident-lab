"""Tiny S3 helper for MinIO (or real S3 when S3_ENDPOINT is unset)."""

from __future__ import annotations

import os


def client():
    import boto3  # lazy: only inside containers

    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT") or None,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
    )


BUCKET = os.environ.get("LAKE_BUCKET", "lake")


def put_text(key: str, body: str, bucket: str = BUCKET) -> None:
    client().put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"))


def list_objects(prefix: str, bucket: str = BUCKET) -> list[dict]:
    out = []
    paginator = client().get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            out.append({"key": o["Key"], "size": o["Size"],
                        "last_modified": o["LastModified"].strftime("%Y-%m-%dT%H:%M:%S")})
    return out
