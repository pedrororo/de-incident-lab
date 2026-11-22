"""Tiny S3 helper for the local S3 store (SeaweedFS) (or real S3 when S3_ENDPOINT is unset)."""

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


def ensure_bucket(bucket: str = BUCKET) -> None:
    c = client()
    if bucket not in {b["Name"] for b in c.list_buckets().get("Buckets", [])}:
        c.create_bucket(Bucket=bucket)


def main() -> None:
    """``python -m incident_lab.runtime.lake_s3 init | files PREFIX``"""
    import sys

    from ..compaction import small_file_report

    cmd = sys.argv[1] if len(sys.argv) > 1 else "init"
    if cmd == "init":
        ensure_bucket()
        print(f"bucket s3://{BUCKET} ready")
    elif cmd == "files":
        prefix = sys.argv[2] if len(sys.argv) > 2 else ""
        objs = [o for o in list_objects(prefix) if not o["key"].endswith(("_SUCCESS", ".crc"))]
        for o in objs[:20]:
            print(f"{o['size']:>12}  {o['last_modified']}  {o['key']}")
        if len(objs) > 20:
            print(f"... {len(objs) - 20} more")
        print(small_file_report(objs))


if __name__ == "__main__":
    main()
