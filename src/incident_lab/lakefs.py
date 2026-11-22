"""Storage-agnostic listing for the lake: ``s3a://bucket/...`` (local S3 / AWS S3) or ``file:///...``.

Used by the Glue job's bookmark emulation.  The file backend is stdlib-only (tested);
the S3 backend needs boto3 (present in the Glue image).
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

DATA_SUFFIXES = (".json", ".jsonl", ".txt")


def _is_data(key: str) -> bool:
    name = key.rsplit("/", 1)[-1]
    hidden = any(part.startswith(("_", ".")) for part in key.split("/"))
    return not hidden and name.endswith(DATA_SUFFIXES)


def list_objects(root: str, prefix: str) -> list[dict]:
    """Data files under root/prefix as {"key", "last_modified" (UTC, seconds), "size"}."""
    u = urlparse(root)
    out = []
    if u.scheme in ("s3", "s3a"):
        from .runtime.lake_s3 import list_objects as s3_list

        base = u.path.strip("/")
        full = f"{base}/{prefix}".strip("/") if base else prefix
        out = [o for o in s3_list(full, bucket=u.netloc)]
    else:
        base = Path(u.path)
        for p in (base / prefix).rglob("*"):
            if p.is_file():
                st = p.stat()
                ts = datetime.fromtimestamp(int(st.st_mtime), tz=timezone.utc)
                out.append({"key": str(p.relative_to(base)), "size": st.st_size,
                            "last_modified": ts.strftime("%Y-%m-%dT%H:%M:%S")})
    return [o for o in out if _is_data(o["key"])]


def uri(root: str, key: str) -> str:
    return f"{root.rstrip('/')}/{key}"


def read_json(root: str, key: str) -> dict:
    u = urlparse(root)
    if u.scheme in ("s3", "s3a"):
        from .runtime.lake_s3 import client

        try:
            body = client().get_object(Bucket=u.netloc, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001 - NoSuchKey => empty state
            return {}
        return json.loads(body)
    p = Path(u.path) / key
    return json.loads(p.read_text()) if p.exists() else {}


def write_json(root: str, key: str, obj: dict) -> None:
    body = json.dumps(obj, indent=2, sort_keys=True)
    u = urlparse(root)
    if u.scheme in ("s3", "s3a"):
        from .runtime.lake_s3 import put_text

        put_text(key, body, bucket=u.netloc)
        return
    p = Path(u.path) / key
    os.makedirs(p.parent, exist_ok=True)
    p.write_text(body)
