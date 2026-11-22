"""Athena stand-in: DuckDB over the local S3 lake.  ``python -m incident_lab.runtime.query FILE.sql``"""

from __future__ import annotations

import os
import sys
from urllib.parse import urlparse


def connect():
    import duckdb

    con = duckdb.connect()
    if os.path.isdir("/opt/duckdb_ext"):  # pre-installed in docker/app.Dockerfile
        con.execute("SET extension_directory='/opt/duckdb_ext'")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    endpoint = urlparse(os.environ.get("S3_ENDPOINT", "http://s3:9000"))
    con.execute(f"SET s3_endpoint='{endpoint.netloc}'")
    con.execute(f"SET s3_use_ssl={'true' if endpoint.scheme == 'https' else 'false'}")
    con.execute("SET s3_url_style='path'")
    con.execute(f"SET s3_access_key_id='{os.environ['AWS_ACCESS_KEY_ID']}'")
    con.execute(f"SET s3_secret_access_key='{os.environ['AWS_SECRET_ACCESS_KEY']}'")
    con.execute("SET s3_region='us-east-1'")
    return con


def main() -> None:
    path = sys.argv[1] if len(sys.argv) > 1 else "/lab/queries/gold_examples.sql"
    con = connect()
    for stmt in [s.strip() for s in open(path, encoding="utf-8").read().split(";") if s.strip()]:
        print(f"\n-- {stmt.splitlines()[0][:90]}")
        print(con.sql(stmt))


if __name__ == "__main__":
    main()
