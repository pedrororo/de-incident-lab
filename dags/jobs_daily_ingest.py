"""Daily batch: postings first seen on {{ ds }} -> Postgres ``lab.jobs_daily``.

Break switches (make break-06 / break-07):
 06 copied from an old DAG: start_date 2025-01-01 + catchup=True -> ~690 runs at unpause.
 07 load uses plain INSERT -> a retry / Clear duplicates the partition.
"""

from __future__ import annotations

import pendulum
from airflow.decorators import dag, task

from incident_lab import flags
from incident_lab.generator import generate_jobs
from incident_lab.warehouse import ddl, load_append, load_idempotent, rows_for_ds

BROKEN_06 = flags.is_broken("06")


@dag(
    dag_id="jobs_daily_ingest",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC") if BROKEN_06
    else pendulum.datetime(2026, 10, 1, tz="UTC"),
    catchup=BROKEN_06,
    max_active_runs=16 if BROKEN_06 else 2,  # the fix also throttles explicit backfills
    default_args={"retries": 2, "retry_delay": pendulum.duration(seconds=20)},
    tags=["incident-06", "incident-07"],
)
def jobs_daily_ingest():
    @task
    def extract(ds: str | None = None) -> list[dict]:
        jobs = generate_jobs(5000, seed=42, start=pendulum.datetime(2026, 10, 1, tz="UTC"), days=60)
        return rows_for_ds(jobs, ds)

    @task
    def load(rows: list[dict], ds: str | None = None) -> int:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        conn = PostgresHook(postgres_conn_id="lab_pg").get_conn()
        conn.cursor().execute(ddl())
        conn.commit()
        loader = load_append if flags.is_broken("07") else load_idempotent
        loader(conn, rows, ds, paramstyle="format")
        from airflow.operators.python import get_current_context

        if flags.is_broken("07") and get_current_context()["ti"].try_number == 1:
            # the classic: the INSERT committed, then the task timed out -> Airflow retries
            raise TimeoutError("simulated timeout AFTER the insert committed")
        return len(rows)

    @task
    def check(expected: int, ds: str | None = None) -> None:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        got = PostgresHook(postgres_conn_id="lab_pg").get_first(
            "SELECT COUNT(*), COUNT(DISTINCT job_id) FROM jobs_daily WHERE ds = %s", parameters=(ds,))
        if got[0] != expected or got[0] != got[1]:
            raise ValueError(f"ds={ds}: rows={got[0]} distinct={got[1]} expected={expected}")

    check(load(extract()))


jobs_daily_ingest()
