"""Incident 09: "the 06:00 report" - UTC vs BRT.

The business wants the report at 06:00 São Paulo time, after the partner export lands at
05:00 BRT.  Broken: start_date in UTC -> cron "0 6 * * *" fires 03:00 BRT.
Fixed: timezone-aware start_date in America/Sao_Paulo (Airflow evaluates cron in the DAG tz).
"""

from __future__ import annotations

from datetime import time

import pendulum
from airflow.decorators import dag, task

from incident_lab import flags
from incident_lab.tz import BRT

TZ = "UTC" if flags.is_broken("09") else "America/Sao_Paulo"
SOURCE_READY_BRT = time(5, 0)


@dag(
    dag_id="jobs_brt_report",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ),
    catchup=False,
    tags=["incident-09"],
)
def jobs_brt_report():
    @task
    def build_report(data_interval_end=None, logical_date=None) -> str:
        fired_brt = pendulum.instance(data_interval_end).in_timezone(BRT.key)
        print(f"logical_date={logical_date} data_interval_end(UTC)={data_interval_end} "
              f"fired at {fired_brt.to_datetime_string()} BRT")
        if fired_brt.time() < SOURCE_READY_BRT:
            raise ValueError(f"fired at {fired_brt.time()} BRT, partner export lands at "
                             f"{SOURCE_READY_BRT} BRT: report would use yesterday's data")
        return fired_brt.date().isoformat()

    build_report()


jobs_brt_report()
