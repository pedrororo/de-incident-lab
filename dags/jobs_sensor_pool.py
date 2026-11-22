"""Incident 08: sensor deadlock / pool starvation.

``partner_export`` writes 4 export markers; ``jobs_wait_exports`` waits for them with 4
sensors.  Both share ``lake_pool`` (3 slots: ``make airflow-pool``).  Trigger
``jobs_wait_exports`` first, then ``partner_export``:

* broken (poke): 3 sensors sit on all 3 slots, exports stay "scheduled" forever.
* fixed (reschedule): sensors release the slot between pokes; exports run; sensors succeed.
"""

from __future__ import annotations

import os
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.sensors.python import PythonSensor

from incident_lab import flags

EXPORT_DIR = Path(os.environ.get("LAB_STATE_DIR", "/opt/lab/lab_state")) / "exports"
PARTNERS = ["gupy", "greenhouse", "lever", "workday"]
COMMON = {"start_date": pendulum.datetime(2026, 11, 1, tz="UTC"), "schedule": None, "catchup": False}


@dag(dag_id="partner_export", tags=["incident-08"], **COMMON)
def partner_export():
    for partner in PARTNERS:
        @task(task_id=f"export_{partner}", pool="lake_pool")
        def export(p: str = partner, ds: str | None = None) -> None:
            EXPORT_DIR.mkdir(parents=True, exist_ok=True)
            (EXPORT_DIR / f"{p}_{ds}.done").write_text("ok")

        export()


@dag(dag_id="jobs_wait_exports", tags=["incident-08"], **COMMON)
def jobs_wait_exports():
    mode = "poke" if flags.is_broken("08") else "reschedule"
    for partner in PARTNERS:
        PythonSensor(
            task_id=f"wait_{partner}",
            python_callable=lambda p=partner, **_: any(EXPORT_DIR.glob(f"{p}_*.done")),
            pool="lake_pool",
            mode=mode,
            poke_interval=15,
            timeout=900,  # never leave the default (7 days)
            soft_fail=False,
        )


partner_export()
jobs_wait_exports()
