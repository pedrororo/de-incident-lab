"""Incident 14: "why Glue AND EMR" - the cost/runtime runaway.

Glue bills per DPU-hour (1 DPU = 4 vCPU + 16 GB) with a 1-minute minimum (Glue 4.0); EMR
Serverless bills per vCPU-hour + GB-hour actually used; EMR on EC2 bills instances
(spot can cut 60-90%).  Rule of thumb used in this lab:

* Glue: catalog-centric, small/medium, bursty ETL; crawlers, bookmarks, zero cluster ops.
* EMR: heavy/long Spark, custom libs (NLP skill extraction), tuning control, spot fleets.

Prices are illustrative (us-east-1 list prices late 2024) - always check the pricing page.
"""

from __future__ import annotations

from dataclasses import dataclass

GLUE_DPU_HOUR = 0.44
EMR_SERVERLESS_VCPU_HOUR = 0.052624
EMR_SERVERLESS_GB_HOUR = 0.0057785


@dataclass
class JobProfile:
    name: str
    runtime_hours: float
    workers: int  # Glue G.1X workers (1 DPU each) or EMR executors
    vcpu_per_worker: int = 4
    gb_per_worker: int = 16
    runs_per_month: int = 30


def glue_monthly(p: JobProfile) -> float:
    minutes = max(p.runtime_hours * 60, 1.0)
    return p.workers * (minutes / 60) * GLUE_DPU_HOUR * p.runs_per_month


def emr_serverless_monthly(p: JobProfile, utilisation: float = 1.0) -> float:
    hours = p.runtime_hours * p.runs_per_month * utilisation
    vcpu = p.workers * p.vcpu_per_worker
    gb = p.workers * p.gb_per_worker
    return hours * (vcpu * EMR_SERVERLESS_VCPU_HOUR + gb * EMR_SERVERLESS_GB_HOUR)


def recommend_engine(p: JobProfile, needs_custom_libs: bool = False,
                     needs_catalog_bookmarks: bool = False) -> str:
    if needs_custom_libs or p.runtime_hours > 1.0:
        return "emr"
    if needs_catalog_bookmarks or p.runtime_hours <= 0.25:
        return "glue"
    return "glue" if glue_monthly(p) <= emr_serverless_monthly(p) * 1.2 else "emr"


def over_budget(monthly_cost: float, budget: float) -> bool:
    return monthly_cost > budget
