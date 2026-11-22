"""Reports for the incidents that need no containers (14-19).

``python -m incident_lab.reports cost``  -> Glue vs EMR monthly cost of the pipeline jobs
``python -m incident_lab.reports model`` -> the "dashboard numbers" of the jobs model

With a break flag set the report computes the numbers the *broken* way, exactly like the
dashboard in the incident story.  Your job is to notice they are wrong, prove it, fix it.
"""

from __future__ import annotations

import sys

from . import cost, flags
from .generator import generate_jobs
from .modeling import grain, keys, normalize, scd2, star

PIPELINE = [
    cost.JobProfile("glue_bronze_to_silver", runtime_hours=0.15, workers=2),
    cost.JobProfile("emr_gold_skills_salary", runtime_hours=2.5, workers=8),
    cost.JobProfile("emr_backfill_2y", runtime_hours=6, workers=32, runs_per_month=1),
]


def cost_report() -> None:
    all_glue = flags.is_broken("14")
    print(f"{'job':28} {'engine':7} {'glue $/mo':>10} {'emr-sls $/mo':>13}")
    total = 0.0
    for p in PIPELINE:
        g, e = cost.glue_monthly(p), cost.emr_serverless_monthly(p)
        engine = "glue" if all_glue else cost.recommend_engine(p, needs_custom_libs="gold" in p.name)
        total += g if engine == "glue" else e
        print(f"{p.name:28} {engine:7} {g:>10.2f} {e:>13.2f}")
    print(f"TOTAL ${total:,.2f}/month  (budget alarm at $300)"
          + ("  <-- OVER BUDGET" if cost.over_budget(total, 300) else ""))


def model_report() -> None:
    jobs = generate_jobs(400, seed=11)
    postings = [{"job_sk": keys.surrogate_key(j["source"], j["job_id"]), **j} for j in jobs]
    bridge = [{"job_sk": p["job_sk"], "skill": s} for p in postings for s in p["skills"]]

    joined = grain.join(postings, bridge, "job_sk")
    per_company = (grain.count_by(joined, "company") if flags.is_broken("15")
                   else grain.count_by(joined, "company", distinct="job_sk"))
    print("15 postings per company (top 3):",
          sorted(per_company.items(), key=lambda kv: -kv[1])[:3], "| total:", sum(per_company.values()),
          "| postings in dim:", len(postings))

    # 16: two ATSs reuse numeric ids
    clash = [dict(jobs[0], job_id="48213", source="gupy"), dict(jobs[1], job_id="48213", source="workday")]
    key = (lambda r: r["job_id"]) if flags.is_broken("16") else (
        lambda r: keys.surrogate_key(r["source"], r["job_id"]))
    print("16 distinct postings for 2 real ones:", len({key(r) for r in clash}))

    obs = [{"job_sk": "j1", "observed_at": f"2026-11-0{d}T{h:02}:00:00", "title": t, "location": "SP",
            "workplace": "remote", "salary": None}
           for d, h, t in ((1, 9, "Data Engineer"), (5, 15, "Senior Data Engineer"))]
    rows = scd2.build_scd2_buggy(obs) if flags.is_broken("17") else scd2.build_scd2(obs)
    print("17 as-of 2026-11-05T10:00 rows:", len(scd2.as_of(rows, "j1", "2026-11-05T10:00:00")),
          "| checks:", scd2.check_scd2(rows))

    obt = [{"job_sk": p["job_sk"], "company": p["company"], "seen_date": f"2026-11-0{d}"}
           for p in postings for d in range(1, 4)]
    open_jobs = (len(obt) if flags.is_broken("18")
                 else sum(grain.count_by(obt, "company", distinct="job_sk").values()))
    print("18 'open jobs this week' from OBT:", open_jobs, "| postings:", len(postings))

    raw = ["Python, SQL; spark", "PySpark/sql", "python", "AWS Glue,glue"]
    skills = (sorted({s.strip() for r in raw for s in r.split(",")}) if flags.is_broken("19")
              else sorted({s for r in raw for s in normalize.split_skills(r)}))
    print("19 distinct skills:", skills)

    conn = star.load(star.connect(), jobs)
    print("ER model FK violations:", star.fk_violations(conn))


def main() -> None:
    {"cost": cost_report, "model": model_report}[sys.argv[1] if len(sys.argv) > 1 else "model"]()


if __name__ == "__main__":
    main()
