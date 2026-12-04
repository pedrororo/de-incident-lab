"""Reports for the incidents that need no containers (14-24).

``python -m incident_lab.reports cost``      -> Glue vs EMR monthly cost of the pipeline jobs
``python -m incident_lab.reports model``     -> the "dashboard numbers" of the jobs model
``python -m incident_lab.reports warehouse`` -> the Snowflake-style incidents 20-24

With a break flag set the report computes the numbers the *broken* way, exactly like the
dashboard in the incident story.  Your job is to notice they are wrong, prove it, fix it.
"""

from __future__ import annotations

import sys

from . import cost, flags
from .generator import generate_jobs
from .modeling import grain, keys, normalize, scd2, star
from .snowflake import credits, incremental, merge, timetravel, variant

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


def warehouse_report() -> None:
    from datetime import datetime, timedelta

    conn = merge.connect()
    merge.load_stream(conn, merge.stream_batch())
    (merge.merge_naive if flags.is_broken("20") else merge.merge_dedup)(conn)
    print("20 dim_posting rows:", conn.execute("SELECT COUNT(*) FROM dim_posting").fetchone()[0],
          "| distinct keys:", conn.execute("SELECT COUNT(DISTINCT job_key) FROM dim_posting").fetchone()[0],
          "| duplicate keys:", merge.duplicate_keys(conn))

    payloads = variant.sample_payloads()
    if flags.is_broken("21"):
        try:
            print("21 v_postings rows:", len(variant.build_view(payloads, strict=True)))
        except variant.CastError as e:
            print(f"21 SELECT * FROM v_postings -> ERROR: {e}")
    else:
        good, bad = variant.split_quarantine(payloads)
        new_keys = {k for r in good for k in r["unknown_keys"]}
        print(f"21 v_postings rows: {len(good)} | quarantined: {len(bad)}",
              "| alerts:", variant.drift_alert(len(payloads), len(bad), new_keys))

    qs = credits.read_query_history()
    cfg = credits.BROKEN if flags.is_broken("22") else credits.FIXED
    day_end = max(q.end for q in qs).replace(hour=0, minute=0, second=0) + timedelta(days=1)
    total = sum(r["credits"] for r in credits.estimate(qs, cfg, day_end).values())
    print(f"22 credits for 2026-11-24: {total:.1f} (quota 60) | config problems:",
          len(credits.config_problems(cfg)), "| details: make sf-cost")

    inc = incremental.connect()
    incremental.land(inc, incremental.sample_events())
    for run_at in incremental.hourly_runs():
        if flags.is_broken("23"):
            incremental.run_watermark(inc, run_at)
        else:
            incremental.run_lookback_merge(inc, run_at, lookback_min=180)
    print("23 missing per day:", incremental.reconcile(inc), "| duplicates:", incremental.duplicates(inc),
          f"| max lateness: {incremental.max_lateness_minutes(inc):.0f} min")

    t0 = datetime(2026, 11, 20, 9)
    tt = timetravel.VersionedTable(timetravel.sqlite3.connect(":memory:"), "fct_job_snapshot",
                                   timetravel.COLUMNS, retention_days=0 if flags.is_broken("24") else 7)
    tt.insert_rows(timetravel.sample_rows(), at=t0, statement_id="q-load")
    tt.dml("DELETE FROM fct_job_snapshot WHERE workplace = 'remote'", at=t0 + timedelta(hours=9),
           statement_id="q-oops")
    grants = timetravel.GRANTS_BROKEN if flags.is_broken("24") else timetravel.GRANTS_FIXED
    try:
        src = tt.before("q-oops", now=t0 + timedelta(days=3))
        tt.restore_missing(src, at=t0 + timedelta(days=3), statement_id="q-restore")
        restored = f"restored, {tt.count()} rows"
    except timetravel.TimeTravelUnavailable as e:
        restored = f"ERROR: {e}"
    print(f"24 after DELETE + 3 days: {restored} | ANALYST can DELETE:",
          timetravel.can("ANALYST", "DELETE", timetravel.TABLE, grants))


def main() -> None:
    reports = {"cost": cost_report, "model": model_report, "warehouse": warehouse_report}
    reports[sys.argv[1] if len(sys.argv) > 1 else "model"]()


if __name__ == "__main__":
    main()
