"""Lab CLI: ``python -m incident_lab.cli {list,break,reset,status,gen}``.  Stdlib only."""

from __future__ import annotations

import argparse
import sys

from . import flags
from .generator import generate_jobs, write_jsonl

# id: (slug, component, how to trigger after the flag is set)
INCIDENTS: dict[str, tuple[str, str, str]] = {
    "01": ("kafka-duplicate-delivery", "kafka", "make produce && make consume-crash && make consume"),
    "02": ("kafka-lag-rebalance-storm", "kafka", "make produce N=3000 && make consume  # watch make lag"),
    "03": ("kafka-poison-pill", "kafka", "make produce && make consume"),
    "04": ("kafka-schema-drift", "kafka", "make produce && make consume"),
    "05": ("kafka-partition-skew-ordering", "kafka", "make produce && make partitions"),
    "06": ("airflow-catchup-backfill-explosion", "airflow", "unpause jobs_daily_ingest in the UI"),
    "07": ("airflow-non-idempotent-rerun", "airflow", "trigger + Clear jobs_daily_ingest.load"),
    "08": ("airflow-sensor-pool-starvation", "airflow", "make airflow-pool && trigger both DAGs"),
    "09": ("airflow-timezone-brt", "airflow", "inspect next run of jobs_brt_report"),
    "10": ("glue-bookmark-reprocessing", "glue", "make glue-silver (twice) && make silver-count"),
    "11": ("glue-small-files", "glue", "make glue-silver && make lake-files"),
    "12": ("spark-skew-oom", "spark", "make spark-gold  # open http://localhost:4040"),
    "13": ("spark-wrong-partitioning", "spark", "make spark-gold && make lake-files"),
    "14": ("glue-vs-emr-cost-runaway", "cost", "make cost-report"),
    "15": ("model-fanout-double-count", "modeling", "make model-report"),
    "16": ("model-missing-surrogate-keys", "modeling", "make model-report"),
    "17": ("model-scd2-overlap-gaps", "modeling", "make model-report"),
    "18": ("model-obt-grain-mix", "modeling", "make model-report"),
    "19": ("model-normalization-skills", "modeling", "make model-report"),
    "20": ("snowflake-merge-stream-duplicates", "warehouse", "make sf-report  # or make sf-duckdb"),
    "21": ("snowflake-variant-schema-drift", "warehouse", "make sf-report"),
    "22": ("snowflake-warehouse-cost-spike", "warehouse", "make sf-cost"),
    "23": ("snowflake-late-data-watermark", "warehouse", "make sf-report"),
    "24": ("snowflake-time-travel-governance", "warehouse", "make sf-report"),
}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="incident_lab")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    sub.add_parser("status")
    b = sub.add_parser("break")
    b.add_argument("incident")
    r = sub.add_parser("reset")
    r.add_argument("incident", nargs="?", default="all")
    g = sub.add_parser("gen")
    g.add_argument("--n", type=int, default=1000)
    g.add_argument("--seed", type=int, default=42)
    g.add_argument("--out", default="data/jobs.jsonl")
    g.add_argument("--hot-source", default=None)
    g.add_argument("--hot-share", type=float, default=0.0)
    a = ap.parse_args(argv)

    if a.cmd == "list":
        for k, (slug, comp, _) in INCIDENTS.items():
            print(f"{k}  {comp:9} {slug}")
    elif a.cmd == "status":
        broken = flags.load()
        print("broken:", ", ".join(sorted(broken)) or "none")
    elif a.cmd == "break":
        inc = a.incident.zfill(2)
        if inc not in INCIDENTS:
            print(f"unknown incident {inc}", file=sys.stderr)
            return 2
        flags.set_broken(inc, True)
        slug, _, how = INCIDENTS[inc]
        print(f"[break] {inc} {slug} is ON.  Trigger it with:\n    {how}")
        print(f"Then read incidents/{inc}-{slug}/README.md (symptoms + hints).")
    elif a.cmd == "reset":
        if a.incident == "all":
            flags.save({})
        else:
            flags.set_broken(a.incident.zfill(2), False)
        print("[reset] flags:", flags.load())
    elif a.cmd == "gen":
        jobs = generate_jobs(a.n, a.seed, hot_source=a.hot_source, hot_share=a.hot_share)
        print(f"wrote {write_jsonl(jobs, a.out)} postings to {a.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
