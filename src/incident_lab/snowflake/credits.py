"""Incident 22: warehouse cost spike - a runaway query on a warehouse that never suspends.

How Snowflake bills compute (virtual warehouses, standard clusters):

* credits per hour by size: XS 1, S 2, M 4, L 8, XL 16, 2XL 32, 3XL 64, 4XL 128;
* billed per second while the warehouse is *running*, with a 60-second minimum every time it
  resumes - idle-but-running time costs the same as busy time;
* ``AUTO_SUSPEND = <seconds>`` stops it after that much idle time; ``AUTO_SUSPEND = NULL`` (or 0)
  means never.  ``STATEMENT_TIMEOUT_IN_SECONDS`` defaults to 172800 (two days).

This module estimates credits from a ``QUERY_HISTORY`` export (``ACCOUNT_USAGE.QUERY_HISTORY``
columns, see ``warehouse/query_history_sample.csv``): it rebuilds each warehouse's running
sessions from the query intervals and the auto-suspend setting.  Real bills come from
``ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY``; this is the "explain the bill" model.

``python -m incident_lab.snowflake.credits [--csv FILE] [--price 3.0]``  (honours ``make break-22``)
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path

from .. import flags

CREDITS_PER_HOUR = {"X-Small": 1, "Small": 2, "Medium": 4, "Large": 8, "X-Large": 16,
                    "2X-Large": 32, "3X-Large": 64, "4X-Large": 128}
MIN_BILLED_SECONDS = 60
DEFAULT_STATEMENT_TIMEOUT = 172_800
SAMPLE_CSV = Path(__file__).resolve().parents[3] / "warehouse" / "query_history_sample.csv"


@dataclass(frozen=True)
class WarehouseConfig:
    size: str
    auto_suspend: int | None  # seconds; None = never suspends
    statement_timeout: int = DEFAULT_STATEMENT_TIMEOUT


# the account as it was during the incident, and after the fix
BROKEN = {
    "TRANSFORM_WH": WarehouseConfig("Medium", 60),
    "BI_WH": WarehouseConfig("Small", 300),
    "ADHOC_WH": WarehouseConfig("Large", None),  # someone ran ALTER ... SET AUTO_SUSPEND = NULL
}
FIXED = {
    "TRANSFORM_WH": WarehouseConfig("Medium", 60, statement_timeout=3600),
    "BI_WH": WarehouseConfig("Small", 300, statement_timeout=600),
    "ADHOC_WH": WarehouseConfig("Large", 60, statement_timeout=3600),
}


@dataclass(frozen=True)
class Query:
    query_id: str
    warehouse: str
    user: str
    start: datetime
    end: datetime
    status: str
    partitions_scanned: int
    partitions_total: int
    text: str

    @property
    def seconds(self) -> float:
        return (self.end - self.start).total_seconds()


def read_query_history(path: str | Path = SAMPLE_CSV) -> list[Query]:
    with open(path, newline="", encoding="utf-8") as fh:
        return [Query(r["QUERY_ID"], r["WAREHOUSE_NAME"], r["USER_NAME"],
                      datetime.fromisoformat(r["START_TIME"]), datetime.fromisoformat(r["END_TIME"]),
                      r["EXECUTION_STATUS"], int(r["PARTITIONS_SCANNED"]), int(r["PARTITIONS_TOTAL"]),
                      r["QUERY_TEXT"]) for r in csv.DictReader(fh)]


def apply_timeout(queries: list[Query], configs: dict[str, WarehouseConfig]) -> list[Query]:
    """What ``STATEMENT_TIMEOUT_IN_SECONDS`` would have done: cancel at the limit."""
    out = []
    for q in queries:
        limit = configs[q.warehouse].statement_timeout
        if q.seconds > limit:
            q = replace(q, end=q.start + timedelta(seconds=limit), status="FAILED_WITH_ERROR")
        out.append(q)
    return out


def sessions(queries: list[Query], auto_suspend: int | None,
             window_end: datetime) -> list[tuple[datetime, datetime]]:
    """Running intervals of one warehouse: resume at a query start, suspend after idle time."""
    out: list[tuple[datetime, datetime]] = []
    cur_start = cur_end = None
    for q in sorted(queries, key=lambda q: q.start):
        if cur_start is None:
            cur_start, cur_end = q.start, q.end
        elif auto_suspend is None or q.start <= cur_end + timedelta(seconds=auto_suspend):
            cur_end = max(cur_end, q.end)
        else:
            out.append((cur_start, cur_end + timedelta(seconds=auto_suspend)))
            cur_start, cur_end = q.start, q.end
    if cur_start is not None:
        stop = window_end if auto_suspend is None else min(window_end,
                                                           cur_end + timedelta(seconds=auto_suspend))
        out.append((cur_start, max(stop, cur_end)))
    return out


def billed_seconds(intervals: list[tuple[datetime, datetime]]) -> float:
    return sum(max(MIN_BILLED_SECONDS, (b - a).total_seconds()) for a, b in intervals)


def estimate(queries: list[Query], configs: dict[str, WarehouseConfig],
             window_end: datetime) -> dict[str, dict]:
    """Per warehouse: busy hours, billed hours, idle share, credits."""
    queries = apply_timeout(queries, configs)
    report = {}
    for wh, cfg in sorted(configs.items()):
        qs = [q for q in queries if q.warehouse == wh]
        billed = billed_seconds(sessions(qs, cfg.auto_suspend, window_end)) if qs else 0.0
        busy = billed_seconds(sessions(qs, 0, window_end)) if qs else 0.0
        report[wh] = {"size": cfg.size, "queries": len(qs), "busy_h": busy / 3600, "billed_h": billed / 3600,
                      "idle_share": 0.0 if not billed else max(0.0, 1 - busy / billed),
                      "credits": billed / 3600 * CREDITS_PER_HOUR[cfg.size]}
    return report


def runaway_queries(queries: list[Query], max_seconds: int = 3600) -> list[Query]:
    return sorted((q for q in queries if q.seconds > max_seconds), key=lambda q: -q.seconds)


def full_scans(queries: list[Query], min_partitions: int = 1000, max_ratio: float = 0.5) -> list[Query]:
    """Queries that pruned almost nothing on a big table: clustering-key candidates."""
    return [q for q in queries if q.partitions_total >= min_partitions
            and q.partitions_scanned / q.partitions_total > max_ratio]


def resource_monitor_actions(credits_used: float, quota: float) -> list[str]:
    """``CREATE RESOURCE MONITOR ... TRIGGERS ON 75 PERCENT DO NOTIFY ON 100 PERCENT DO SUSPEND
    ON 110 PERCENT DO SUSPEND_IMMEDIATE``."""
    pct = 100 * credits_used / quota
    return [a for t, a in ((75, "NOTIFY"), (100, "SUSPEND"), (110, "SUSPEND_IMMEDIATE")) if pct >= t]


def config_problems(configs: dict[str, WarehouseConfig], max_auto_suspend: int = 600,
                    max_timeout: int = 4 * 3600) -> list[str]:
    """The guardrail: lint the warehouse DDL / Terraform before it is applied."""
    out = []
    for wh, c in sorted(configs.items()):
        if c.auto_suspend is None or c.auto_suspend == 0:
            out.append(f"{wh}: AUTO_SUSPEND disabled")
        elif c.auto_suspend > max_auto_suspend:
            out.append(f"{wh}: AUTO_SUSPEND {c.auto_suspend}s > {max_auto_suspend}s")
        if c.statement_timeout > max_timeout:
            out.append(f"{wh}: STATEMENT_TIMEOUT_IN_SECONDS {c.statement_timeout} > {max_timeout}")
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="incident_lab.snowflake.credits")
    ap.add_argument("--csv", default=str(SAMPLE_CSV))
    ap.add_argument("--price", type=float, default=3.0, help="USD per credit (illustrative)")
    ap.add_argument("--quota", type=float, default=60.0, help="daily resource-monitor quota, credits")
    a = ap.parse_args(argv)
    configs = BROKEN if flags.is_broken("22") else FIXED
    queries = read_query_history(a.csv)
    window_end = max(q.end for q in queries).replace(hour=0, minute=0, second=0) + timedelta(days=1)
    rep = estimate(queries, configs, window_end)
    print(f"{'warehouse':13} {'size':7} {'queries':>7} {'busy h':>7} {'billed h':>8} {'idle':>5} "
          f"{'credits':>8} {'USD':>8}")
    for wh, r in rep.items():
        print(f"{wh:13} {r['size']:7} {r['queries']:>7} {r['busy_h']:>7.2f} {r['billed_h']:>8.2f} "
              f"{r['idle_share']:>5.0%} {r['credits']:>8.2f} {r['credits'] * a.price:>8.2f}")
    total = sum(r["credits"] for r in rep.values())
    print(f"TOTAL {total:.2f} credits = ${total * a.price:,.2f}  (quota {a.quota:.0f} credits/day)"
          + (f"  resource monitor -> {resource_monitor_actions(total, a.quota)}"
             if resource_monitor_actions(total, a.quota) else ""))
    for q in runaway_queries(queries)[:3]:
        print(f"runaway: {q.query_id} {q.warehouse} {q.user} {q.seconds / 3600:.1f} h  {q.text[:60]}")
    for q in full_scans(queries)[:3]:
        print(f"full scan: {q.query_id} {q.partitions_scanned}/{q.partitions_total} partitions  "
              f"{q.text[:50]}")
    for p in config_problems(configs):
        print("config:", p)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
