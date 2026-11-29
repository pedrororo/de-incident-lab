# Postmortem - Warehouse cost spike on ADHOC_WH (incident 22, filled example)

> Example filled from the lab run (`make break-22 && make sf-cost`, mock `QUERY_HISTORY` of
> 2026-11-24, $3/credit illustrative). Times are the CSV's UTC times shown in BRT (UTC-3).
> Replace the numbers with your own run or a real export before using it as a story.

| Field | Value |
|---|---|
| Date / duration | 2026-11-24 08:30-21:00 BRT (12 h 30 min of billing on ADHOC_WH; 5 h 10 min runaway query) |
| Severity | SEV-3 (cost; no data wrong or late) |
| Detected by | finance, next morning, from the daily spend email (~13 h after start). No alert fired. |
| Owner | data platform on-call |

## 1. Summary
A join on the wrong key ran for 5 h 10 min on the Large ad hoc warehouse, which had auto-suspend
disabled, so it kept billing until midnight UTC. The day cost 114.6 credits (~$344) against a normal
~23.5 (~$70). We enabled auto-suspend, added statement timeouts and resource monitors, and put the
warehouse settings in code with a lint.

## 2. Impact
- Data: none. All pipelines and dashboards were correct and on time.
- Consumers: none directly; the ad hoc warehouse queued other analysts' queries during the runaway.
- Cost: +91 credits (~$273, 4.9x a normal day); ADHOC_WH alone 100 credits, 58% of its billed time idle.
  About 2 engineer-hours to diagnose and fix.

## 3. Timeline (BRT)
| Time | Event |
|---|---|
| (weeks before) | `ALTER WAREHOUSE ADHOC_WH SET AUTO_SUSPEND = NULL` to "keep the first query fast" |
| 08:30 | first ad hoc query resumes ADHOC_WH (Large, 8 credits/h) |
| 11:02 | `SELECT a.*, b.* FROM fct_job_snapshot a JOIN job_skill b ON a.company = b.skill_name` starts |
| 16:12 | analyst cancels it (5 h 10 min, 5,000/5,000 partitions scanned) |
| 16:12-21:00 | warehouse idle but running: 4.8 h billed for nothing |
| next day 09:10 | finance asks about the spend spike |
| 09:40 | root cause identified (evidence below); warehouse suspended, settings fixed |
| 10:30 | resource monitors live, lint merged, incident closed |

## 4. Detect -> Diagnose
- Signal that fired (or should have): nothing fired. A resource monitor at 75% of a 60-credit daily
  quota would have notified at ~45 credits (early afternoon) and suspended at 60.
- Evidence: `WAREHOUSE_METERING_HISTORY` -> ADHOC_WH 100 credits; `make sf-cost` -> `ADHOC_WH Large
  busy 5.22 h billed 12.50 h idle 58% credits 100.00`, `runaway: ... ANALYST_ANA 5.2 h`,
  `config: ADHOC_WH: AUTO_SUSPEND disabled`, `STATEMENT_TIMEOUT_IN_SECONDS 172800`.
- Root cause: a runaway query on a warehouse that never suspends and has the 2-day default timeout.
- Contributing factors: anyone with the warehouse's OWNERSHIP could change `AUTO_SUSPEND`; no
  resource monitor; Large size for ad hoc work; a dashboard query that prunes nothing (4,800/5,000).

## 5. Fix -> Validate
- Immediate mitigation: `SYSTEM$CANCEL_QUERY` (already cancelled), `ALTER WAREHOUSE ADHOC_WH SUSPEND`.
- Permanent fix: `AUTO_SUSPEND = 60`, `STATEMENT_TIMEOUT_IN_SECONDS = 3600` (600 on BI_WH), resource
  monitor with NOTIFY 75% / SUSPEND 100% / SUSPEND_IMMEDIATE 110%; ADHOC_WH down to Medium. Trade-off:
  a cold first query after a suspend (a few seconds, lost local cache) vs paying for idle hours.
- Data repair: none needed.
- Validation: `make reset-22 && make sf-cost` -> 23.48 credits, no config problems, monitor quiet;
  `SHOW WAREHOUSES` shows `auto_suspend = 60` everywhere.

## 6. Prevent (action items)
| Action | Type (test / alert / process / design) | Owner | Due |
|---|---|---|---|
| Guardrail test `tests/test_warehouse.py::test_22_config_lint_blocks_never_suspending_warehouse` | test | platform | done |
| Resource monitor on every warehouse, alerts to the data-platform channel | alert | platform | done |
| Warehouses and grants in Terraform; only the platform role may `ALTER WAREHOUSE` | design | platform | +1 week |
| Rewrite dashboard filter to `posted_date`; evaluate `CLUSTER BY (posted_date)` | design | analytics eng | +2 weeks |
| Weekly "top 10 queries by credits" review | process | platform | recurring |

## 7. Communicate
- Stakeholder message sent (finance + analytics leads, the morning after, #data-platform):
  > "Yesterday's Snowflake spend was ~$344 instead of the usual ~$70. A long-running ad hoc query ran on
  > a warehouse whose auto-suspend had been switched off, so it kept billing after the query ended. No
  > data was affected. The warehouse now suspends after 60 s, queries stop after 1 h, and every
  > warehouse has a spending cap that alerts at 75% and suspends at 100%."

## 8. What went well / what was lucky
- Lucky: it happened on a Large, not a 2X-Large, and finance looked the next day, not at month end.
- Went well: `QUERY_HISTORY` + the cost model explained the bill line by line in under 30 minutes.
