# Postmortem - <incident title>

> Blameless. Max one page. Write it so a recruiter / hiring manager can read it in 2 minutes.
> Every incident in this lab ends with one of these - they become your STAR stories.

| Field | Value |
|---|---|
| Date / duration | 2026-MM-DD HH:MM-HH:MM BRT (X h Y min) |
| Severity | SEV-1 / 2 / 3 (data wrong? data late? cost?) |
| Detected by | alert / DQ check / user report (who, how long after start?) |
| Owner | you |

## 1. Summary (2-3 sentences)
What broke, who was affected, how it was fixed.

## 2. Impact
- Data: rows wrong / missing / duplicated, tables & dashboards affected, time window.
- Consumers: teams / products / decisions affected.
- Cost: compute, S3 requests, engineering hours.

## 3. Timeline (BRT)
| Time | Event |
|---|---|
| 05:12 | deploy X / first bad run |
| 06:40 | alert fired / user reported |
| 06:55 | root cause identified (evidence: ...) |
| 07:30 | fix deployed, backfill started |
| 08:10 | validated, incident closed |

## 4. Detect -> Diagnose
- Signal that fired (or should have): ...
- Evidence (command + output, Spark UI screenshot, log line): ...
- Root cause (one sentence, technical): ...
- Contributing factors (why it was possible): ...

## 5. Fix -> Validate
- Immediate mitigation (stop the bleeding): ...
- Permanent fix (code/config + trade-off chosen): ...
- Data repair (backfill / dedupe / replay) and how idempotency made it safe: ...
- Validation (query/check that proves it is fixed): ...

## 6. Prevent (action items)
| Action | Type (test / alert / process / design) | Owner | Due |
|---|---|---|---|
| Guardrail test `tests/...::test_NN_...` | test | | |
| DQ check in DAG | alert | | |

## 7. Communicate
- Stakeholder message sent (who, when, channel):
  > "Between 05:12 and 08:10 BRT the jobs dashboard showed duplicated postings (~18% inflation)
  > due to a consumer restart replaying data into a non-idempotent table. Fixed and backfilled;
  > numbers are correct since 08:10. We added a uniqueness check that blocks this class of issue."

## 8. What went well / what was lucky
-
