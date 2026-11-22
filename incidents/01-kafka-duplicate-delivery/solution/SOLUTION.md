# 01 - Solution: Duplicate delivery (at-least-once without an idempotent sink)

## 1. Detect

Data-quality check `unique(job_id)` on the serving table fails; dashboard count jumps after a consumer restart.

## 2. Diagnose

Correlate the restart time with `kafka-consumer-groups.sh --describe`: committed offsets were
behind what had been written. The consumer commits *after* writing (correct for at-least-once), so
the uncommitted tail was replayed into an append-only table.

## 3. Fix

Make the sink idempotent: primary key on the posting id and an upsert that keeps the newest
version (`src/incident_lab/dedup.py::write_events(idempotent=True)`):

```sql
INSERT INTO job_postings (...) VALUES (...)
ON CONFLICT(job_id) DO UPDATE SET ... WHERE excluded.seq > job_postings.seq;
```

Alternatives: transactional outbox / storing offsets in the same DB transaction as the rows;
Kafka transactions for Kafka->Kafka; MERGE on Delta/Iceberg for lake sinks. Clean up existing
duplicates with a one-off `ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY seq DESC) = 1`.

## 4. Validate

`make reset-01 && make consume-crash && make consume && make sink-count` -> rows == distinct. pytest `test_01_*` green.

## 5. Prevent

Uniqueness test on every sink in CI and as a scheduled DQ check; chaos step (`consume-crash`) in the integration suite; code review checklist item: "what happens if we crash after write, before commit?"

## 6. Communicate (postmortem summary)

Impact: N duplicated postings for ~X minutes, inflated 'new jobs' KPI. Root cause: append-only sink + at-least-once replay. Fix: idempotent upsert + dedupe backfill. Action items: DQ uniqueness check, crash test in CI.
