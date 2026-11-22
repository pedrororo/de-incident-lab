# 03 - Solution: Poison-pill message crash-loops the consumer

## 1. Detect

Lag alert on a single partition + crash-loop alert on the consumer deployment.

## 2. Diagnose

Read the failing offset from the logs; fetch exactly that record with the console consumer; confirm it is malformed and that neighbours are valid.

## 3. Fix

Per-message try/except around decode+handle; on failure produce the original bytes to
`job-postings-raw.dlq` with headers (error, source partition, offset), commit, continue
(`runtime/consumer.py`, `poison.py::consume_with_dlq`). Add a circuit breaker: if most of a batch fails
it is a deploy/schema problem - stop and page instead of silently DLQ-ing everything. In Spark the
equivalent is routing unparsable rows to `bronze/_quarantine` (`stream_to_bronze.py`).

## 4. Validate

`make reset-03 && make produce && make consume` completes; `make dlq` shows exactly 3 records with headers.

## 5. Prevent

Schema validation at the producer (contract tests), DLQ size alert, a documented replay procedure, the crash-loop test in CI.

## 6. Communicate (postmortem summary)

Impact: ingestion stopped for X min. Root cause: 3 malformed partner messages + consumer without per-message error handling. Fix: DLQ + circuit breaker. Follow-ups: producer-side validation, DLQ runbook.
