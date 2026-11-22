# 01 - Duplicate delivery (at-least-once without an idempotent sink)

**Stack:** Kafka + Python consumer (SQLite serving table); Spark streaming variant  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

The serving table behind the "jobs this week" page is fed by a consumer of
`job-postings-raw`. After a deploy restarted the consumer mid-batch, the product team reports
that some postings appear twice and "new jobs today" jumped 18%. Nobody changed the producer.

## Symptoms

- `make sink-count`: `serving_append.db (1500, 500)` - ~1000 events delivered, 1500 rows written (the replayed tail), 500 postings.
- Consumer log shows a crash, then a restart that re-reads offsets it had already written.
- Kafka itself is fine: producer has `enable.idempotence=true`, no broker-side duplicates.

## Break it

```bash
make up-kafka
make break-01
make produce N=500
make consume-crash      # writes 300+ rows, dies BEFORE committing offsets
make consume            # restarts from the last committed offset -> replays
make sink-count         # serving_append.db: rows > distinct job_id
```

`make reset-01` applies the reference fix (turns the switch off). Try to diagnose with the real
tooling *before* opening the hints, and write your own fix on a branch before reading
[`solution/SOLUTION.md`](solution/SOLUTION.md).

## Your tasks

1. **Detect** - which signal/alert would have told you? Write it down.
2. **Diagnose** - prove the root cause with tooling output (paste it into your postmortem).
3. **Fix** - change the code/config; explain the trade-off you chose.
4. **Validate** - show the symptom is gone (same commands as above).
5. **Prevent** - make the guardrail test below fail on the broken behaviour and pass on yours.
6. **Communicate** - fill [`docs/postmortem_template.md`](../../docs/postmortem_template.md) in <= 15 lines.

## Hints

<details><summary>Hint 1</summary>

Where exactly is the offset committed relative to the sink write? What does a crash between the two mean?
</details>

<details><summary>Hint 2</summary>

`make lag` before and after the crash: which offsets were committed?
</details>

<details><summary>Hint 3</summary>

Exactly-once in Kafka (transactions, `isolation.level=read_committed`) covers Kafka->Kafka. Your sink is SQLite. What must the sink do?
</details>

<details><summary>Hint 4</summary>

Two events for the same posting (`seq` 1 and 2) may also arrive out of order on replay. Which one should win?
</details>

## Guardrail

`tests/test_streaming.py::test_01_*` simulates crash-before-commit, proves the append sink duplicates and the upsert sink (`ON CONFLICT(job_id) ... WHERE excluded.seq > seq`) is replay-safe.

Run without Docker: `make test` (or `pytest -k test_01`).

## Interview questions this prepares you for

- Explain at-most-once, at-least-once and exactly-once in Kafka. Which do you get by default?
- How do you achieve exactly-once end to end when the sink is a database / S3?
- What does `enable.idempotence` guarantee and what does it NOT guarantee?
- Spark Structured Streaming: why is the file sink exactly-once but `foreachBatch` is not?

See [`docs/interview_map.md`](../../docs/interview_map.md#01) for the STAR skeleton.
