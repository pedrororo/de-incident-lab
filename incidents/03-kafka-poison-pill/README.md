# 03 - Poison-pill message crash-loops the consumer

**Stack:** Kafka consumer, dead-letter queue (`job-postings-raw.dlq`), Spark quarantine  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

A partner integration published a few malformed messages (bad encoding, truncated JSON,
a null tombstone). The consumer pod restarts every few seconds and nothing is being processed.
On-call restarted it 6 times "to fix it".

## Symptoms

- Consumer dies with `PoisonPill: undecodable message` at the same partition/offset every time.
- `make lag`: one partition's committed offset never moves; lag only grows.
- Restarting does not help (it re-reads the same offset).

## Break it

```bash
make up-kafka
make break-03
make produce            # injects 3 poison pills among valid events
make consume            # crashes; run it again - same offset
make lag
```

`make reset-03` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Why does the same offset come back after a restart? When was it last committed?
</details>

<details><summary>Hint 2</summary>

Can you find the bad message? `kafka-console-consumer.sh --partition P --offset O --max-messages 1`.
</details>

<details><summary>Hint 3</summary>

Is it 3 bad messages or is *everything* failing? The answer changes the fix (DLQ vs stop and page).
</details>

## Guardrail

`tests/test_streaming.py::test_03_*`: naive loop crash-loops forever at the bad offset; DLQ consumer processes the rest, records offset+error+payload; circuit breaker raises if the DLQ ratio > 5% (systemic failure).

Run without Docker: `make test` (or `pytest -k test_03`).

## Interview questions this prepares you for

- What is a poison pill and how do you handle it in Kafka?
- Design a dead-letter queue: what goes in it, who looks at it, how do you replay?
- Retry topics vs DLQ; when should a consumer stop instead of skipping?

See [`docs/interview_map.md`](../../docs/interview_map.md#03) for the STAR skeleton.
