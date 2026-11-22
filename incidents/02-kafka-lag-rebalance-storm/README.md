# 02 - Consumer lag and a rebalance storm

**Stack:** Kafka consumer group, `max.poll.interval.ms`, `session.timeout.ms`  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

An "enrichment" call (company lookup) was added inside the consumer loop. Since then lag on
`job-postings-raw` grows all day, logs are full of `REVOKED (rebalance)` and the same partitions
are processed again and again. Scaling to more consumers made it worse.

## Symptoms

- `make lag`: LAG grows on every partition; CONSUMER-ID changes between calls.
- Consumer logs: `Application maximum poll interval (7000ms) exceeded`, repeated `assigned`/`REVOKED`.
- Commits fail with `REBALANCE_IN_PROGRESS` / unknown member id; rows are re-processed.

## Break it

```bash
make up-kafka
make break-02
make produce N=3000
make consume &          # in another terminal: watch make lag
make lag
```

`make reset-02` applies the reference fix (turns the switch off). Try to diagnose with the real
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

How long does one `consume(num_messages=500)` batch take if each record sleeps 50 ms?
</details>

<details><summary>Hint 2</summary>

Compare that with `max.poll.interval.ms`. What does the group coordinator do when it is exceeded?
</details>

<details><summary>Hint 3</summary>

Why does adding consumers not help (and what is the max useful number of consumers for 6 partitions)?
</details>

<details><summary>Hint 4</summary>

`src/incident_lab/lag.py::poll_budget` - compute the headroom.
</details>

## Guardrail

`tests/test_streaming.py::test_02_*`: a poll-budget check (batch time vs `max.poll.interval.ms` with 2x headroom) and drain-time math (`time_to_drain` returns None when consume rate < produce rate).

Run without Docker: `make test` (or `pytest -k test_02`).

## Interview questions this prepares you for

- What is consumer lag, how do you monitor it, what is a healthy alert?
- What triggers a rebalance? Difference between `session.timeout.ms` and `max.poll.interval.ms`?
- Eager vs cooperative-sticky rebalancing; static membership (`group.instance.id`).
- How do you scale a consumer group? What caps parallelism?

See [`docs/interview_map.md`](../../docs/interview_map.md#02) for the STAR skeleton.
