# 05 - Partition-key skew and broken ordering

**Stack:** Kafka partitioner (murmur2 vs librdkafka CRC32), key = source  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

By design `job-postings-raw` is keyed by `source`, so all events of a source keep their order.
LinkedIn now produces 60% of the volume: one partition is hot and its consumer is always behind.
Someone "fixed" it by spraying records over all partitions (explicit random partition / null key).
Lag is gone - and now a posting's quick recruiter edit is sometimes consumed before its creation.

## Symptoms

- `make partitions`: with 6 sources on 6 partitions, murmur2 puts two sources on the same partition and leaves others EMPTY; linkedin's partition dominates.
- After the 'fix': consumer summary shows `ordering_violations` in the hundreds (608 in the reference run, 0 after the real fix).
- Postings flip back to an old state in the serving table when the sink is not version-aware.

## Break it

```bash
make up-kafka
make break-05           # hot linkedin source + "spray" partitioning
make produce N=2000
make partitions         # compare with: make reset-05 && make produce
make consume
```

`make reset-05` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Kafka only guarantees order *within a partition*. What determines the partition of a record?
</details>

<details><summary>Hint 2</summary>

What happens to parallelism if 60% of the data shares one key?
</details>

<details><summary>Hint 3</summary>

Is `source` the right key? What unit actually needs ordering?
</details>

<details><summary>Hint 4</summary>

Java producers use murmur2; confluent-kafka (librdkafka) defaults to CRC32 `consistent_random`. Why does that matter in a mixed fleet?
</details>

## Guardrail

`tests/test_streaming.py::test_05_*`: a Python port of Kafka's murmur2 verified against Kafka's own test vectors, a skew ratio check (max/mean > 2.5 fails), and an ordering-violation detector.

Run without Docker: `make test` (or `pytest -k test_05`).

## Interview questions this prepares you for

- How do you choose a partition key? What are the trade-offs between ordering and parallelism?
- How do you deal with a hot key in Kafka?
- Can you increase partitions on a keyed topic? What happens to ordering?

See [`docs/interview_map.md`](../../docs/interview_map.md#05) for the STAR skeleton.
