# 12 - Spark data skew + executor OOM (the EMR gold job)

**Stack:** Spark 3.5 (EMR stand-in), AQE, broadcast joins, salting, Spark UI  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

The gold job (skills x salary per source) ran in 12 minutes for months. LinkedIn ingestion grew to
60% of postings; now the job sits at 199/200 tasks for an hour and dies with
`java.lang.OutOfMemoryError` (on EMR: `Container killed by YARN for exceeding memory limits`).
Adding nodes did not help.

## Symptoms

- Spark UI (http://localhost:4040) -> Stages: one task with 50x the shuffle read and duration of the median.
- Executor/driver OOM or heavy GC; the job fails or crawls.
- Doubling the cluster changes nothing (one task is the bottleneck).

## Break it

```bash
make up-kafka && make break-12 && make produce N=3000   # 60% linkedin
make spark-stream && make glue-silver
make spark-gold AMPLIFY=100   # reference run: OutOfMemoryError in ~35 s (1 GB driver)
make reset-12 && make spark-gold AMPLIFY=100   # same data, completes in ~40 s
# open http://localhost:4040 while it runs
```

`make reset-12` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Stage detail -> Summary metrics: compare max vs median shuffle read size.
</details>

<details><summary>Hint 2</summary>

Which key is the shuffle partitioned by? How many distinct values does it have?
</details>

<details><summary>Hint 3</summary>

Does the small side of the join need to be shuffled at all?
</details>

<details><summary>Hint 4</summary>

`collect_list` per hot key builds one giant row in one task's memory.
</details>

## Guardrail

`tests/test_lake.py::test_12_*`: skew detection (max/median > factor, the AQE rule), salt-bucket planning, an OOM-risk estimate (partition bytes vs execution memory per task) and shuffle-partition sizing.

Run without Docker: `make test` (or `pytest -k test_12`).

## Interview questions this prepares you for

- How do you identify and fix data skew in Spark?
- Explain AQE: coalescing partitions, skew-join handling, dynamic join switching.
- Broadcast join: when, and what's the threshold?
- Executor memory layout (`spark.memory.fraction`, overhead) and why YARN kills containers.

See [`docs/interview_map.md`](../../docs/interview_map.md#12) for the STAR skeleton.
