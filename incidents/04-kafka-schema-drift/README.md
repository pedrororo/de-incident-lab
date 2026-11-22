# 04 - Schema drift: salary changes type, a new field appears

**Stack:** Producer schema v1 -> v2, consumer contract, Glue silver job, upcaster  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

The ingestion team shipped "structured salary": `salary` is now an object
`{min, max, currency, period}` and there is a new `seniority` field. They did not tell anyone.
The consumer with a strict v1 contract starts failing; downstream, the Glue job silently drops
salaries it cannot cast.

## Symptoms

- Consumer log: `DLQ p5@923: contract v1 violated: {'type_changes': ['salary:dict'], 'new_fields': ['seniority']}` (with #03 also broken it crash-loops instead).
- ~30% of events land in the DLQ (the v2 ones) - mixed versions on the same topic.
- In Glue, a naive `ResolveChoice(project:string)` would keep only the string salaries: NULL salary rate jumps.

## Break it

```bash
make up-kafka
make break-04
make produce            # 30% of events are schema_version=2
make consume            # strict v1 contract -> 30% to the DLQ
make dlq                # headers carry the contract error
# after fixing: the rejected events are already committed - replay them:
make replay GROUP=jobs-serving-sink   # reset offsets (group must be stopped), consume again
```

`make reset-04` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Which change is backward compatible (new optional field) and which is breaking (type change)?
</details>

<details><summary>Hint 2</summary>

Where is the schema version carried? Can a consumer handle both at once?
</details>

<details><summary>Hint 3</summary>

What would a Schema Registry with BACKWARD compatibility have done at produce time?
</details>

## Guardrail

`tests/test_streaming.py::test_04_*`: drift classifier (missing / type change / new field), adding an optional field is non-breaking, the upcaster maps v1 and v2 to the same canonical shape, unknown versions are rejected.

Run without Docker: `make test` (or `pytest -k test_04`).

## Interview questions this prepares you for

- How do you handle schema evolution in a streaming pipeline?
- Backward vs forward vs full compatibility (Schema Registry). Avro/Protobuf vs JSON?
- Glue: what is a choice type and how does ResolveChoice work? What do crawlers do on schema change?
- How do you evolve a Parquet/Delta/Iceberg table schema safely?

See [`docs/interview_map.md`](../../docs/interview_map.md#04) for the STAR skeleton.
