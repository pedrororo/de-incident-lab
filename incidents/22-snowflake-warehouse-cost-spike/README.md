# 22 - Warehouse cost spike: runaway query, no auto-suspend

**Stack:** virtual warehouses, credits, `AUTO_SUSPEND`, `STATEMENT_TIMEOUT_IN_SECONDS`, resource monitors, clustering (local: cost model over a mock `QUERY_HISTORY` CSV)  |  **Senior loop:** detect -> diagnose -> fix -> validate -> prevent -> communicate

## Scenario

Finance asks why yesterday cost almost 5x a normal day. An analyst ran a join on the wrong key on the
Large `ADHOC_WH` at 14:02; it ran for 5 h 10 min until they cancelled it. The warehouse had
`AUTO_SUSPEND = NULL` (someone disabled it "so the first dashboard query of the day is fast") and
kept billing until midnight. A dashboard query also scans 4,800 of 5,000 micro-partitions every 30 min.

## Symptoms

- `make break-22 && make sf-cost`: `ADHOC_WH ... billed 12.50 h, idle 58%, 100 credits`; total 114.6 credits vs a 60-credit quota.
- `runaway: ... ANALYST_ANA 5.2 h` and two `full scan` lines; `config: ADHOC_WH: AUTO_SUSPEND disabled`.
- With the fix: 23.5 credits, no config problems.

## Break it

```bash
make break-22 && make sf-cost
make reset-22 && make sf-cost
make sf-cost CSV=my_query_history.csv   # your own ACCOUNT_USAGE export (docs/snowflake_trial.md)
```

`make reset-22` applies the reference fix (turns the switch off). Try to diagnose with the real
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

Snowflake bills a warehouse while it is *running*, not while queries run. What keeps it running?
</details>

<details><summary>Hint 2</summary>

What is the default `STATEMENT_TIMEOUT_IN_SECONDS`? Who is allowed to change `AUTO_SUSPEND`?
</details>

<details><summary>Hint 3</summary>

`PARTITIONS_SCANNED / PARTITIONS_TOTAL` close to 1: what does that say about pruning, and is clustering or a query rewrite the cheaper fix?
</details>

## Guardrail

`tests/test_warehouse.py::test_22_*`: idle hours billed without auto-suspend; the fixed config is under quota and the resource monitor stays quiet; 60 s minimum and suspend/resume sessions; runaway and full-scan detection; a config lint that rejects `AUTO_SUSPEND` disabled or a two-day statement timeout.

Run without Docker: `make test` (or `pytest -k test_22`).

Real Snowflake syntax for this incident: [`warehouse/snowflake/`](../../warehouse/snowflake/) (optional trial run: [`docs/snowflake_trial.md`](../../docs/snowflake_trial.md)).

## Interview questions this prepares you for

- How does Snowflake bill compute and storage? How do you control cost?
- Scale up vs scale out (multi-cluster) - when do you use which?
- What are micro-partitions and clustering keys? When is clustering worth paying for?

See [`docs/interview_map.md`](../../docs/interview_map.md#22) for the STAR skeleton and a senior answer outline.
