# Roadmap: why these incidents, the practice log, and what to add next

A notebook-style companion to the [README](../README.md). The README says *how* to run each incident;
this page says *why* the lab covers what it covers, keeps track of practice, and lists the gaps.

## 1. Why these tools: what the postings ask for

The lab is built over job-posting data from the Jobs Index pipeline, and its scope follows that
data. Share of data engineer postings whose description mentions each skill (matcher export of
2026-11-27, titles containing "data engineer", n = 3,300, **not deduplicated**, simple word matches):

| Skill | Share | Covered here |
| --- | --- | --- |
| Databricks | 36% | no (Spark only) |
| Snowflake | 28% | **no** |
| Airflow | 28% | yes, incidents 06–09 |
| Kafka | 19% | yes, incidents 01–05 |
| LLM / GenAI | 16.5% | no (see job-market-lab) |
| Vector DB / embeddings | 7% | no |
| RAG | 6% | no |

Reading: Kafka and Airflow are covered and come first in practice. Databricks and Snowflake are the
biggest gaps (section 4).

## 2. The method for every incident

**detect → diagnose → fix → validate → prevent → communicate**

1. `make break-NN`, then read the symptoms only, not the hints.
2. Diagnose with the real tool (Kafka CLIs, Airflow UI, Spark UI, SQL) and write down the evidence (offsets, row counts, task logs).
3. Fix it on a branch *before* opening `solution/SOLUTION.md`.
4. Run the guardrail test: `make test`.
5. Write the postmortem from [postmortem_template.md](postmortem_template.md).
6. Say the STAR answer from [interview_map.md](interview_map.md) aloud in 90 s, in English and in Portuguese.

An incident counts as done only when all six steps are done.

## 3. Practice log

Fill one row per incident as it is done. Planned first: **01, 02, 03 (Kafka) and 07 (Airflow)**,
then the README's two-week order.

| # | Incident | Date | Diagnosed without hints? | Postmortem | STAR said aloud | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| 01 | Kafka duplicate delivery | | | | | |
| 02 | Kafka lag + rebalance storm | | | | | |
| 03 | Kafka poison pill | | | | | |
| 07 | Airflow non-idempotent rerun | | | | | |
| 04 | Kafka schema drift | | | | | |
| 05 | Kafka partition skew | | | | | |
| 06 | Airflow catchup explosion | | | | | |
| 08 | Airflow pool starvation | | | | | |
| 09 | Airflow UTC vs BRT | | | | | |
| 10–14 | Glue / Spark | | | | | |
| 15–19 | Data modeling | | | | | |

## 4. Gaps and next modules

| Module | Idea | Why |
| --- | --- | --- |
| **Snowflake** | 3–4 incidents on a free trial account or a local SQL stand-in: warehouse left running (cost), `COPY INTO` reloading files, clustering vs pruning, time travel to undo a bad `MERGE` | 28% of postings, nothing here yet |
| **Databricks** | Port incidents 07, 12 and 17 to Delta: `MERGE` idempotency, AQE/skew, SCD2 with Delta history | 36% of postings; the pipeline repo already runs dbt models on Databricks |
| Streaming to lakehouse | Kafka → Delta/Iceberg with exactly-once checkpoints | Links the Kafka and lake tracks |
| Verification | Run the Glue 4.0 image and incidents 06/08 in a live scheduler (marked "not executed" in the README) | Keep the verification table honest |

## 5. Related

- [remote-jobs-pipeline](https://github.com/pedrororo/remote-jobs-pipeline): where the job-posting data comes from.
- [job-market-lab](https://github.com/pedrororo/job-market-lab): the skill-demand numbers and the retrieval (RAG) work.
