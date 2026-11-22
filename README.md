# de-incident-lab - break it on purpose

A local, free, laptop-sized lab for data-engineering interviews (Kafka, Airflow, AWS Glue, AWS EMR,
data modeling). Each exercise **injects a realistic production incident** into a small but real
pipeline over job-posting data; you diagnose it with the real tooling, fix it, and add the
guardrail test that would have caught it. Every incident ends with the senior loop:

**detect -> diagnose -> fix -> validate -> prevent -> communicate** (a short
[postmortem](docs/postmortem_template.md)), and maps to the interview questions it prepares you for
([interview map](docs/interview_map.md)).

Why: "I know Kafka/Glue/EMR" is cheap. "Here is the duplicate-delivery incident I reproduced, the
offsets that prove it, the idempotent sink that fixed it and the test that guards it" is a senior answer.

## Architecture

The pipeline is the one agreed in the design discussion: Kafka -> Spark Structured Streaming (EMR)
-> bronze -> Airflow daily: Glue crawler/catalog -> Glue ETL -> silver -> EMR Spark -> gold -> DQ ->
Athena/DuckDB. Local by default; [`aws/`](aws/README.md) runs the same DAG against real Glue + EMR Serverless.

```mermaid
flowchart LR
    subgraph kafka_p["profile: kafka"]
        P["producer.py<br/>job events, key=source"] -->|job-postings-raw<br/>6 partitions| K[("Kafka 3.8<br/>KRaft, 1 broker")]
        K --> C["consumer.py<br/>idempotent sink + DLQ"]
        K -.->|bad records| DLQ[("job-postings-raw.dlq")]
        C --> SQL[("SQLite serving<br/>table")]
    end
    K -->|"Structured Streaming<br/>availableNow + checkpoint"| SS["spark: stream_to_bronze.py<br/>(EMR stand-in)"]
    SS --> B[("S3 lake (SeaweedFS)<br/>bronze/ raw JSON")]
    subgraph af["profile: airflow - DAG jobs_lakehouse_daily"]
        CR["crawl_bronze<br/>(Glue crawler)"] --> G["glue: bronze_to_silver.py<br/>DynamicFrames, bookmarks"]
        G --> E["spark: gold_skills.py<br/>(EMR job)"]
        E --> DQ["data_quality<br/>grain / nulls / small files"]
        DQ --> Q["query<br/>(Athena -> DuckDB)"]
    end
    B --> G
    G --> S[("silver/ Parquet<br/>dt= partitions")]
    E --> GO[("gold/ skill_demand,<br/>postings_by_day")]
    S --> E
    GO --> Q
    PG[("Postgres<br/>lab.jobs_daily")] --- D2["DAG jobs_daily_ingest<br/>+ incident DAGs"]
```

| Real AWS | Local stand-in | Notes |
|---|---|---|
| MSK / Kafka | `apache/kafka:3.8.0` KRaft, single broker | real CLI tools: `kafka-consumer-groups.sh`, `kafka-get-offsets.sh` |
| S3 | SeaweedFS S3 gateway (`chrislusf/seaweedfs:3.80`) | MinIO community images are no longer pullable (checked while building this) |
| Glue job | `amazon/aws-glue-libs:glue_libs_4.0.0_image_01` | real awsglue libs; Catalog/crawlers/bookmark persistence **not** available, see [docs/glue_vs_emr.md](docs/glue_vs_emr.md) |
| EMR (Serverless) | `apache/spark:3.5.3-python3`, `local[2]` | EMR 7.x = Spark 3.5; concept map in [docs/glue_vs_emr.md](docs/glue_vs_emr.md) |
| MWAA | `apache/airflow:2.10.3` LocalExecutor + Postgres 16 | one container runs scheduler + webserver |
| Athena | DuckDB (`make query`) | same SQL over `read_parquet('s3://lake/...')` |

Data: a deterministic generator (`incident_lab.generator`) of postings shaped like the Jobs Index
(`job_id, company, title, location, workplace, posted_at, first_seen_at, last_seen_at, source,
salary` + `skills`). Fictional companies, no personal data, same seed = same bytes.

## Quick start

```bash
make dev && make test          # 100+ guardrail tests, no Docker, < 2 s
make list                      # the incident catalogue
make model-report cost-report  # incidents 14-19 need no containers at all

make up-kafka                  # kafka + s3 (~1.2 GB RAM)
make produce && make consume && make sink-count
make break-01                  # ...and follow incidents/01-*/README.md
make down                      # always; `make nuke` also deletes volumes/lake/state
```

Airflow: `make up-airflow`, open http://localhost:8080 (user/password `airflow`/`airflow`, local
only - see `.env.example`). Glue/Spark jobs run on demand: `make spark-stream`, `make glue-silver`,
`make spark-gold`. `make help` lists every target.

### Memory profiles (16 GB laptop: run one at a time)

| Profile / command | Services | Approx. RAM | Images to pull |
|---|---|---|---|
| `make test`, `make model-report`, `make cost-report` | none | ~50 MB | none |
| `make up-kafka` | kafka, s3 (+ app on demand) | ~1.2 GB | kafka 380 MB, seaweedfs 130 MB, app build 230 MB |
| `make up-airflow` | postgres, airflow, s3 | ~2.5 GB | airflow ~1.5 GB |
| `make up-lake` + `make glue-silver` | s3 + glue (on demand) | ~3.5 GB | glue **~5 GB** |
| `make up-lake` + `make spark-gold` | s3 + spark (on demand) | ~2.8 GB | spark ~1 GB (+ ~300 MB jars on first run) |
| `--profile full` | everything | 8-10 GB | all - not recommended |

`mem_limit` is set on every service so a runaway job cannot take the laptop down.

## Incident catalogue

| # | Incident | Component | Prepares you for |
|---|---|---|---|
| [01](incidents/01-kafka-duplicate-delivery/README.md) | Duplicate delivery: at-least-once + non-idempotent sink | Kafka | exactly-once vs at-least-once, dedup by posting id |
| [02](incidents/02-kafka-lag-rebalance-storm/README.md) | Consumer lag + rebalance storm | Kafka | lag monitoring, `max.poll.interval.ms`, scaling consumers |
| [03](incidents/03-kafka-poison-pill/README.md) | Poison pill crash-loop | Kafka | DLQ design, error handling, replay |
| [04](incidents/04-kafka-schema-drift/README.md) | Schema drift (type change + new field) | Kafka, Glue | schema evolution, compatibility, ResolveChoice |
| [05](incidents/05-kafka-partition-skew-ordering/README.md) | Partition-key skew + broken ordering | Kafka | choosing keys, hot partitions, murmur2 vs CRC32 |
| [06](incidents/06-airflow-catchup-backfill-explosion/README.md) | Catchup/backfill explosion | Airflow | catchup, data intervals, safe backfills |
| [07](incidents/07-airflow-non-idempotent-rerun/README.md) | Non-idempotent rerun duplicates | Airflow | idempotency, MERGE / partition overwrite |
| [08](incidents/08-airflow-sensor-pool-starvation/README.md) | Sensor deadlock / pool starvation | Airflow | poke vs reschedule vs deferrable, pools |
| [09](incidents/09-airflow-timezone-brt/README.md) | UTC vs BRT schedule | Airflow | timezones, business dates, DST history |
| [10](incidents/10-glue-bookmark-reprocessing/README.md) | Glue bookmark reprocessing / missed file | Glue | job bookmarks, incremental + idempotent ETL |
| [11](incidents/11-glue-small-files/README.md) | Small-files problem | Glue/Spark | file sizing, compaction, coalesce vs repartition |
| [12](incidents/12-spark-skew-oom/README.md) | Data skew + OOM | EMR/Spark | AQE, broadcast, salting, Spark UI, memory |
| [13](incidents/13-spark-wrong-partitioning/README.md) | partitionBy a timestamp | EMR/Spark, Catalog | partition design, pruning |
| [14](incidents/14-glue-vs-emr-cost-runaway/README.md) | "Everything on Glue" cost runaway | Glue + EMR | **why Glue AND EMR**, cost control |
| [15](incidents/15-model-fanout-double-count/README.md) | Fan-out join double-counting | Data modeling | grain, bridge tables, fan traps |
| [16](incidents/16-model-missing-surrogate-keys/README.md) | Natural-key collision across sources | Data modeling | surrogate vs natural keys |
| [17](incidents/17-model-scd2-overlap-gaps/README.md) | SCD2 overlaps and gaps | Data modeling | SCD types, as-of queries, MERGE |
| [18](incidents/18-model-obt-grain-mix/README.md) | OBT mixing grains | Data modeling | star schema vs OBT, snapshot facts |
| [19](incidents/19-model-normalization-skills/README.md) | Skills as a delimited string | Data modeling | normal forms, many-to-many |

Cross-cutting themes the user asked to emphasise and where they live: **exactly-once vs
at-least-once** (01, 03, Spark checkpoint in `stream_to_bronze.py`), **schema evolution** (04),
**backfills** (06, 07, 10), **why Glue AND EMR** (14 + [docs/glue_vs_emr.md](docs/glue_vs_emr.md)),
**ER modeling** (15-19 + [docs/data_model.md](docs/data_model.md)).

## How an incident works

1. `make break-NN` flips a switch in `lab_state/flags.json`; producer/consumer/DAGs/jobs read it and
   misbehave the way real code did. (`LAB_BREAK_NN=1` env works too.)
2. Read `incidents/NN-*/README.md`: scenario, symptoms, commands, hints (collapsed).
3. Diagnose with real tools (Kafka CLIs, Airflow UI, Spark UI, lake listings, SQL).
4. Write your fix on a branch; compare with `solution/SOLUTION.md`.
5. The guardrail lives in `tests/` and runs without Docker. `make reset-NN` restores the reference fix.
6. Fill the postmortem template; practise the STAR answer from `docs/interview_map.md`.

## Repository layout

```
src/incident_lab/        stdlib-only logic for every incident + guardrail (tested)
  runtime/               producer, consumer, S3 helper, DuckDB query (need containers)
  modeling/              surrogate keys, SCD2, grain, normalisation, ER loader
dags/                    jobs_lakehouse_daily (pipeline), jobs_daily_ingest, sensor/pool, BRT report
glue_jobs/               bronze_to_silver.py (Glue 4.0, DynamicFrames, emulated bookmarks)
spark_jobs/              stream_to_bronze.py, gold_skills.py (EMR stand-ins)
models/jobs_model.sql    ER model DDL
incidents/NN-*/          README + solution/SOLUTION.md per incident
tests/                   pytest guardrails (no Docker)
docs/                    postmortem template, interview map, data model, Glue vs EMR
aws/                     optional Terraform: S3 + Glue + EMR Serverless + budget alarm
```

## Verification status

Kept honest on purpose:

| What | Status |
|---|---|
| `pytest` (all pure-Python guardrails) | passes locally, no Docker |
| `ruff check .` | clean |
| `docker compose config` (+ dockerop override) | valid |
| Kafka profile end to end (produce, consume, crash/replay 01, rebalance storm 02, DLQ 03, drift 04, skew/ordering 05) | run on the author's laptop |
| Airflow DAG parsing | see commit history / README of each DAG |
| Glue job, Spark jobs, DockerOperator path, Terraform | written to spec, **not executed** here (image size / no AWS) |
