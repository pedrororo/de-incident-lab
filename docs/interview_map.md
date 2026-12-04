# Interview map: incident -> question -> STAR skeleton

How to use: after each incident, rewrite the skeleton in your own words with the *real numbers* from
your run (or from your production work - the 'bridge' line maps each one to Databricks/AWS experience).
Practise saying the one-liner in English and in Portuguese. Target: 90 seconds per story.

| # | Typical interview question | One-liner answer |
|---|---|---|
| [01](#01) | Explain at-most-once, at-least-once and exactly-once in Kafka. Which do you get by default? | Kafka gives at-least-once by default; exactly-once end to end is an idempotent or transactional sink. |
| [02](#02) | What is consumer lag, how do you monitor it, what is a healthy alert? | A rebalance storm is usually 'processing is slower than the poll interval', not 'Kafka is slow'. |
| [03](#03) | What is a poison pill and how do you handle it in Kafka? | DLQ for poison pills, stop-and-page for systemic failures. |
| [04](#04) | How do you handle schema evolution in a streaming pipeline? | Additive optional fields are backward compatible; type changes are breaking and need versioning. |
| [05](#05) | How do you choose a partition key? What are the trade-offs between ordering and parallelism? | Kafka orders within a partition only: key by the entity that needs ordering. |
| [06](#06) | What is `catchup` and when would you want it? | Backfills must be explicit, bounded and idempotent. |
| [07](#07) | What does idempotent mean for a pipeline task? Give examples of making loads idempotent. | Idempotent = running N times equals running once. |
| [08](#08) | What is the difference between poke, reschedule and deferrable sensors? | Poke sensors hold slots: use reschedule/deferrable or event-driven scheduling. |
| [09](#09) | How does Airflow handle timezones? What is stored in the metadata DB? | Store UTC, schedule and partition in the business timezone explicitly. |
| [10](#10) | How do Glue job bookmarks work? What are their limitations? | Bookmarks need enable + transformation_ctx + commit; idempotent writes still required. |
| [11](#11) | What is the small-files problem and how do you fix it? | Target 128 MB-1 GB files; repartition by the partition column before writing. |
| [12](#12) | How do you identify and fix data skew in Spark? | Skew is a data problem: more nodes do not help a single hot task. |
| [13](#13) | How do you choose partition columns for a data lake table? | Partition by low-cardinality columns you filter on. |
| [14](#14) | Why would you use both Glue and EMR in the same platform? | Glue for light, catalog-driven ETL; EMR for heavy, custom, long Spark. |
| [15](#15) | What is the grain of a fact table and why declare it first? | Declare the grain first; a join to a bridge changes it. |
| [16](#16) | Natural keys vs surrogate keys - when and why? | Natural keys are unique only within their source. |
| [17](#17) | Explain SCD types 1, 2, 3 (and 4/6). When do you use type 2? | SCD2 invariants: no gaps, no overlaps, exactly one current row. |
| [18](#18) | Star schema vs snowflake vs One Big Table - trade-offs? | OBTs are fine if the grain is declared and metrics are centralised. |
| [19](#19) | Explain 1NF/2NF/3NF with an example. When do you denormalise? | Delimited lists violate 1NF; use a bridge table. |
| [20](#20) | Why can a Snowflake `MERGE` from a stream insert duplicates or fail with 'Duplicate row detected'? | The `USING` side must be unique on the merge key: `QUALIFY ROW_NUMBER() = 1` first. |
| [21](#21) | How do you handle semi-structured data and schema drift in Snowflake? | `TRY_` casts + known-shape branches, quarantine what fails the contract, alert on drift. |
| [22](#22) | How does Snowflake bill compute, and how do you keep it under control? | You pay while the warehouse runs, not while queries run: auto-suspend, timeouts, resource monitors. |
| [23](#23) | How do you handle late-arriving data in an incremental model? | Lookback window + idempotent MERGE, plus a reconciliation for what is later than the window. |
| [24](#24) | How would you recover rows someone deleted in Snowflake, and how do you stop it happening? | `BEFORE(STATEMENT => id)` inside retention; least-privilege roles so it cannot happen. |

<a id="01"></a>
## 01 - Duplicate delivery (at-least-once without an idempotent sink)

Lab: [`incidents/01-kafka-duplicate-delivery`](../incidents/01-kafka-duplicate-delivery/README.md)

**Questions:**
- Explain at-most-once, at-least-once and exactly-once in Kafka. Which do you get by default?
- How do you achieve exactly-once end to end when the sink is a database / S3?
- What does `enable.idempotence` guarantee and what does it NOT guarantee?
- Spark Structured Streaming: why is the file sink exactly-once but `foreachBatch` is not?

**STAR skeleton:**

- **S**ituation: Consumer restart after a deploy; serving table showed ~18% more 'new jobs'.
- **T**ask: Restore correct counts and make replays harmless.
- **A**ction: Proved crash-between-write-and-commit with consumer-group offsets; made the sink an upsert keyed by posting id with a version guard; deduped history with ROW_NUMBER.
- **R**esult: Counts reconciled; replays/backfills now safe; uniqueness check added.

**Bridge to your experience:** Same idea as Delta MERGE / Auto Loader + checkpoint: exactly-once = replayable source + idempotent sink.

**One-liner:** Kafka gives at-least-once by default; exactly-once end to end is an idempotent or transactional sink.

<a id="02"></a>
## 02 - Consumer lag and a rebalance storm

Lab: [`incidents/02-kafka-lag-rebalance-storm`](../incidents/02-kafka-lag-rebalance-storm/README.md)

**Questions:**
- What is consumer lag, how do you monitor it, what is a healthy alert?
- What triggers a rebalance? Difference between `session.timeout.ms` and `max.poll.interval.ms`?
- Eager vs cooperative-sticky rebalancing; static membership (`group.instance.id`).
- How do you scale a consumer group? What caps parallelism?

**STAR skeleton:**

- **S**ituation: Lag grew all day after adding an enrichment call in the consumer.
- **T**ask: Drain lag without losing data.
- **A**ction: Computed batch time vs max.poll.interval.ms, bounded batch size, moved enrichment out of the hot loop, cooperative-sticky assignment.
- **R**esult: Lag drained in N min; alert on time-to-drain added.

**Bridge to your experience:** Analogous to a Structured Streaming micro-batch exceeding its trigger interval.

**One-liner:** A rebalance storm is usually 'processing is slower than the poll interval', not 'Kafka is slow'.

<a id="03"></a>
## 03 - Poison-pill message crash-loops the consumer

Lab: [`incidents/03-kafka-poison-pill`](../incidents/03-kafka-poison-pill/README.md)

**Questions:**
- What is a poison pill and how do you handle it in Kafka?
- Design a dead-letter queue: what goes in it, who looks at it, how do you replay?
- Retry topics vs DLQ; when should a consumer stop instead of skipping?

**STAR skeleton:**

- **S**ituation: Malformed partner messages crash-looped ingestion.
- **T**ask: Unblock ingestion without hiding systemic failures.
- **A**ction: Located the offset, added per-message error handling with a DLQ + headers, circuit breaker on DLQ ratio, replay runbook.
- **R**esult: Ingestion resumed; 3 records quarantined and replayed after partner fix.

**Bridge to your experience:** Databricks: rescued data column / badRecordsPath play the same role.

**One-liner:** DLQ for poison pills, stop-and-page for systemic failures.

<a id="04"></a>
## 04 - Schema drift: salary changes type, a new field appears

Lab: [`incidents/04-kafka-schema-drift`](../incidents/04-kafka-schema-drift/README.md)

**Questions:**
- How do you handle schema evolution in a streaming pipeline?
- Backward vs forward vs full compatibility (Schema Registry). Avro/Protobuf vs JSON?
- Glue: what is a choice type and how does ResolveChoice work? What do crawlers do on schema change?
- How do you evolve a Parquet/Delta/Iceberg table schema safely?

**STAR skeleton:**

- **S**ituation: A producer team changed salary from string to object without notice.
- **T**ask: Keep ingesting both versions and agree a contract.
- **A**ction: Classified drift (new field vs type change), added an upcaster, replayed DLQ'd events safely, introduced compatibility checks.
- **R**esult: 100% processed, salary NULL-rate back to baseline, contract test in producer CI.

**Bridge to your experience:** Delta schema evolution (mergeSchema) vs enforcement; Auto Loader schemaEvolutionMode.

**One-liner:** Additive optional fields are backward compatible; type changes are breaking and need versioning.

<a id="05"></a>
## 05 - Partition-key skew and broken ordering

Lab: [`incidents/05-kafka-partition-skew-ordering`](../incidents/05-kafka-partition-skew-ordering/README.md)

**Questions:**
- How do you choose a partition key? What are the trade-offs between ordering and parallelism?
- How do you deal with a hot key in Kafka?
- Can you increase partitions on a keyed topic? What happens to ordering?

**STAR skeleton:**

- **S**ituation: A hot source overloaded one partition; a null-key 'fix' broke ordering.
- **T**ask: Balance load while keeping per-posting order.
- **A**ction: Showed murmur2 mapping and skew, re-keyed by posting id, version-aware sink, aligned partitioners.
- **R**esult: Even partitions, zero ordering violations.

**Bridge to your experience:** Same trade-off as choosing a Spark repartition key vs Delta Z-order.

**One-liner:** Kafka orders within a partition only: key by the entity that needs ordering.

<a id="06"></a>
## 06 - Catchup / backfill explosion

Lab: [`incidents/06-airflow-catchup-backfill-explosion`](../incidents/06-airflow-catchup-backfill-explosion/README.md)

**Questions:**
- What is `catchup` and when would you want it?
- How do you run a backfill safely? How do you make it idempotent?
- `logical_date` / `data_interval_start` / `data_interval_end` - what does a daily run on 2026-11-21 process?
- How do you protect a source system from a backfill (pools, rate limits)?

**STAR skeleton:**

- **S**ituation: A copied DAG with an old start_date scheduled ~690 runs on unpause.
- **T**ask: Stop the flood and run only the needed history.
- **A**ction: Paused, cleared unwanted runs, set catchup=False, explicit throttled backfill with pools.
- **R**esult: Platform recovered in minutes; DAG lint in CI prevents recurrence.

**Bridge to your experience:** Like Databricks Jobs backfill with a max concurrent runs limit.

**One-liner:** Backfills must be explicit, bounded and idempotent.

<a id="07"></a>
## 07 - Non-idempotent task rerun duplicates data

Lab: [`incidents/07-airflow-non-idempotent-rerun`](../incidents/07-airflow-non-idempotent-rerun/README.md)

**Questions:**
- What does idempotent mean for a pipeline task? Give examples of making loads idempotent.
- How do you handle reruns and backfills in Airflow without duplicates?
- MERGE vs INSERT OVERWRITE PARTITION vs DELETE+INSERT - when each?

**STAR skeleton:**

- **S**ituation: A retry after a post-commit timeout doubled a day's data.
- **T**ask: Make reruns safe.
- **A**ction: Changed the load to partition overwrite in one transaction, reran affected days.
- **R**esult: Counts correct; every loader now has a run-twice test.

**Bridge to your experience:** Delta replaceWhere / INSERT OVERWRITE on Databricks.

**One-liner:** Idempotent = running N times equals running once.

<a id="08"></a>
## 08 - Sensor deadlock / pool starvation

Lab: [`incidents/08-airflow-sensor-pool-starvation`](../incidents/08-airflow-sensor-pool-starvation/README.md)

**Questions:**
- What is the difference between poke, reschedule and deferrable sensors?
- What are pools / `max_active_tis_per_dag` / `parallelism` and how can they starve each other?
- How would you replace cross-DAG sensors? (Datasets/Assets, TriggerDagRunOperator, events)

**STAR skeleton:**

- **S**ituation: Partner data stuck for an hour with no failures.
- **T**ask: Find why nothing progressed.
- **A**ction: Pool view showed sensors holding every slot; switched to reschedule/deferrable, added timeouts, proposed datasets.
- **R**esult: Pipeline flows; no more silent waits.

**Bridge to your experience:** Databricks Jobs file-arrival triggers avoid the same problem.

**One-liner:** Poke sensors hold slots: use reschedule/deferrable or event-driven scheduling.

<a id="09"></a>
## 09 - Timezone bug: the 06:00 report runs at 03:00 BRT

Lab: [`incidents/09-airflow-timezone-brt`](../incidents/09-airflow-timezone-brt/README.md)

**Questions:**
- How does Airflow handle timezones? What is stored in the metadata DB?
- How do you choose partition dates for a business in another timezone?
- What breaks during DST transitions (or when a country abolishes DST, like Brazil in 2019)?

**STAR skeleton:**

- **S**ituation: The 06:00 report used yesterday's data.
- **T**ask: Align schedule with the São Paulo business day.
- **A**ction: Showed cron evaluated in UTC, made DAG tz-aware, defined business-date partitions.
- **R**esult: Report fresh at 06:00 BRT; convention documented.

**Bridge to your experience:** Same in Databricks Jobs cron (has a timezone field).

**One-liner:** Store UTC, schedule and partition in the business timezone explicitly.

<a id="10"></a>
## 10 - Glue job bookmark: reprocessing (and the silent missed file)

Lab: [`incidents/10-glue-bookmark-reprocessing`](../incidents/10-glue-bookmark-reprocessing/README.md)

**Questions:**
- How do Glue job bookmarks work? What are their limitations?
- How do you make an incremental Glue job idempotent if a run fails halfway?
- How would you reprocess a specific day (bookmark rewind / reset)?

**STAR skeleton:**

- **S**ituation: Silver grew by the whole history every run.
- **T**ask: Restore incremental processing and fix inflated data.
- **A**ction: Found missing job.commit(), restored bookmarks, made writes partition-merge idempotent, deduped silver.
- **R**esult: Runs read only new files; silver unique.

**Bridge to your experience:** Auto Loader checkpoints = Glue bookmarks; both are optimisations, not guarantees.

**One-liner:** Bookmarks need enable + transformation_ctx + commit; idempotent writes still required.

<a id="11"></a>
## 11 - The small-files problem

Lab: [`incidents/11-glue-small-files`](../incidents/11-glue-small-files/README.md)

**Questions:**
- What is the small-files problem and how do you fix it?
- `coalesce` vs `repartition`? `maxRecordsPerFile`? Compaction jobs vs table formats (Iceberg/Delta OPTIMIZE)?
- Glue: `groupFiles`/`groupSize` for reading many small files.

**STAR skeleton:**

- **S**ituation: Queries 10x slower after a 'parallelise the write' change.
- **T**ask: Restore performance and cost.
- **A**ction: Measured files per partition, partition-aligned writes, compaction job.
- **R**esult: Back to ~1 file/partition, Athena time and S3 cost normal.

**Bridge to your experience:** Delta OPTIMIZE / auto-compaction solve the same problem.

**One-liner:** Target 128 MB-1 GB files; repartition by the partition column before writing.

<a id="12"></a>
## 12 - Spark data skew + executor OOM (the EMR gold job)

Lab: [`incidents/12-spark-skew-oom`](../incidents/12-spark-skew-oom/README.md)

**Questions:**
- How do you identify and fix data skew in Spark?
- Explain AQE: coalescing partitions, skew-join handling, dynamic join switching.
- Broadcast join: when, and what's the threshold?
- Executor memory layout (`spark.memory.fraction`, overhead) and why YARN kills containers.

**STAR skeleton:**

- **S**ituation: The gold Spark job hung at 199/200 and OOMed.
- **T**ask: Make it finish reliably.
- **A**ction: Spark UI max vs median, key distribution, broadcast small side, AQE skew join, removed collect_list, salting.
- **R**esult: Runtime back to minutes, no OOM.

**Bridge to your experience:** Identical on Databricks (AQE, skew hints, Photon doesn't fix skew).

**One-liner:** Skew is a data problem: more nodes do not help a single hot task.

<a id="13"></a>
## 13 - Wrong partitioning (partitionBy a timestamp)

Lab: [`incidents/13-spark-wrong-partitioning`](../incidents/13-spark-wrong-partitioning/README.md)

**Questions:**
- How do you choose partition columns for a data lake table?
- Partitioning vs bucketing vs Z-order/clustering?
- How does partition pruning work in Athena/Spark? Partition projection in Athena?

**STAR skeleton:**

- **S**ituation: Catalog/crawler timed out on a table with tens of thousands of partitions.
- **T**ask: Make the table queryable.
- **A**ction: Found timestamp partition key, rewrote by date, recreated table.
- **R**esult: ~30 partitions/month, pruning works.

**Bridge to your experience:** Databricks: avoid over-partitioning; prefer liquid clustering / Z-order.

**One-liner:** Partition by low-cardinality columns you filter on.

<a id="14"></a>
## 14 - "Why Glue AND EMR?" - the cost runaway

Lab: [`incidents/14-glue-vs-emr-cost-runaway`](../incidents/14-glue-vs-emr-cost-runaway/README.md)

**Questions:**
- Why would you use both Glue and EMR in the same platform?
- Glue vs EMR vs EMR Serverless vs Databricks - how do you choose?
- How do you control cost on Spark workloads in AWS?

**STAR skeleton:**

- **S**ituation: Moving every Spark job to Glue blew the budget.
- **T**ask: Cut cost without losing simplicity.
- **A**ction: Modelled DPU vs EMR Serverless cost per job, kept Glue for light catalog ETL, moved heavy jobs to EMR Serverless, budgets + tags.
- **R**esult: Spend back under budget; ADR for engine choice.

**Bridge to your experience:** Databricks jobs vs all-purpose clusters / spot policies: same cost thinking.

**One-liner:** Glue for light, catalog-driven ETL; EMR for heavy, custom, long Spark.

<a id="15"></a>
## 15 - Fan-out join double-counting (wrong grain)

Lab: [`incidents/15-model-fanout-double-count`](../incidents/15-model-fanout-double-count/README.md)

**Questions:**
- What is the grain of a fact table and why declare it first?
- How do you model many-to-many relationships (bridge tables) and avoid double counting?
- Chasm / fan traps - what are they?

**STAR skeleton:**

- **S**ituation: Postings-per-company tile showed 3.4x reality.
- **T**ask: Find and fix the double counting.
- **A**ction: Identified grain change from the bridge join; distinct counting / pre-aggregation; grain tests.
- **R**esult: Tile reconciles with dimension.

**Bridge to your experience:** dbt tests unique + relationships on marts.

**One-liner:** Declare the grain first; a join to a bridge changes it.

<a id="16"></a>
## 16 - Missing surrogate keys: natural-key collisions across sources

Lab: [`incidents/16-model-missing-surrogate-keys`](../incidents/16-model-missing-surrogate-keys/README.md)

**Questions:**
- Natural keys vs surrogate keys - when and why?
- How do you generate surrogate keys in a lake/warehouse without sequences?
- How do you handle the same entity coming from multiple sources (entity resolution)?

**STAR skeleton:**

- **S**ituation: Two different postings merged because two ATSs reuse numeric ids.
- **T**ask: Separate the entities and prevent recurrence.
- **A**ction: Surrogate key hash(source, id), unique(source, id), rebuilt snapshot and bridge.
- **R**esult: Histories correct.

**Bridge to your experience:** dbt_utils.generate_surrogate_key, identity columns in Delta.

**One-liner:** Natural keys are unique only within their source.

<a id="17"></a>
## 17 - SCD2 overlaps and gaps

Lab: [`incidents/17-model-scd2-overlap-gaps`](../incidents/17-model-scd2-overlap-gaps/README.md)

**Questions:**
- Explain SCD types 1, 2, 3 (and 4/6). When do you use type 2?
- How do you implement SCD2 with MERGE in Spark/Delta or dbt snapshots?
- How do you query 'as of' a point in time?

**STAR skeleton:**

- **S**ituation: As-of queries missed postings around change dates.
- **T**ask: Fix SCD2 history.
- **A**ction: Found -1 day interval logic and non-idempotent rerun; half-open intervals, MERGE closing previous version, invariant tests.
- **R**esult: As-of counts correct.

**Bridge to your experience:** Delta MERGE / dbt snapshots.

**One-liner:** SCD2 invariants: no gaps, no overlaps, exactly one current row.

<a id="18"></a>
## 18 - OBT mixing grains (star schema vs One Big Table)

Lab: [`incidents/18-model-obt-grain-mix`](../incidents/18-model-obt-grain-mix/README.md)

**Questions:**
- Star schema vs snowflake vs One Big Table - trade-offs?
- Transaction vs periodic snapshot vs accumulating snapshot facts.
- How do you prevent analysts from misusing a wide table?

**STAR skeleton:**

- **S**ituation: 'Open jobs this week' showed 3x the real number.
- **T**ask: Make the wide table safe to use.
- **A**ction: Documented OBT grain, distinct metrics in a semantic layer, star schema as source of truth.
- **R**esult: KPI corrected.

**Bridge to your experience:** Gold tables in a medallion architecture still need a declared grain.

**One-liner:** OBTs are fine if the grain is declared and metrics are centralised.

<a id="19"></a>
## 19 - Normalization mistake: skills as a delimited string

Lab: [`incidents/19-model-normalization-skills`](../incidents/19-model-normalization-skills/README.md)

**Questions:**
- Explain 1NF/2NF/3NF with an example. When do you denormalise?
- How do you model tags/skills (many-to-many)?
- Arrays/structs in Parquet vs bridge tables in a warehouse?

**STAR skeleton:**

- **S**ituation: Top-skills ranking changed with punctuation.
- **T**ask: Model skills properly.
- **A**ction: Bridge table + canonical dim_skill with aliases; 1NF tests.
- **R**esult: Stable ranking, joinable skills.

**Bridge to your experience:** Arrays in Delta are OK for storage; analytics still want a canonical dimension.

**One-liner:** Delimited lists violate 1NF; use a bridge table.

<a id="20"></a>
## 20 - MERGE from a stream produces duplicates

Lab: [`incidents/20-snowflake-merge-stream-duplicates`](../incidents/20-snowflake-merge-stream-duplicates/README.md)

**Questions:**
- How do Snowflake streams and tasks work? What happens to the stream offset when a DML reads it?
- Why can a `MERGE` insert duplicates or fail with 'Duplicate row detected'? How do you make it deterministic?
- How do you implement CDC / upserts into a dimension in Snowflake (or Delta)?

**Senior answer outline:**
1. A stream is a change-tracking offset on a table; reading it in a DML inside a transaction advances
   the offset, so a batch holds *all* changes since the last consumption - several per key is normal.
2. `MERGE` matches each source row against the target as of statement start. New key with 3 versions
   -> 3 NOT MATCHED inserts. Existing key -> several updates of one row: nondeterministic, which
   Snowflake rejects by default (`ERROR_ON_NONDETERMINISTIC_MERGE`). Never turn that off to "fix" it.
3. Fix at the source of the merge: `QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY updated_at DESC, seq DESC) = 1`,
   a deterministic tie-breaker, and `WHEN MATCHED AND s.updated_at >= t.updated_at` so late or replayed
   older versions cannot win. Handle deletes via `METADATA$ACTION`.
4. Repair with a dedup CTAS + `SWAP WITH`; prevent with a `unique` test on every merge key.
5. Same rule in Delta (`MERGE` fails on multiple matches) and dbt snapshots.

**STAR skeleton (lab scenario: tell it as practice-lab work, never as employer experience):**

- **S**ituation: After onboarding a new ATS, open postings jumped ~40%; the next task run failed with 'Duplicate row detected'.
- **T**ask: Correct the dimension and make the stream-to-dimension merge safe.
- **A**ction: Showed multiple versions per key in one stream batch; added `QUALIFY` latest-version dedup and a version guard; rebuilt the table with a swap; added uniqueness tests.
- **R**esult: Counts reconciled; replays are no-ops; the error setting stays on as a tripwire.

**Bridge to your experience:** Delta `MERGE` + Auto Loader CDC: the same 'dedupe the micro-batch before merging' rule (`foreachBatch` + `row_number`).

**One-liner:** The `USING` side must be unique on the merge key: `QUALIFY ROW_NUMBER() = 1` first.

<a id="21"></a>
## 21 - VARIANT/JSON schema drift breaks a flattened view

Lab: [`incidents/21-snowflake-variant-schema-drift`](../incidents/21-snowflake-variant-schema-drift/README.md)

**Questions:**
- How do you handle semi-structured data and schema evolution in Snowflake?
- Schema-on-read vs schema-on-write: where do you enforce the contract?
- How do you stop one bad source from breaking every consumer?

**Senior answer outline:**
1. Land raw JSON as `VARIANT` (cheap, lossless, replayable); flatten in a typed layer.
2. Hard casts (`::number`) fail the *whole query* on one bad value: availability of every consumer
   depends on the worst source. Use `TRY_` functions, `IS_OBJECT`/`TYPEOF` branches for known shapes,
   `COALESCE` over field aliases.
3. Tolerance alone hides drift: pair it with a contract flag, a quarantine table (raw payload + reason),
   and alerts on quarantine share and on new keys (`FLATTEN`). Notify the source owner.
4. Version breaking changes (new field, not a changed type) and, where you own the producer, validate
   at ingestion (schema registry / JSON schema) - same story as Kafka incident 04.
5. Trade-off: schema-on-read gives agility; the contract must still live somewhere - in the typed layer.

**STAR skeleton (lab scenario: tell it as practice-lab work, never as employer experience):**

- **S**ituation: One ATS changed `salary` from a number to an object; every dashboard on the postings view failed.
- **T**ask: Restore dashboards without losing the drifted rows, and stop recurrence.
- **A**ction: Found the drift with `TYPEOF` + `FLATTEN`; rewrote the view with tolerant extraction; added quarantine + drift alerts; agreed a change process with the source owner.
- **R**esult: Dashboards back in N min; drifted rows recovered once mapped; drift now alerts before users notice.

**Bridge to your experience:** Databricks: Auto Loader `rescuedDataColumn` + schema evolution modes, Delta constraints.

**One-liner:** `TRY_` casts + known-shape branches, quarantine what fails the contract, alert on drift.

<a id="22"></a>
## 22 - Warehouse cost spike: runaway query, no auto-suspend

Lab: [`incidents/22-snowflake-warehouse-cost-spike`](../incidents/22-snowflake-warehouse-cost-spike/README.md) - filled postmortem: [POSTMORTEM.md](../incidents/22-snowflake-warehouse-cost-spike/solution/POSTMORTEM.md)

**Questions:**
- How does Snowflake bill compute and storage? How do you control cost?
- Scale up vs scale out (multi-cluster) - when do you use which?
- What are micro-partitions and clustering keys? When is clustering worth paying for?

**Senior answer outline:**
1. Compute = credits/hour by size (XS 1, doubling per size), per second while *running*, 60 s minimum
   per resume. Storage is billed separately (and includes Time Travel / Fail-safe bytes); cloud services
   only above 10% of daily compute.
2. Idle time costs like busy time: `AUTO_SUSPEND` 60 s for ETL/ad hoc, a few minutes for BI (cache);
   `STATEMENT_TIMEOUT_IN_SECONDS` (default two days!) per warehouse; resource monitors with
   NOTIFY/SUSPEND triggers; separate warehouses per workload for attribution.
3. Scale up for one slow, big query (more memory, less spilling); scale out (multi-cluster) for many
   concurrent queries queueing. Bigger is not always more expensive: 2x size at half the time costs the same.
4. Pruning: micro-partitions keep min/max per column; filters on clustered columns skip partitions.
   Check `PARTITIONS_SCANNED/PARTITIONS_TOTAL` and `SYSTEM$CLUSTERING_INFORMATION`; first rewrite
   non-sargable filters, cluster only large, frequently filtered tables (reclustering costs credits).
5. Diagnose from `WAREHOUSE_METERING_HISTORY` (what was billed) and `QUERY_HISTORY` (why).

**STAR skeleton (lab scenario: tell it as practice-lab work, never as employer experience):**

- **S**ituation: A day cost ~5x normal (114.6 vs 23.5 credits); a 5 h runaway query on a warehouse that never suspended.
- **T**ask: Explain the bill, stop the bleeding, make it impossible to repeat.
- **A**ction: Rebuilt billed vs busy time from `QUERY_HISTORY` (58% idle); auto-suspend 60 s, 1 h statement timeout, resource monitors, warehouse config in code with a lint; fixed pruning on the dashboard query.
- **R**esult: Back to ~23.5 credits/day; caps alert at 75% and suspend at 100%.

**Bridge to your experience:** Databricks: auto-termination, cluster policies, jobs vs all-purpose compute, budgets; incident 14 for Glue vs EMR.

**One-liner:** You pay while the warehouse runs, not while queries run: auto-suspend, timeouts, resource monitors.

<a id="23"></a>
## 23 - Late-arriving data misses a watermark-based incremental model

Lab: [`incidents/23-snowflake-late-data-watermark`](../incidents/23-snowflake-late-data-watermark/README.md)

**Questions:**
- How do you handle late-arriving data in incremental pipelines?
- How do dbt incremental models work (`is_incremental()`, `unique_key`, strategies)? What can go wrong?
- Event time vs processing time; watermarks in batch and in streaming.

**Senior answer outline:**
1. An event-time high-water mark assumes rows arrive in order. They do not: retries, batched sources,
   ingestion backlogs. Rows older than the mark when they land are skipped forever, and nothing fails.
2. Prefer a watermark on *load/processing* time (`loaded_at`, stream offsets) when you have it; with
   event time, add a lookback sized from the observed lateness distribution (p99 + margin).
3. A lookback re-reads rows, so the write must be idempotent: `MERGE` / dbt `unique_key` +
   `merge` or `delete+insert`. Lookback + append = duplicates.
4. Rows later than the window: reconciliation per event day (source vs model) + periodic full refresh or
   bounded backfill of affected partitions - safe because the write is idempotent (incident 07).
5. Streaming analogue: Spark watermarks bound state and drop data later than the watermark - same
   trade-off between completeness, latency and cost.

**STAR skeleton (lab scenario: tell it as practice-lab work, never as employer experience):**

- **S**ituation: An incremental fact table was ~14% short for one source; every run was green.
- **T**ask: Recover the rows and make the model complete by design.
- **A**ction: Compared `event_time` vs `loaded_at` on missing rows; added a 3 h lookback sized from p99 lateness, switched to MERGE on `event_id`, backfilled affected days, added a reconciliation alert.
- **R**esult: Model matches a full recompute; reruns are no-ops; late sources alert.

**Bridge to your experience:** dbt incremental models on Databricks/Snowflake; Delta `MERGE`; Spark Structured Streaming watermarks.

**One-liner:** Lookback window + idempotent MERGE, plus a reconciliation for what is later than the window.

<a id="24"></a>
## 24 - Accidental DELETE recovered with Time Travel (+ roles, grants, masking)

Lab: [`incidents/24-snowflake-time-travel-governance`](../incidents/24-snowflake-time-travel-governance/README.md)

**Questions:**
- What is Time Travel / Fail-safe in Snowflake and how would you recover a deleted table or rows?
- How do you design roles and grants in Snowflake (RBAC, role hierarchy, future grants)?
- How do you protect PII: masking policies, row access policies, secure views?

**Senior answer outline:**
1. Every DML creates new micro-partitions; old versions are kept for `DATA_RETENTION_TIME_IN_DAYS`
   (default 1, up to 90 on Enterprise, max 1 for transient). Then 7 days of Fail-safe, recoverable only
   by Snowflake Support. Retention costs storage - set it per table by criticality.
2. Recovery: find the statement in `QUERY_HISTORY`; `SELECT ... BEFORE(STATEMENT => id)` to inspect;
   `INSERT ... SELECT ... BEFORE(...) EXCEPT SELECT ...` (idempotent) or `CLONE ... BEFORE(...)` and
   swap; `UNDROP` for dropped objects. Communicate before and after.
3. Root cause is access, not the typo: RBAC with functional roles (read / transform / admin) granted
   up a hierarchy to `SYSADMIN`, `GRANT SELECT` + future grants for readers, DML only for pipeline
   roles, `SECURITYADMIN` manages grants, everything in Terraform. Humans experiment in zero-copy clones.
4. PII: masking policies (column, per role, with `IS_ROLE_IN_SESSION`), row access policies, tags +
   tag-based masking. Masking applies to admins too unless the policy says otherwise.
5. Raw data must stay replayable: Time Travel is a safety net, not a backup strategy.

**STAR skeleton (lab scenario: tell it as practice-lab work, never as employer experience):**

- **S**ituation: An analyst deleted 34% of a production snapshot table on Friday; noticed Monday.
- **T**ask: Restore the rows and close the access gap.
- **A**ction: Found the DELETE in `QUERY_HISTORY`; restored with `BEFORE(STATEMENT)` + `EXCEPT` (7-day retention); replaced `GRANT ALL` with least-privilege functional roles and future grants; added a salary masking policy and retention/grant lints.
- **R**esult: Full recovery in 15 min; read-only roles cannot change data; PII masked by role.

**Bridge to your experience:** Delta time travel (`RESTORE TABLE ... TO VERSION AS OF`), Unity Catalog grants and column masks.

**One-liner:** `BEFORE(STATEMENT => id)` inside retention; least-privilege roles so it cannot happen.
