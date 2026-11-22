# Glue, EMR and what the local lab can (not) emulate

## Why Glue AND EMR in the same pipeline (incident 14)

| | AWS Glue (4.0/5.0) | Amazon EMR (Serverless / on EC2 / on EKS) |
|---|---|---|
| Unit of billing | DPU-hour (1 DPU = 4 vCPU, 16 GB), per-second, 1 min minimum | Serverless: vCPU-h + GB-h used; EC2: instances (+spot) |
| Ops | none: no cluster, no AMI | Serverless ~none; EC2 = you size/tune the cluster |
| Strengths | Data Catalog, crawlers, job bookmarks, DynamicFrames/ResolveChoice, Glue DQ, visual ETL | full Spark/Hadoop ecosystem, custom images/libs, fine tuning, spot fleets, long jobs, Hive/Presto/Flink/HBase |
| Weak spots | less tuning control, startup per run, libs via `--additional-python-modules`, cost for long heavy jobs | more knobs, IAM/VPC/logs set-up, you own job packaging |
| In this pipeline | `bronze -> silver`: short, incremental (bookmarks), catalog-centric | `stream_to_bronze` (Structured Streaming) and `gold_skills` (NLP skill extraction, big joins, backfills) |

Naming gotcha: the Amazon provider operator is `EmrServerlessStartJobOperator` (there is no
`...StartJobRunOperator`, even though the API call is `StartJobRun`).

Interview one-liner: *"Glue for light, catalog-driven, incremental ETL with zero ops; EMR for heavy
or long Spark with custom libraries and tuning, where its per-vCPU price and spot pay off. Airflow
orchestrates both (GlueJobOperator, EmrServerlessStartJobOperator)."*

## Glue: local image vs real Glue (the gaps)

The `amazon/aws-glue-libs:glue_libs_4.0.0_image_01` image gives you the **libraries** (awsglue,
DynamicFrame, GlueContext, transforms, Spark 3.3, Python 3.10). It does **not** give you:

| Real Glue feature | Local status | Lab substitute |
|---|---|---|
| Data Catalog (databases/tables/partitions) | not available (unless you point it at real AWS) | schema lives in code (`incident_lab.schema`), DuckDB `read_parquet` with hive partitioning |
| Crawlers | not available | `crawl_bronze` is an EmptyOperator locally; Terraform crawler in `aws/` |
| Job bookmarks persistence | `job.init/commit` run but state is not persisted | `incident_lab.bookmarks` emulates the documented S3 semantics, state in `s3://lake/_bookmarks/` |
| Worker types / autoscaling / DPU billing | no | `incident_lab.cost` models it |
| Glue Data Quality (DQDL), Glue Studio, Flex | no | `incident_lab.quality` + the Airflow `data_quality` task |
| `s3://` (EMRFS-like) paths | use `s3a://` + endpoint config | local MinIO |

Note: the Glue image is ~5 GB and needs ~3 GB RAM. Run it alone (`make up-lake`, then `make glue-silver`).
If `s3a://` fails inside the image (missing hadoop-aws jars in some image builds), run with the
bind-mounted lake instead: `GLUE_LAKE_ROOT=file:///home/glue_user/workspace/lake make glue-silver`
(and `SPARK_LAKE_ROOT=file:///opt/lab/lake` for the Spark jobs so both read the same files).

## EMR concept map (Spark container -> EMR)

| Local | EMR on EC2 | EMR Serverless |
|---|---|---|
| `docker compose run spark spark-submit ...` | a **step** (`aws emr add-steps`, `EmrAddStepsOperator`) on a running cluster | a **job run** (`start-job-run`, `EmrServerlessStartJobOperator`) on an application |
| `--master local[2] --driver-memory 1g` | primary/core/task **instance groups or fleets** (e.g. m6g.xlarge), YARN | `initialCapacity` / `maximumCapacity` in vCPU/GB, pre-initialised workers |
| `mem_limit: 2500m` | YARN container size + `spark.executor.memoryOverhead`; "killed by YARN for exceeding memory limits" | executor size limits per worker |
| no spot | **spot** task nodes / instance fleets with allocation strategies; core nodes on-demand (HDFS) | n/a (AWS manages capacity) |
| `--packages hadoop-aws` + `s3a://` | EMRFS `s3://` with instance profile role | same, with job execution role |
| Spark UI on :4040 | Spark History Server / persistent app UI | Spark UI from the job run console |
| `spark-defaults` via `--conf` | configuration classifications (`spark-defaults`, `spark-env`) at cluster creation | `configurationOverrides` per job |
| auto-terminates after the run | `--auto-terminate` / idle timeout to avoid paying for idle clusters | auto-stop after idle |

EMR 7.x ships Spark 3.5, which is why the stand-in uses `apache/spark:3.5.3`.
