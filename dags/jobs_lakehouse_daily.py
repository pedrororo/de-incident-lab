"""The designed pipeline, orchestrated daily:

    Kafka job-postings-raw --(Spark Structured Streaming, EMR)--> bronze (raw JSON, S3)
      -> Glue crawler / Catalog  -> Glue ETL clean+dedupe -> silver (Parquet, dt=)
      -> EMR Spark gold (skills, salary, aggregates) -> data-quality checks -> Athena/DuckDB

LAB_TARGET=local (default): Glue/EMR steps run as local containers through DockerOperator
when the docker-socket override is enabled (LAB_DOCKER_TASKS=1, see docker-compose.dockerop.yml);
otherwise they are no-op gates and you run ``make spark-stream glue-silver spark-gold`` yourself.
LAB_TARGET=aws: the same DAG uses GlueCrawlerOperator / GlueJobOperator /
EmrServerlessStartJobRunOperator / AthenaOperator against resources from aws/terraform.
"""

from __future__ import annotations

import os

import pendulum
from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator

TARGET = os.environ.get("LAB_TARGET", "local")
DOCKER_TASKS = os.environ.get("LAB_DOCKER_TASKS") == "1"
HOST_DIR = os.environ.get("LAB_HOST_DIR", "")

# Keep in sync with the Makefile targets of the same name.
SPARK_PKGS = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4"
SPARK_SUBMIT = ("/opt/spark/bin/spark-submit --master local[2] --driver-memory 1g "
                f"--conf spark.jars.ivy=/tmp/.ivy2 --packages {SPARK_PKGS} ")
COMMANDS = {
    "spark-stream": SPARK_SUBMIT + "/opt/lab/spark_jobs/stream_to_bronze.py",
    "glue-silver": "spark-submit /home/glue_user/workspace/glue_jobs/bronze_to_silver.py "
                   "--JOB_NAME bronze_to_silver",
    "spark-gold": SPARK_SUBMIT + "/opt/lab/spark_jobs/gold_skills.py",
}
SPARK_MOUNTS = [("spark_jobs", "/opt/lab/spark_jobs"), ("src", "/opt/lab/src"),
                ("lab_state", "/opt/lab/lab_state")]
GLUE_MOUNTS = [("glue_jobs", "/home/glue_user/workspace/glue_jobs"),
               ("src", "/home/glue_user/workspace/src"), ("lab_state", "/home/glue_user/workspace/lab_state")]


def _local_container(task_id: str, image: str, make_target: str, mounts: list[tuple[str, str]]):
    if not DOCKER_TASKS:
        return EmptyOperator(task_id=task_id, doc_md=f"Run manually: `make {make_target}`")
    from airflow.providers.docker.operators.docker import DockerOperator
    from docker.types import Mount

    env_keys = ("S3_ENDPOINT", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION", "LAKE_BUCKET")
    return DockerOperator(
        task_id=task_id, image=image, command=COMMANDS[make_target], network_mode="de-incident-lab_default",
        docker_url="unix://var/run/docker.sock", auto_remove="success", mount_tmp_dir=False,
        environment={**{k: os.environ.get(k, "") for k in env_keys}, "LAKE_ROOT": "s3a://lake"},
        mounts=[Mount(source=f"{HOST_DIR}/{src}", target=dst, type="bind") for src, dst in mounts],
    )


def _aws_tasks():
    from airflow.providers.amazon.aws.operators.athena import AthenaOperator
    from airflow.providers.amazon.aws.operators.emr import EmrServerlessStartJobRunOperator
    from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
    from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator

    bucket = os.environ["LAB_AWS_BUCKET"]
    crawl = GlueCrawlerOperator(task_id="crawl_bronze", config={"Name": "de-incident-lab-bronze"})
    silver = GlueJobOperator(
        task_id="glue_bronze_to_silver", job_name="de-incident-lab-bronze-to-silver",
        script_args={"--job-bookmark-option": "job-bookmark-enable"}, wait_for_completion=True)
    gold = EmrServerlessStartJobRunOperator(
        task_id="emr_gold_skills",
        application_id=os.environ["LAB_EMR_APP_ID"],
        execution_role_arn=os.environ["LAB_EMR_ROLE_ARN"],
        job_driver={"sparkSubmit": {
            "entryPoint": f"s3://{bucket}/code/gold_skills.py",
            "sparkSubmitParameters": "--conf spark.executor.memory=4g --conf spark.executor.cores=2 "
                                     f"--py-files s3://{bucket}/code/lab.zip"}},
        configuration_overrides={"monitoringConfiguration": {
            "s3MonitoringConfiguration": {"logUri": f"s3://{bucket}/emr-logs/"}}},
    )
    query = AthenaOperator(
        task_id="athena_smoke_query", database="de_incident_lab",
        query="SELECT COUNT(*) FROM silver_job_postings WHERE dt = '{{ ds }}'",
        output_location=f"s3://{bucket}/athena-results/")
    return crawl, silver, gold, query


@dag(
    dag_id="jobs_lakehouse_daily",
    schedule="0 7 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1},
    tags=["pipeline", "glue", "emr"],
)
def jobs_lakehouse_daily():
    if TARGET == "aws":
        crawl, silver, gold, query = _aws_tasks()
    else:
        bronze = _local_container("spark_stream_to_bronze", "apache/spark:3.5.3-python3",
                                  "spark-stream", SPARK_MOUNTS)
        crawl = EmptyOperator(task_id="crawl_bronze",
                              doc_md="Local gap: no Glue crawler. Schema is the code contract "
                                     "(incident_lab.schema); see docs/glue_vs_emr.md")
        silver = _local_container("glue_bronze_to_silver", "amazon/aws-glue-libs:glue_libs_4.0.0_image_01",
                                  "glue-silver", GLUE_MOUNTS)
        gold = _local_container("emr_gold_skills", "apache/spark:3.5.3-python3", "spark-gold", SPARK_MOUNTS)
        query = EmptyOperator(task_id="athena_smoke_query", doc_md="Run `make query` (DuckDB)")
        bronze >> crawl

    @task
    def data_quality(ds: str | None = None) -> None:
        """Grain + not-null + small-files guardrails on silver (pyarrow ships with the image)."""
        import pyarrow.dataset as pads
        from pyarrow import fs

        from incident_lab.compaction import small_file_report
        from incident_lab.quality import check_not_null, check_unique, run_all

        if TARGET == "aws":
            s3, path = fs.S3FileSystem(), f"{os.environ['LAB_AWS_BUCKET']}/silver/job_postings"
        else:
            s3 = fs.S3FileSystem(endpoint_override=os.environ["S3_ENDPOINT"], scheme="http",
                                 access_key=os.environ["AWS_ACCESS_KEY_ID"],
                                 secret_key=os.environ["AWS_SECRET_ACCESS_KEY"])
            path = "lake/silver/job_postings"
        ds_ = pads.dataset(path, filesystem=s3, format="parquet", partitioning="hive")
        rows = ds_.to_table(columns=["job_id", "source", "company", "first_seen_at"]).to_pylist()
        files = [{"key": f, "size": s3.get_file_info(f).size} for f in ds_.files]
        report = small_file_report(files)
        print("small files:", report)
        checks = [check_unique(rows, ("source", "job_id")), check_not_null(rows, "company")]
        if report["files_per_partition"] > 20:
            from incident_lab.quality import CheckResult

            checks.append(CheckResult("small_files", False, str(report)))
        run_all(checks)

    dq = data_quality()
    crawl >> silver >> gold >> dq >> query


jobs_lakehouse_daily()
