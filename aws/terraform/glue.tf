resource "aws_glue_catalog_database" "lab" {
  name = "de_incident_lab"
}

resource "aws_glue_crawler" "bronze" {
  name          = "${local.name}-bronze"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.lab.name
  table_prefix  = "bronze_"
  s3_target { path = "s3://${aws_s3_bucket.lake.bucket}/bronze/job_postings/" }
  schema_change_policy {
    update_behavior = "LOG" # incident 04: do not silently rewrite the table on drift
    delete_behavior = "LOG"
  }
  recrawl_policy { recrawl_behavior = "CRAWL_NEW_FOLDERS_ONLY" }
  # no schedule: Airflow (GlueCrawlerOperator) triggers it
}

resource "aws_glue_job" "bronze_to_silver" {
  name              = "${local.name}-bronze-to-silver"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 2  # minimum; ~$0.88/h while running
  timeout           = 15 # minutes - hard stop against runaway cost
  max_retries       = 0
  command {
    script_location = "s3://${aws_s3_bucket.lake.bucket}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }
  default_arguments = {
    "--job-bookmark-option"     = "job-bookmark-enable"
    "--extra-py-files"          = "s3://${aws_s3_bucket.lake.bucket}/code/lab.zip"
    "--LAKE_ROOT"               = "s3://${aws_s3_bucket.lake.bucket}"
    "--enable-metrics"          = "true"
    "--enable-continuous-cloudwatch-log" = "true"
  }
  execution_property { max_concurrent_runs = 1 }
}
