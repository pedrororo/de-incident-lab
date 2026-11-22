# Optional: run the pipeline on real AWS at tiny volume.  READ ../README.md FIRST (cost!).
terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.70" }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "de-incident-lab", owner = var.owner_tag, ttl = "delete-after-practice" }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "owner_tag" {
  type    = string
  default = "me"
}

variable "budget_usd" {
  description = "Monthly budget; alarms at 50/80/100% (forecasted and actual)."
  type        = number
  default     = 10
}

variable "alert_email" {
  description = "Where AWS Budgets sends alerts (you must confirm the subscription e-mail)."
  type        = string
}

data "aws_caller_identity" "me" {}

locals {
  name   = "de-incident-lab"
  bucket = "${local.name}-${data.aws_caller_identity.me.account_id}"
}

output "bucket" { value = aws_s3_bucket.lake.bucket }
output "emr_app_id" { value = aws_emrserverless_application.spark.id }
output "emr_role_arn" { value = aws_iam_role.emr.arn }
output "airflow_env" {
  value = "LAB_TARGET=aws LAB_AWS_BUCKET=${aws_s3_bucket.lake.bucket} LAB_EMR_APP_ID=${aws_emrserverless_application.spark.id} LAB_EMR_ROLE_ARN=${aws_iam_role.emr.arn}"
}
