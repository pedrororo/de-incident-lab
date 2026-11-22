# Appendix: run it on real AWS (optional, NOT free)

> **Cost warning.** Nothing here is in the always-free tier except S3 (5 GB for 12 months on new
> accounts) and the first two AWS Budgets. A Glue run with 2 G.1X workers costs ~$0.88/hour
> (1-minute minimum, per-second after); an EMR Serverless run with 4 vCPU/16 GB ~ $0.30/hour;
> crawlers bill DPU time too. Athena charges $5/TB scanned (10 MB minimum per query).
> At lab volume (a few MB) a full practice day should stay **under US$2-3** - *if* you destroy
> everything afterwards. The usual surprise bills come from: forgotten EMR on EC2 clusters,
> NAT gateways, CloudWatch log retention, and Glue interactive sessions left open.

## 0. Before anything: a billing alarm

`budget.tf` creates an AWS Budget (default US$10/month, alerts at 50/80/100% forecasted and 100%
actual) to `var.alert_email`. It filters on the `project=de-incident-lab` tag: **activate that
cost-allocation tag** in Billing -> Cost allocation tags, or also create an account-wide budget in
the console. Turn on Billing -> "Receive Free Tier usage alerts" too.

## 1. Deploy

```bash
cd aws/terraform
terraform init
terraform apply -var alert_email=you@example.com     # review the plan!
# package the shared code for Glue/EMR
(cd ../.. && rm -f /tmp/lab.zip && cd src && zip -qr /tmp/lab.zip incident_lab && cd ../spark_jobs && zip -q /tmp/lab.zip common.py)
aws s3 cp /tmp/lab.zip s3://$(terraform output -raw bucket)/code/lab.zip
```

Creates: S3 bucket (public access blocked, 14-day expiry), Glue database + crawler + job
(Glue 4.0, 2 x G.1X, 15-min timeout, bookmarks on), EMR Serverless application (emr-7.2.0,
max 8 vCPU / 32 GB, auto-stop after 5 idle minutes), IAM roles, the budget.

## 2. Orchestrate from the local Airflow

```bash
# give the local Airflow AWS credentials of a *sandbox* IAM user/role (never root):
export $(terraform output -raw airflow_env)
LAB_TARGET=aws make up-airflow        # DAG jobs_lakehouse_daily now uses
                                      # GlueCrawlerOperator -> GlueJobOperator ->
                                      # EmrServerlessStartJobRunOperator -> AthenaOperator
```

Bronze input on AWS: run the local Kafka + `make consume-bronze` with `S3_ENDPOINT=` unset and AWS
credentials set, or `aws s3 cp` a few JSONL files to `s3://<bucket>/bronze/job_postings/dt=.../`.

## 3. Destroy (same day!)

```bash
terraform destroy -var alert_email=you@example.com
```

Then check Billing -> Bills the next day.

## What is verified

These files were written for Terraform >= 1.5 / AWS provider 5.x but were **not** `terraform
validate`d or applied in the lab's CI (no Terraform/AWS account there). Treat them as a reviewed
starting point and read the plan output.
