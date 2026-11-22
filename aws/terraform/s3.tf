resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = true # lab only: `terraform destroy` empties it
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "expire-everything-after-14-days"
    status = "Enabled"
    filter {}
    expiration { days = 14 }
  }
}

resource "aws_s3_object" "glue_script" {
  bucket = aws_s3_bucket.lake.id
  key    = "code/bronze_to_silver.py"
  source = "${path.module}/../../glue_jobs/bronze_to_silver.py"
  etag   = filemd5("${path.module}/../../glue_jobs/bronze_to_silver.py")
}

resource "aws_s3_object" "gold_script" {
  bucket = aws_s3_bucket.lake.id
  key    = "code/gold_skills.py"
  source = "${path.module}/../../spark_jobs/gold_skills.py"
  etag   = filemd5("${path.module}/../../spark_jobs/gold_skills.py")
}
# Also upload lab.zip (zip of src/incident_lab + spark_jobs/common.py): see ../README.md
