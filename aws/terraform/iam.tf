data "aws_iam_policy_document" "lake_rw" {
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]
  }
}

resource "aws_iam_policy" "lake_rw" {
  name   = "${local.name}-lake-rw"
  policy = data.aws_iam_policy_document.lake_rw.json
}

# --- Glue ---
resource "aws_iam_role" "glue" {
  name = "${local.name}-glue"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "glue.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy_attachment" "glue_lake" {
  role       = aws_iam_role.glue.name
  policy_arn = aws_iam_policy.lake_rw.arn
}

# --- EMR Serverless job execution role ---
resource "aws_iam_role" "emr" {
  name = "${local.name}-emr-serverless"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "emr-serverless.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "emr_lake" {
  role       = aws_iam_role.emr.name
  policy_arn = aws_iam_policy.lake_rw.arn
}

resource "aws_iam_role_policy" "emr_glue_catalog" {
  name = "glue-catalog-read"
  role = aws_iam_role.emr.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"], Resource = "*" }]
  })
}
