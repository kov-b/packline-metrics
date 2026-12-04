terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

resource "aws_s3_bucket" "lake" {
  bucket_prefix = "packline-lake-"
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

data "aws_iam_policy_document" "etl_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["redshift.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "etl" {
  name_prefix        = "packline-etl-"
  assume_role_policy = data.aws_iam_policy_document.etl_assume.json
}

data "aws_iam_policy_document" "etl" {
  statement {
    sid     = "ReadRawWriteCurated"
    actions = ["s3:GetObject", "s3:PutObject", "s3:ListBucket"]
    resources = [
      aws_s3_bucket.lake.arn,
      "${aws_s3_bucket.lake.arn}/*",
    ]
  }
}

resource "aws_iam_role_policy" "etl" {
  name   = "packline-etl-lake"
  role   = aws_iam_role.etl.id
  policy = data.aws_iam_policy_document.etl.json
}

data "aws_iam_policy_document" "analyst" {
  statement {
    sid     = "ReadMarts"
    actions = ["s3:GetObject", "s3:ListBucket"]
    resources = [
      aws_s3_bucket.lake.arn,
      "${aws_s3_bucket.lake.arn}/curated/marts/*",
    ]
  }

  statement {
    sid    = "DenyOpsAndRoster"
    effect = "Deny"
    actions = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.lake.arn}/curated/ops/*",
      "${aws_s3_bucket.lake.arn}/raw/roster/*",
    ]
  }
}

resource "aws_iam_policy" "analyst" {
  name_prefix = "packline-analyst-"
  policy      = data.aws_iam_policy_document.analyst.json
}

resource "aws_redshiftserverless_namespace" "packline" {
  namespace_name = "packline-warehouse"
  iam_roles      = [aws_iam_role.etl.arn]
}

resource "aws_redshiftserverless_workgroup" "packline" {
  namespace_name = aws_redshiftserverless_namespace.packline.namespace_name
  workgroup_name = "packline-warehouse"
  base_capacity  = var.redshift_base_capacity
}

resource "aws_cloudwatch_metric_alarm" "quarantine_rate" {
  alarm_name          = "packline-quarantine-rate"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "QuarantineRate"
  namespace           = "Packline/ETL"
  period              = 300
  statistic           = "Average"
  threshold           = 0.05
  alarm_description   = "Quarantine rate exceeded the data-quality threshold."
}
