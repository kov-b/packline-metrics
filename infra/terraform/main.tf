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

  default_tags {
    tags = {
      Project = "packline-metrics"
    }
  }
}

resource "aws_s3_bucket" "lake" {
  bucket_prefix = "packline-lake-"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Redshift Serverless assumes this role for COPY from the curated marts.
data "aws_iam_policy_document" "etl_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "etl" {
  name_prefix        = "packline-etl-"
  assume_role_policy = data.aws_iam_policy_document.etl_assume.json
}

data "aws_iam_policy_document" "etl" {
  statement {
    sid     = "ReadCuratedMarts"
    actions = ["s3:GetObject", "s3:ListBucket"]
    resources = [
      aws_s3_bucket.lake.arn,
      "${aws_s3_bucket.lake.arn}/curated/marts/*",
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
    sid     = "DenyOpsSilverAndRaw"
    effect  = "Deny"
    actions = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.lake.arn}/curated/ops/*",
      "${aws_s3_bucket.lake.arn}/curated/silver/*",
      "${aws_s3_bucket.lake.arn}/raw/*",
    ]
  }
}

resource "aws_iam_policy" "analyst" {
  name_prefix = "packline-analyst-"
  policy      = data.aws_iam_policy_document.analyst.json
}

resource "aws_redshiftserverless_namespace" "packline" {
  namespace_name       = "packline-warehouse"
  iam_roles            = [aws_iam_role.etl.arn]
  default_iam_role_arn = aws_iam_role.etl.arn
}

resource "aws_redshiftserverless_workgroup" "packline" {
  namespace_name      = aws_redshiftserverless_namespace.packline.namespace_name
  workgroup_name      = "packline-warehouse"
  base_capacity       = var.redshift_base_capacity
  publicly_accessible = false
}

resource "aws_sns_topic" "alerts" {
  name_prefix = "packline-alerts-"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# The quality gate publishes QuarantineRate when run with --publish-cloudwatch.
resource "aws_cloudwatch_metric_alarm" "quarantine_rate" {
  alarm_name          = "packline-quarantine-rate"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "QuarantineRate"
  namespace           = "Packline/ETL"
  period              = 300
  statistic           = "Maximum"
  threshold           = 0.05
  treat_missing_data  = "notBreaching"
  alarm_description   = "Quarantine rate exceeded the data-quality threshold."
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    Pipeline = "packline_daily"
  }
}

resource "aws_budgets_budget" "monthly" {
  count        = var.alert_email == "" ? 0 : 1
  name         = "packline-monthly"
  budget_type  = "COST"
  limit_amount = var.monthly_budget_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }
}
