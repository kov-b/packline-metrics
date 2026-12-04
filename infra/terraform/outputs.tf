output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "redshift_workgroup" {
  value = aws_redshiftserverless_workgroup.packline.workgroup_name
}

output "analyst_policy_arn" {
  value = aws_iam_policy.analyst.arn
}
