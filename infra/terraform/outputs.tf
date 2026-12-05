output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "redshift_workgroup" {
  value = aws_redshiftserverless_workgroup.packline.workgroup_name
}

output "analyst_policy_arn" {
  value = aws_iam_policy.analyst.arn
}

output "emr_application_id" {
  value = aws_emrserverless_application.spark.id
}

output "emr_job_role_arn" {
  value = aws_iam_role.emr_job.arn
}

output "glue_database" {
  value = aws_glue_catalog_database.packline.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.packline.name
}
