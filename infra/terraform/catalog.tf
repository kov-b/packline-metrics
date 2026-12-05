# Glue Data Catalog (Hive-metastore compatible) tables over the published marts.
# Partition projection maps run_date to S3 paths, so no crawler or MSCK REPAIR is needed.
locals {
  mart_columns = {
    fact_machine_hour = [
      { name = "facility_id", type = "string" },
      { name = "line_id", type = "string" },
      { name = "machine_id", type = "string" },
      { name = "hour_ts", type = "timestamp" },
      { name = "total_units", type = "bigint" },
      { name = "defect_units", type = "bigint" },
      { name = "defect_events", type = "bigint" },
      { name = "downtime_sec", type = "double" },
      { name = "planned_sec", type = "double" },
      { name = "run_sec", type = "double" },
      { name = "availability", type = "double" },
      { name = "performance", type = "double" },
      { name = "quality", type = "double" },
      { name = "oee", type = "double" },
    ]
    fact_line_day = [
      { name = "event_date", type = "date" },
      { name = "facility_id", type = "string" },
      { name = "line_id", type = "string" },
      { name = "throughput_units", type = "bigint" },
      { name = "defect_units", type = "bigint" },
      { name = "defect_events", type = "bigint" },
      { name = "total_events", type = "bigint" },
    ]
  }
}

resource "aws_glue_catalog_database" "packline" {
  name        = "packline"
  description = "Published Packline OEE marts"
}

resource "aws_glue_catalog_table" "marts" {
  for_each      = local.mart_columns
  name          = each.key
  database_name = aws_glue_catalog_database.packline.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "EXTERNAL"                          = "TRUE"
    "classification"                    = "parquet"
    "projection.enabled"                = "true"
    "projection.run_date.type"          = "date"
    "projection.run_date.format"        = "yyyy-MM-dd"
    "projection.run_date.range"         = "2026-12-01,NOW"
    "projection.run_date.interval"      = "1"
    "projection.run_date.interval.unit" = "DAYS"
    "storage.location.template"         = "s3://${aws_s3_bucket.lake.bucket}/curated/marts/${each.key}/run_date=$${run_date}/"
  }

  partition_keys {
    name = "run_date"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.bucket}/curated/marts/${each.key}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = each.value
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}

resource "aws_athena_workgroup" "packline" {
  name          = "packline"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1073741824

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
    }
  }
}
