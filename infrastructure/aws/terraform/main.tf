locals {
  parquet_input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
  parquet_output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
  parquet_serde         = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"

  tables = {
    order_metrics = [
      { name = "window_start", type = "timestamp" },
      { name = "window_end", type = "timestamp" },
      { name = "currency", type = "string" },
      { name = "order_event_count", type = "bigint" },
      { name = "created_order_count", type = "bigint" },
      { name = "completed_order_count", type = "bigint" },
      { name = "revenue", type = "decimal(22,2)" },
      { name = "average_order_value", type = "decimal(16,6)" },
      { name = "aggregated_at", type = "timestamp" },
    ]
    order_status_distribution = [
      { name = "window_start", type = "timestamp" },
      { name = "window_end", type = "timestamp" },
      { name = "currency", type = "string" },
      { name = "order_status", type = "string" },
      { name = "status_event_count", type = "bigint" },
      { name = "aggregated_at", type = "timestamp" },
    ]
  }
}

resource "aws_s3_bucket" "analytics" {
  bucket = var.bucket_name
}

resource "aws_s3_bucket_public_access_block" "analytics" {
  bucket = aws_s3_bucket.analytics.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "analytics" {
  bucket = aws_s3_bucket.analytics.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "analytics" {
  bucket = aws_s3_bucket.analytics.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_policy" "require_tls" {
  bucket = aws_s3_bucket.analytics.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource = [
        aws_s3_bucket.analytics.arn,
        "${aws_s3_bucket.analytics.arn}/*",
      ]
      Condition = {
        Bool = { "aws:SecureTransport" = "false" }
      }
    }]
  })
}

resource "aws_glue_catalog_database" "analytics" {
  name        = var.glue_database_name
  description = "Gold commerce analytics produced by the local Spark pipeline."
}

resource "aws_glue_catalog_table" "gold" {
  for_each = local.tables

  database_name = aws_glue_catalog_database.analytics.name
  name          = each.key
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    classification                         = "parquet"
    "projection.enabled"                   = "true"
    "projection.window_date.type"          = "date"
    "projection.window_date.format"        = "yyyy-MM-dd"
    "projection.window_date.range"         = "2020-01-01,NOW"
    "projection.window_date.interval"      = "1"
    "projection.window_date.interval.unit" = "DAYS"
    "storage.location.template"            = "s3://${aws_s3_bucket.analytics.id}/gold/${each.key}/window_date=$${window_date}/"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.analytics.id}/gold/${each.key}/"
    input_format  = local.parquet_input_format
    output_format = local.parquet_output_format

    dynamic "columns" {
      for_each = each.value
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }

    ser_de_info {
      serialization_library = local.parquet_serde
    }
  }

  partition_keys {
    name = "window_date"
    type = "string"
  }
}

resource "aws_athena_workgroup" "analytics" {
  name = var.athena_workgroup_name

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.analytics.id}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
