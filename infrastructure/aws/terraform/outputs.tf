output "bucket_name" {
  value = aws_s3_bucket.analytics.id
}

output "glue_database_name" {
  value = aws_glue_catalog_database.analytics.name
}

output "athena_workgroup_name" {
  value = aws_athena_workgroup.analytics.name
}
