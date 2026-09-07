variable "aws_region" {
  description = "AWS Region for the analytics resources."
  type        = string
  default     = "ap-northeast-1"
}

variable "bucket_name" {
  description = "Globally unique S3 bucket name for Gold data and Athena results."
  type        = string
}

variable "glue_database_name" {
  description = "Glue database queried by Athena."
  type        = string
  default     = "commerce_analytics"
}

variable "athena_workgroup_name" {
  description = "Athena workgroup used by the helper script."
  type        = string
  default     = "commerce-analytics"
}
