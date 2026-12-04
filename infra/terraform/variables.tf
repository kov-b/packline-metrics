variable "aws_region" {
  type    = string
  default = "us-west-2"
}

variable "redshift_base_capacity" {
  type        = number
  description = "Redshift Serverless base capacity in RPUs."
  default     = 8
}
