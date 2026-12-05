variable "aws_region" {
  type    = string
  default = "us-west-2"
}

variable "redshift_base_capacity" {
  type        = number
  description = "Redshift Serverless base capacity in RPUs."
  default     = 8
}

variable "emr_release_label" {
  type        = string
  description = "EMR Serverless release (Spark 3.5 on emr-7.x)."
  default     = "emr-7.5.0"
}

variable "emr_max_vcpu" {
  type        = string
  description = "Upper bound on EMR Serverless vCPU, which also caps cost."
  default     = "16 vCPU"
}

variable "emr_max_memory" {
  type    = string
  default = "64 GB"
}

variable "alert_email" {
  type        = string
  description = "Email for the quarantine alarm and the budget alert. Empty skips both."
  default     = ""
}

variable "monthly_budget_usd" {
  type    = string
  default = "20"
}
