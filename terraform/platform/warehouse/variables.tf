variable "project_name" {
  description = "Short lowercase project identifier used in resource names."
  type        = string
  default     = "cdebite"
}

variable "environment" {
  description = "Environment label attached to warehouse resources."
  type        = string
  default     = "dev"
}

variable "aws_region" {
  description = "AWS region for the warehouse."
  type        = string
  default     = "eu-central-1"
}

variable "database_name" {
  description = "Initial Redshift database name."
  type        = string
  default     = "cdebite"
}

variable "monthly_rpu_hour_limit" {
  description = "Monthly Redshift Serverless compute limit in RPU-hours."
  type        = number
  default     = 100

  validation {
    condition     = var.monthly_rpu_hour_limit > 0
    error_message = "monthly_rpu_hour_limit must be greater than zero."
  }
}

variable "tags" {
  description = "Additional tags applied to warehouse resources."
  type        = map(string)
  default     = {}
}
