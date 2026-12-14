variable "project_name" {
  description = "Short lowercase project identifier used in resource names."
  type        = string
  default     = "cdebite"

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{1,18}[a-z0-9]$", var.project_name))
    error_message = "project_name must be 3-20 lowercase letters, digits, or hyphens, and start/end with a letter or digit."
  }
}

variable "environment" {
  description = "Environment label attached to the bucket."
  type        = string
  default     = "dev"
}

variable "aws_region" {
  description = "AWS region for the raw bucket."
  type        = string
  default     = "eu-central-1"
}

variable "tags" {
  description = "Additional tags to apply to the raw bucket."
  type        = map(string)
  default     = {}
}

variable "raw_writer_trusted_principal_arn" {
  description = "IAM role ARN allowed to assume the raw snapshot writer role."
  type        = string
  default     = "arn:aws:iam::880425593325:role/aws-reserved/sso.amazonaws.com/eu-central-1/AWSReservedSSO_CDEBite-Terraform-Admin_68d6ad180d46ea49"

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:role/.+$", var.raw_writer_trusted_principal_arn))
    error_message = "raw_writer_trusted_principal_arn must be an IAM role ARN."
  }
}
