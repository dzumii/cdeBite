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
  description = "Environment label attached to the state bucket."
  type        = string
  default     = "dev"
}

variable "aws_region" {
  description = "AWS region for the Terraform state bucket."
  type        = string
  default     = "eu-central-1"
}

variable "tags" {
  description = "Additional tags to apply to the state bucket."
  type        = map(string)
  default     = {}
}
