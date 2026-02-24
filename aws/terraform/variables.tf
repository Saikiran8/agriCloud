variable "project_name" {
  description = "Project prefix for AWS resources"
  type        = string
  default     = "agricloud"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

variable "aws_region" {
  description = "AWS region"
  type        = string
  default     = "us-west-2"
}

variable "batch_max_vcpus" {
  description = "Max vCPUs for Batch compute environment"
  type        = number
  default     = 256
}

variable "container_image" {
  description = "Full ECR image URI with tag for Batch jobs"
  type        = string
}

