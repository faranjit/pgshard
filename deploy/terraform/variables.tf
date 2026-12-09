variable "region" {
  description = "AWS region for every resource. The state bucket is fixed in versions.tf."
  type        = string
  default     = "eu-central-1"
}
