variable "region" {
  description = "AWS region for every resource. The state bucket is fixed in versions.tf."
  type        = string
  default     = "eu-central-1"
}

variable "ami_id" {
  description = <<-EOT
    Ubuntu 24.04 amd64 AMI for the node. Pinned so a new Canonical image does
    not replace the node on the next apply. To move to a newer one,
    read /aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id
    from SSM Parameter Store and replace the node on purpose.
  EOT
  type        = string
  default     = "ami-097e7218dec2c9c44" # ubuntu-noble-24.04-amd64-server-20261205

  validation {
    condition     = can(regex("^ami-[0-9a-f]{8,17}$", var.ami_id))
    error_message = "ami_id must look like ami-0123456789abcdef0."
  }
}

variable "node_count" {
  description = "Number of nodes. Each is a separate single-node k3s server; only 1 is tested."
  type        = number
  default     = 1
}
