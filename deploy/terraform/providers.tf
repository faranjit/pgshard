provider "aws" {
  region = var.region

  # Every resource gets these, so Cost Explorer and the destroy check in the
  # README can find everything this stack made.
  default_tags {
    tags = {
      project    = "pgshard"
      managed-by = "terraform"
    }
  }
}
