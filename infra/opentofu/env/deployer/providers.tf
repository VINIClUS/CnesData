locals {
  common_tags = {
    Project     = "cnesdata"
    Environment = "prod"
    ManagedBy   = "opentofu"
    Owner       = "vinisantana"
  }
}

provider "aws" {
  region = "us-east-2"

  default_tags {
    tags = local.common_tags
  }
}
