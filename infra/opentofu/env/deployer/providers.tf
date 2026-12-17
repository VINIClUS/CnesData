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

# Delivery created the API identity untagged; default tags would turn its import into an update.
provider "aws" {
  alias  = "identity"
  region = "us-east-2"
}
