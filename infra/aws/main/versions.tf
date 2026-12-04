# Main stack: network, EC2 and delivery (RDS arrives with AWS-5). Created with `make aws-up`
# and destroyed with `make aws-down` in every session; the base stack stays.

terraform {
  required_version = "= 1.17.3"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.73.0"
    }
  }

  # bucket and profile come from backend.hcl (gitignored: the bucket name holds the account ID):
  #   terraform init -backend-config=backend.hcl
  backend "s3" {
    key          = "main/terraform.tfstate"
    region       = "eu-central-1"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region  = var.region
  profile = var.profile
  default_tags {
    tags = {
      project    = "base-usdc-stream"
      managed_by = "terraform"
      stack      = "main"
    }
  }
}

data "aws_caller_identity" "current" {}
