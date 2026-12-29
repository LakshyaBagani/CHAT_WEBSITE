terraform {
  required_version = ">= 1.11"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.7"
    }
    tls = {
      source  = "hashicorp/tls"
      version = "~> 4.1"
    }
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
  # When a zone has no machines left, the provider only waits and asks again. With
  # its 25 times that takes over an hour and no message says why. 9 are some minutes.
  max_retries = 9
  default_tags {
    tags = local.tags
  }
}
