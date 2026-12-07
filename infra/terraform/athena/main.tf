terraform {
  required_version = "~> 1.13.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.5.0"
    }
  }
}

variable "account" { type = string }
variable "name" { type = string }
variable "description" { type = string }
variable "output_location" { type = string }
variable "scan_cutoff" { type = number }
variable "tags" { type = map(string) }

provider "aws" {
  region              = "us-east-2"
  allowed_account_ids = [var.account]
}

resource "aws_athena_workgroup" "publisher" {
  name        = var.name
  description = var.description
  state       = "ENABLED"
  tags        = var.tags

  configuration {
    bytes_scanned_cutoff_per_query     = var.scan_cutoff
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location       = var.output_location
      expected_bucket_owner = var.account
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }

  lifecycle {
    prevent_destroy = true
  }
}
