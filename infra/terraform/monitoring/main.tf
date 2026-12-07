terraform {
  required_version = "~> 1.13.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.5.0"
    }
  }
  backend "s3" {
    encrypt      = true
    use_lockfile = true
  }
}

variable "account" {
  type = string
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account))
    error_message = "Enter the expected 12-digit AWS account ID."
  }
}

variable "run_id" {
  type = string
  validation {
    condition     = can(regex("^[a-z0-9]{6,16}$", var.run_id))
    error_message = "Run ID must contain 6 to 16 lowercase letters or digits."
  }
}

provider "aws" {
  region              = "us-east-2"
  allowed_account_ids = [var.account]
}

locals {
  name    = "mobility-lab12-${var.run_id}"
  machine = "arn:aws:states:us-east-2:${var.account}:stateMachine:${local.name}-workflow"
  tags    = { project = "mobility-data-space", environment = "lab", lab = "12", "run-id" = var.run_id }

  alarms = {
    failures = {
      namespace = "AWS/States", metric = "ExecutionsFailed", statistic = "Sum"
      threshold = 1, operator = "GreaterThanOrEqualToThreshold", dimensions = { StateMachineArn = local.machine }
    }
    latency = {
      namespace = "AWS/States", metric = "ExecutionTime", statistic = "Maximum"
      threshold = 300000, operator = "GreaterThanThreshold", dimensions = { StateMachineArn = local.machine }
    }
    quarantine = {
      namespace = "MobilityDataSpace/Lab12", metric = "QuarantinedRecords", statistic = "Maximum"
      threshold = 1, operator = "GreaterThanOrEqualToThreshold", dimensions = { RunId = var.run_id }
    }
  }
}

resource "aws_cloudwatch_log_group" "pipeline" {
  for_each = toset([
    "/aws/lambda/${local.name}-controller",
    "/aws-glue/lab12/${var.run_id}/error",
    "/aws-glue/lab12/${var.run_id}/output",
  ])
  name              = each.key
  retention_in_days = 7
  tags              = local.tags
}

resource "aws_cloudwatch_metric_alarm" "pipeline" {
  for_each            = local.alarms
  alarm_name          = "${local.name}-${each.key}"
  alarm_description   = "Mobility Data Space Lab 12 ${each.key}"
  namespace           = each.value.namespace
  metric_name         = each.value.metric
  statistic           = each.value.statistic
  comparison_operator = each.value.operator
  threshold           = each.value.threshold
  dimensions          = each.value.dimensions
  period              = 60
  evaluation_periods  = 1
  treat_missing_data  = "notBreaching"
  tags                = local.tags
}
