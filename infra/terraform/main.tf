terraform {
  required_version = ">= 1.10, < 2.0"
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 6.0" }
    archive = { source = "hashicorp/archive", version = "~> 2.7" }
  }
  backend "s3" {}
}

variable "environment" {
  type    = string
  default = "portfolio"
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{0,10}$", var.environment))
    error_message = "Use 1 to 11 lowercase letters and digits, beginning with a letter."
  }
}
variable "region" {
  type    = string
  default = "ap-southeast-2"
}
variable "aws_profile" {
  type    = string
  default = null
}
variable "budget_email" {
  type    = string
  default = ""
}
variable "trusted_analyst_role_arn" {
  type    = string
  default = null
}
variable "dashboard_enabled" {
  type    = bool
  default = true
}
variable "dashboard_host" {
  type    = string
  default = "lambda"
  validation {
    condition     = contains(["lambda", "cloudfront"], var.dashboard_host)
    error_message = "Choose lambda or cloudfront for dashboard hosting."
  }
}

provider "aws" {
  region  = var.region
  profile = var.aws_profile
  default_tags {
    tags = { Project = "ChronosLedger", Environment = var.environment, ManagedBy = "Terraform" }
  }
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

locals {
  name             = "chronosledger-tf-${var.environment}"
  database         = "chronosledger_tf_${var.environment}"
  bucket_name      = "${local.name}-${data.aws_caller_identity.current.account_id}-${var.region}"
  partition        = data.aws_partition.current.partition
  account          = data.aws_caller_identity.current.account_id
  base_arn         = "arn:${local.partition}"
  workflow_arn     = "${local.base_arn}:states:${var.region}:${local.account}:stateMachine:${local.name}"
  catalog_arn      = "${local.base_arn}:glue:${var.region}:${local.account}"
  data_catalog     = "${local.base_arn}:athena:${var.region}:${local.account}:datacatalog/AwsDataCatalog"
  lake_arn         = aws_s3_bucket.lake.arn
  package_dir      = "${path.root}/../../.build/lambda"
  metric_namespace = "ChronosLedger/${local.name}"
  retention = {
    bronze    = ["bronze/", 30]
    receipts  = ["control/receipts/", 30]
    staging   = ["staging/", 7]
    results   = ["query-results/", 7]
    snapshots = ["control/dashboard/", 30]
  }
  workgroups = toset(["warehouse", "analyst"])
}

resource "aws_s3_bucket" "lake" {
  bucket = local.bucket_name
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  dynamic "rule" {
    for_each = local.retention
    content {
      id     = rule.key
      status = "Enabled"
      filter {
        prefix = rule.value[0]
      }
      expiration {
        days = rule.value[1]
      }
    }
  }
  rule {
    id     = "incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_s3_bucket_policy" "lake" {
  bucket = aws_s3_bucket.lake.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "RequireTls", Effect = "Deny", Principal = "*", Action = "s3:*"
        Resource  = [local.lake_arn, "${local.lake_arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      {
        Sid       = "RequireCreateOnlyBronze", Effect = "Deny", Principal = "*", Action = "s3:PutObject"
        Resource  = "${local.lake_arn}/bronze/*"
        Condition = { Null = { "s3:if-none-match" = "true" } }
      }
    ]
  })
}

resource "aws_sqs_queue" "dlq" {
  name                      = "${local.name}-dlq"
  sqs_managed_sse_enabled   = true
  message_retention_seconds = 1209600
}

resource "aws_sqs_queue" "ingestion" {
  name                       = "${local.name}-ingestion"
  sqs_managed_sse_enabled    = true
  visibility_timeout_seconds = 120
  message_retention_seconds  = 345600
  redrive_policy             = jsonencode({ deadLetterTargetArn = aws_sqs_queue.dlq.arn, maxReceiveCount = 5 })
}

resource "aws_sqs_queue_policy" "ingestion" {
  queue_url = aws_sqs_queue.ingestion.url
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow", Principal = { Service = "s3.amazonaws.com" }, Action = "sqs:SendMessage"
      Resource = aws_sqs_queue.ingestion.arn
      Condition = {
        ArnEquals    = { "aws:SourceArn" = local.lake_arn }
        StringEquals = { "aws:SourceAccount" = local.account }
      }
    }]
  })
}

resource "aws_s3_bucket_notification" "bronze" {
  bucket = aws_s3_bucket.lake.id
  queue {
    queue_arn     = aws_sqs_queue.ingestion.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "bronze/"
  }
  depends_on = [aws_sqs_queue_policy.ingestion]
}

resource "aws_dynamodb_table" "runs" {
  name         = "${local.name}-runs"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  attribute {
    name = "pk"
    type = "S"
  }
}

resource "aws_glue_catalog_database" "lake" {
  name = local.database
}

resource "aws_athena_workgroup" "query" {
  for_each = local.workgroups
  name     = "${local.name}-${each.key}"
  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1000000000
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.id}/query-results/${each.key}/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

data "archive_file" "lambda" {
  type        = "zip"
  source_dir  = local.package_dir
  output_path = "${path.root}/../../.build/chronosledger.zip"
  excludes    = ["**/__pycache__/**", "**/*.pyc"]
}

resource "aws_cloudwatch_log_group" "lambda" {
  for_each          = toset(["ingest", "control", "publish"])
  name              = "/aws/lambda/${local.name}-${each.key}"
  retention_in_days = 14
}

resource "aws_lambda_function" "pipeline" {
  for_each         = { ingest = 20, control = 30, publish = 180 }
  function_name    = "${local.name}-${each.key}"
  role             = aws_iam_role.pipeline[each.key].arn
  runtime          = "python3.13"
  handler          = "chronosledger.${each.key}.handler"
  memory_size      = 512
  timeout          = each.value
  filename         = data.archive_file.lambda.output_path
  source_code_hash = data.archive_file.lambda.output_base64sha256
  environment {
    variables = merge({
      LAKE_BUCKET      = aws_s3_bucket.lake.id
      METRIC_NAMESPACE = local.metric_namespace
      }, each.key == "ingest" ? {
      QUEUE_URL    = aws_sqs_queue.ingestion.url
      WORKFLOW_ARN = local.workflow_arn
      } : { RUN_TABLE = aws_dynamodb_table.runs.name },
      each.key == "publish" ? {
        DATABASE         = aws_glue_catalog_database.lake.name
        WORKGROUP        = aws_athena_workgroup.query["analyst"].name
        DASHBOARD_BUCKET = var.dashboard_enabled ? aws_s3_bucket.web[0].id : ""
      } : {}
    )
  }
  depends_on = [aws_iam_role_policy.pipeline, aws_cloudwatch_log_group.lambda]
}

resource "aws_lambda_event_source_mapping" "ingestion" {
  event_source_arn        = aws_sqs_queue.ingestion.arn
  function_name           = aws_lambda_function.pipeline["ingest"].arn
  batch_size              = 1
  function_response_types = ["ReportBatchItemFailures"]
}

resource "aws_sfn_state_machine" "warehouse" {
  name     = local.name
  role_arn = aws_iam_role.pipeline["workflow"].arn
  type     = "STANDARD"
  definition = jsonencode(merge(local.workflow, {
    States = merge(local.workflow.States, {
      for name, state in local.dashboard_states : name => state if var.dashboard_enabled
    })
  }))
}

locals {
  workflow = jsondecode(templatefile("${path.module}/../../statemachine/workflow.asl.json", {
    Partition          = local.partition
    ControlFunctionArn = aws_lambda_function.pipeline["control"].arn
    AthenaWorkGroup    = aws_athena_workgroup.query["warehouse"].name
    DatabaseName       = aws_glue_catalog_database.lake.name
  }))
  dashboard_states = merge({
    ProcessWarehouse = merge(local.workflow.States.ProcessWarehouse, { Next = "CaptureDashboard" })
    MarkSucceeded    = merge(local.workflow.States.MarkSucceeded, { Next = "PublishDashboard" })
    }, {
    for name, action in { CaptureDashboard = "capture", PublishDashboard = "promote" } : name => {
      Type                                 = "Task"
      Resource                             = "${local.base_arn}:states:::lambda:invoke"
      Parameters = {
        FunctionName = aws_lambda_function.pipeline["publish"].arn
        Payload      = { action = action, "run_id.$" = "$.run_id", "attempt.$" = "$.attempt" }
      }
      ResultPath = null
      Next       = action == "capture" ? "MarkSucceeded" : "Done"
      Retry = [{
        ErrorEquals     = ["Lambda.ServiceException", "Lambda.SdkClientException", "Lambda.TooManyRequestsException"]
        IntervalSeconds = 2
        MaxAttempts     = 3
        BackoffRate     = 2
      }]
      Catch = [{
        ErrorEquals = ["States.ALL"], ResultPath = "$.dashboard_failure"
        Next        = action == "capture" ? "MarkSucceeded" : "Done"
      }]
    }
  })
}

output "project" {
  value = {
    SchemaVersion       = 1
    Region              = var.region
    LakeBucket          = aws_s3_bucket.lake.id
    IngestionQueueUrl   = aws_sqs_queue.ingestion.url
    DeadLetterQueueUrl  = aws_sqs_queue.dlq.url
    WorkflowArn         = aws_sfn_state_machine.warehouse.arn
    AthenaWorkGroup     = aws_athena_workgroup.query["warehouse"].name
    AnalystWorkGroup    = aws_athena_workgroup.query["analyst"].name
    AnalystPolicyArn    = aws_iam_policy.analyst.arn
    AnalystRoleArn      = var.trusted_analyst_role_arn != null ? aws_iam_role.analyst[0].arn : null
    DatabaseName        = aws_glue_catalog_database.lake.name
    RunTableName        = aws_dynamodb_table.runs.name
    PublishFunction     = aws_lambda_function.pipeline["publish"].function_name
    DashboardBucket     = var.dashboard_enabled ? aws_s3_bucket.web[0].id : null
    DashboardUrl        = local.cloudfront_dashboard ? "https://${aws_cloudfront_distribution.web[0].domain_name}" : try(trimsuffix(aws_lambda_function_url.dashboard[0].function_url, "/"), null)
    OperationsDashboard = aws_cloudwatch_dashboard.operations.dashboard_name
  }
}
