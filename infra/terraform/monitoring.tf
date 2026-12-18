locals {
  alerts = var.budget_email == "" ? [] : [aws_sns_topic.alerts[0].arn]
  alarms = {
    dlq         = { namespace = "AWS/SQS", metric = "ApproximateNumberOfMessagesVisible", statistic = "Maximum", dimensions = { QueueName = aws_sqs_queue.dlq.name } }
    workflow    = { namespace = "AWS/States", metric = "ExecutionsFailed", statistic = "Sum", dimensions = { StateMachineArn = aws_sfn_state_machine.warehouse.arn } }
    publication = { namespace = local.metric_namespace, metric = "DashboardPublicationFailed", statistic = "Sum", dimensions = {} }
    publisher   = { namespace = "AWS/Lambda", metric = "Errors", statistic = "Sum", dimensions = { FunctionName = aws_lambda_function.pipeline["publish"].function_name } }
  }
  charts = [
    { title = "Rows processed and quarantined", stat = "Sum", metrics = [[local.metric_namespace, "RowsIngested"], [local.metric_namespace, "RowsQuarantined"]] },
    { title = "Ingestion backlog and dead-letter queue", stat = "Maximum", metrics = [["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", aws_sqs_queue.ingestion.name], ["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", aws_sqs_queue.dlq.name]] },
    { title = "Lambda errors", stat = "Sum", metrics = [for fn in aws_lambda_function.pipeline : ["AWS/Lambda", "Errors", "FunctionName", fn.function_name]] },
    { title = "Warehouse workflow outcomes", stat = "Sum", metrics = [for metric in ["ExecutionsSucceeded", "ExecutionsFailed", "ExecutionsAborted"] : ["AWS/States", metric, "StateMachineArn", aws_sfn_state_machine.warehouse.arn]] },
    { title = "Athena bytes scanned", stat = "Sum", metrics = [["AWS/Athena", "ProcessedBytes", "WorkGroup", aws_athena_workgroup.query["warehouse"].name]] },
    { title = "Batch duration", stat = "Maximum", metrics = [[local.metric_namespace, "BatchDurationMs"]] }
  ]
}

resource "aws_cloudwatch_dashboard" "operations" {
  dashboard_name = "${local.name}-operations"
  dashboard_body = jsonencode({
    widgets = [for index, chart in local.charts : {
      type       = "metric", x = (index % 2) * 12, y = floor(index / 2) * 6, width = 12, height = 6
      properties = { region = var.region, period = 60, view = "timeSeries", title = chart.title, stat = chart.stat, metrics = chart.metrics }
    }]
  })
}

resource "aws_cloudwatch_metric_alarm" "pipeline" {
  for_each            = local.alarms
  alarm_name          = "${local.name}-${each.key}"
  namespace           = each.value.namespace
  metric_name         = each.value.metric
  statistic           = each.value.statistic
  dimensions          = each.value.dimensions
  period              = 60
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.alerts
}

resource "aws_sns_topic" "alerts" {
  count = var.budget_email == "" ? 0 : 1
  name  = "${local.name}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.budget_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alerts[0].arn
  protocol  = "email"
  endpoint  = var.budget_email
}

resource "aws_budgets_budget" "monthly" {
  count        = var.budget_email == "" ? 0 : 1
  name         = "${local.name}-account-spend"
  budget_type  = "COST"
  limit_amount = "10"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  cost_types {
    include_credit = false
  }
  dynamic "notification" {
    for_each = toset([20, 50, 80])
    content {
      comparison_operator        = "GREATER_THAN"
      notification_type          = "ACTUAL"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      subscriber_email_addresses = [var.budget_email]
    }
  }
}
