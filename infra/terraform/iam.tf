locals {
  principals     = { ingest = "lambda", control = "lambda", publish = "lambda", workflow = "states" }
  glue_resources = ["${local.catalog_arn}:catalog", "${local.catalog_arn}:database/${local.database}", "${local.catalog_arn}:table/${local.database}/*"]
  log_permissions = {
    for name, group in aws_cloudwatch_log_group.lambda : name => {
      Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${group.arn}:*"
    }
  }
  analyst_statements = [
    { Effect = "Allow", Action = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:GetWorkGroup"], Resource = aws_athena_workgroup.query["analyst"].arn },
    { Effect = "Allow", Action = "athena:GetDataCatalog", Resource = local.data_catalog },
    { Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables"], Resource = local.glue_resources },
    { Effect = "Allow", Action = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"], Resource = local.lake_arn },
    { Effect = "Allow", Action = "s3:GetObject", Resource = [for path in ["silver/*", "gold/*", "query-results/analyst/*"] : "${local.lake_arn}/${path}"] },
    { Effect = "Allow", Action = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"], Resource = "${local.lake_arn}/query-results/analyst/*" }
  ]
  policies = {
    ingest = [
      local.log_permissions.ingest,
      { Effect = "Allow", Action = "s3:ListBucket", Resource = local.lake_arn },
      { Effect = "Allow", Action = "s3:GetObject", Resource = [for path in ["bronze/*", "staging/*", "quarantine/*", "control/receipts/*"] : "${local.lake_arn}/${path}"] },
      { Effect = "Allow", Action = "s3:PutObject", Resource = [for path in ["staging/*", "quarantine/*", "control/receipts/*"] : "${local.lake_arn}/${path}"] },
      { Effect = "Allow", Action = ["sqs:GetQueueAttributes", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"], Resource = aws_sqs_queue.ingestion.arn },
      { Effect = "Allow", Action = "states:StartExecution", Resource = local.workflow_arn }
    ]
    control = [
      local.log_permissions.control,
      { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"], Resource = aws_dynamodb_table.runs.arn },
      { Effect = "Allow", Action = "s3:ListBucket", Resource = local.lake_arn },
      { Effect = "Allow", Action = "s3:GetObject", Resource = [for path in ["bronze/*/manifest.json", "control/receipts/*", "query-results/warehouse/*"] : "${local.lake_arn}/${path}"] },
      { Effect = "Allow", Action = "athena:GetQueryResults", Resource = aws_athena_workgroup.query["warehouse"].arn }
    ]
    workflow = [
      { Effect = "Allow", Action = "lambda:InvokeFunction", Resource = [for fn in ["control", "publish"] : "${local.base_arn}:lambda:${var.region}:${local.account}:function:${local.name}-${fn}"] },
      { Effect = "Allow", Action = ["athena:StartQueryExecution", "athena:GetQueryExecution"], Resource = aws_athena_workgroup.query["warehouse"].arn },
      { Effect = "Allow", Action = "athena:GetDataCatalog", Resource = local.data_catalog },
      { Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartition", "glue:GetPartitions", "glue:BatchGetPartition", "glue:CreatePartition", "glue:BatchCreatePartition", "glue:UpdateTable"], Resource = local.glue_resources },
      { Effect = "Allow", Action = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"], Resource = local.lake_arn },
      { Effect = "Allow", Action = "s3:GetObject", Resource = [for path in ["staging/*", "quarantine/*", "silver/*", "gold/*", "query-results/warehouse/*"] : "${local.lake_arn}/${path}"] },
      { Effect = "Allow", Action = ["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"], Resource = [for path in ["silver/*", "gold/*", "query-results/warehouse/*"] : "${local.lake_arn}/${path}"] }
    ]
    publish = concat(local.analyst_statements, [
      local.log_permissions.publish,
      { Effect = "Allow", Action = ["glue:GetPartition", "glue:GetPartitions", "glue:BatchGetPartition"], Resource = local.glue_resources },
      { Effect = "Allow", Action = "s3:GetObject", Resource = "${local.lake_arn}/quarantine/*" },
      { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:UpdateItem"], Resource = aws_dynamodb_table.runs.arn },
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject"], Resource = "${local.lake_arn}/control/dashboard/*" },
      { Effect = "Allow", Action = "s3:GetObject", Resource = "${local.lake_arn}/bronze/*/manifest.json" }
      ], [
      for bucket in aws_s3_bucket.web : { Effect = "Allow", Action = "s3:ListBucket", Resource = bucket.arn }
      ], [
      for bucket in aws_s3_bucket.web : { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject"], Resource = "${bucket.arn}/latest.json" }
    ])
  }
}

resource "aws_iam_role" "pipeline" {
  for_each = local.principals
  name     = "${local.name}-${each.key}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [merge({
      Effect = "Allow", Principal = { Service = "${each.value}.amazonaws.com" }, Action = "sts:AssumeRole"
      }, each.key == "workflow" ? {
      Condition = { ArnEquals = { "aws:SourceArn" = local.workflow_arn }, StringEquals = { "aws:SourceAccount" = local.account } }
    } : {})]
  })
}

resource "aws_iam_role_policy" "pipeline" {
  for_each = local.principals
  name     = each.key
  role     = aws_iam_role.pipeline[each.key].id
  policy   = jsonencode({ Version = "2012-10-17", Statement = local.policies[each.key] })
}

resource "aws_iam_policy" "analyst" {
  name   = "${local.name}-analyst"
  policy = jsonencode({ Version = "2012-10-17", Statement = local.analyst_statements })
}

resource "aws_iam_role" "analyst" {
  count = var.trusted_analyst_role_arn == null ? 0 : 1
  name  = "${local.name}-analyst"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { AWS = var.trusted_analyst_role_arn }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "analyst" {
  count      = var.trusted_analyst_role_arn == null ? 0 : 1
  role       = aws_iam_role.analyst[0].name
  policy_arn = aws_iam_policy.analyst.arn
}
