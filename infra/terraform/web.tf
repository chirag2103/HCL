resource "aws_s3_bucket" "web" {
  count  = var.dashboard_enabled ? 1 : 0
  bucket = "${local.bucket_name}-web"
}

resource "aws_s3_bucket_public_access_block" "web" {
  count                   = var.dashboard_enabled ? 1 : 0
  bucket                  = aws_s3_bucket.web[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "web" {
  count  = var.dashboard_enabled ? 1 : 0
  bucket = aws_s3_bucket.web[0].id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_cloudfront_origin_access_control" "web" {
  count                             = local.cloudfront_dashboard ? 1 : 0
  name                              = local.name
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

resource "aws_cloudfront_distribution" "web" {
  count               = local.cloudfront_dashboard ? 1 : 0
  enabled             = true
  default_root_object = "index.html"
  price_class         = "PriceClass_All"
  wait_for_deployment = false
  origin {
    domain_name              = aws_s3_bucket.web[0].bucket_regional_domain_name
    origin_id                = "dashboard"
    origin_access_control_id = aws_cloudfront_origin_access_control.web[0].id
  }
  default_cache_behavior {
    target_origin_id       = "dashboard"
    allowed_methods        = ["GET", "HEAD"]
    cached_methods         = ["GET", "HEAD"]
    viewer_protocol_policy = "redirect-to-https"
    cache_policy_id        = "4135ea2d-6df8-44a3-9df3-4b5a84be39ad"
    compress               = true
  }
  restrictions {
    geo_restriction {
      restriction_type = "none"
    }
  }
  viewer_certificate {
    cloudfront_default_certificate = true
  }
}

resource "aws_s3_bucket_policy" "web" {
  count  = local.cloudfront_dashboard ? 1 : 0
  bucket = aws_s3_bucket.web[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow", Principal = { Service = "cloudfront.amazonaws.com" }, Action = "s3:GetObject"
      Resource  = [for file in local.dashboard_keys : "${aws_s3_bucket.web[0].arn}/${file}"]
      Condition = { StringEquals = { "AWS:SourceArn" = aws_cloudfront_distribution.web[0].arn } }
    }]
  })
}

resource "aws_s3_object" "web" {
  for_each      = var.dashboard_enabled ? local.dashboard_assets : {}
  bucket        = aws_s3_bucket.web[0].id
  key           = each.key
  source        = "${path.module}/../../dashboard/${each.key}"
  source_hash   = filemd5("${path.module}/../../dashboard/${each.key}")
  content_type  = each.value
  cache_control = "public, max-age=30"
}
locals {
  cloudfront_dashboard = var.dashboard_enabled && var.dashboard_host == "cloudfront"
  lambda_dashboard     = var.dashboard_enabled && var.dashboard_host == "lambda"
  dashboard_assets = {
    "index.html" = "text/html; charset=utf-8"
    "app.js"     = "application/javascript; charset=utf-8"
    "styles.css" = "text/css; charset=utf-8"
  }
  dashboard_keys = concat(keys(local.dashboard_assets), ["latest.json", "verification.json"])
}


data "archive_file" "dashboard" {
  count       = local.lambda_dashboard ? 1 : 0
  type        = "zip"
  source_file = "${path.module}/../../src/chronosledger/web.py"
  output_path = "${path.module}/../../.build/dashboard.zip"
}

resource "aws_cloudwatch_log_group" "dashboard" {
  count             = local.lambda_dashboard ? 1 : 0
  name              = "/aws/lambda/${local.name}-dashboard"
  retention_in_days = 14
}

resource "aws_iam_role" "dashboard" {
  count = local.lambda_dashboard ? 1 : 0
  name  = "${local.name}-dashboard"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy" "dashboard" {
  count = local.lambda_dashboard ? 1 : 0
  name  = "public-dashboard-read"
  role  = aws_iam_role.dashboard[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.dashboard[0].arn}:*" },
      { Effect = "Allow", Action = "s3:GetObject", Resource = [for key in local.dashboard_keys : "${aws_s3_bucket.web[0].arn}/${key}"] }
    ]
  })
}

resource "aws_lambda_function" "dashboard" {
  count            = local.lambda_dashboard ? 1 : 0
  function_name    = "${local.name}-dashboard"
  role             = aws_iam_role.dashboard[0].arn
  runtime          = "python3.13"
  handler          = "web.handler"
  memory_size      = 128
  timeout          = 5
  filename         = data.archive_file.dashboard[0].output_path
  source_code_hash = data.archive_file.dashboard[0].output_base64sha256
  environment {
    variables = { DASHBOARD_BUCKET = aws_s3_bucket.web[0].id }
  }
  depends_on = [aws_iam_role_policy.dashboard]
}

resource "aws_lambda_function_url" "dashboard" {
  count              = local.lambda_dashboard ? 1 : 0
  function_name      = aws_lambda_function.dashboard[0].function_name
  authorization_type = "NONE"
}
