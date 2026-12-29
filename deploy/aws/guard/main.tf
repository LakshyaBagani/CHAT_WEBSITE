# The dead-man switch. It is a stack of its own and is created first, so that it
# exists before anything that costs money, and works without the test machines
# and without the operator's computer.

locals {
  project = "chat-load-test"
  name    = "chat-load-test-guard"
  # The policy that limits the roles, if there is one.
  boundary = var.permissions_boundary == null ? null : "arn:aws:iam::${var.account_id}:policy/${var.permissions_boundary}"
  # The same condition for every deletion: both tags, exactly.
  only_this_run = {
    StringEquals = {
      "aws:ResourceTag/project" = local.project
      "aws:ResourceTag/run_id"  = var.run_id
    }
  }
}

data "archive_file" "guard" {
  type        = "zip"
  source_file = "${path.module}/lambda/guard.py"
  output_path = "${path.module}/.terraform/guard.zip"
}

resource "aws_lambda_function" "guard" {
  function_name    = local.name
  description      = "Deletes everything of run ${var.run_id} from ${var.expires_at} on"
  filename         = data.archive_file.guard.output_path
  source_code_hash = data.archive_file.guard.output_base64sha256
  handler          = "guard.handler"
  runtime          = "python3.13"
  architectures    = ["arm64"]
  role             = aws_iam_role.guard.arn
  timeout          = 240 # less than the 5 minutes between two rounds
  memory_size      = 256
  environment {
    variables = {
      PROJECT    = local.project
      RUN_ID     = var.run_id
      EXPIRES_AT = var.expires_at
    }
  }
  # Without its permissions and its log it would be there but not work.
  depends_on = [aws_iam_role_policy.guard, aws_cloudwatch_log_group.guard]
}

resource "aws_cloudwatch_log_group" "guard" {
  name              = "/aws/lambda/${local.name}"
  retention_in_days = 7
}

resource "aws_scheduler_schedule" "expiry" {
  name                = local.name
  description         = "Every 5 minutes from the expiry of run ${var.run_id} on, until this stack is removed"
  schedule_expression = "rate(5 minutes)"
  start_date          = var.expires_at
  flexible_time_window {
    mode = "OFF"
  }
  target {
    arn      = aws_lambda_function.guard.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ mode = "delete" })
    retry_policy {
      maximum_event_age_in_seconds = 300
      maximum_retry_attempts       = 3
    }
  }
  depends_on = [aws_iam_role_policy.scheduler]
}

# ---- Who may do what ----

resource "aws_iam_role" "guard" {
  name                 = local.name
  path                 = "/chat-load-test/"
  permissions_boundary = local.boundary
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "guard" {
  name = "delete-one-run"
  role = aws_iam_role.guard.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "Look"
        Effect = "Allow"
        Action = [
          "ec2:DescribeInstances", "ec2:DescribeVolumes", "ec2:DescribeAddresses", "ec2:DescribeVpcEndpoints",
          "rds:DescribeDBInstances", "rds:ListTagsForResource",
          "elasticache:DescribeReplicationGroups", "elasticache:ListTagsForResource",
        ]
        Resource = "*"
      },
      {
        Sid       = "DeleteMachines"
        Effect    = "Allow"
        Action    = ["ec2:TerminateInstances", "ec2:DeleteVolume", "ec2:ReleaseAddress", "ec2:DeleteVpcEndpoints"]
        Resource  = [for kind in ["instance", "volume", "elastic-ip", "vpc-endpoint"] : "arn:aws:ec2:${var.region}:${var.account_id}:${kind}/*"]
        Condition = local.only_this_run
      },
      {
        Sid    = "DeleteDatabases"
        Effect = "Allow"
        Action = ["rds:DeleteDBInstance", "rds:DeleteDBInstanceAutomatedBackup"]
        Resource = [
          "arn:aws:rds:${var.region}:${var.account_id}:db:*",
          "arn:aws:rds:${var.region}:${var.account_id}:auto-backup:*",
        ]
        Condition = local.only_this_run
      },
      {
        Sid       = "DeleteCaches"
        Effect    = "Allow"
        Action    = "elasticache:DeleteReplicationGroup"
        Resource  = "arn:aws:elasticache:${var.region}:${var.account_id}:replicationgroup:*"
        Condition = local.only_this_run
      },
      {
        Sid      = "Log"
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.guard.arn}:*"
      },
    ]
  })
}

resource "aws_iam_role" "scheduler" {
  name                 = "${local.name}-schedule"
  path                 = "/chat-load-test/"
  permissions_boundary = local.boundary
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "scheduler.amazonaws.com" }
      Condition = { StringEquals = { "aws:SourceAccount" = var.account_id } }
    }]
  })
}

resource "aws_iam_role_policy" "scheduler" {
  name = "start-the-guard"
  role = aws_iam_role.scheduler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "lambda:InvokeFunction"
      Resource = aws_lambda_function.guard.arn
    }]
  })
}
