# One role for each kind of machine. Each may read the images, the start files
# and the secrets of its own kind. Only the control host may write, and only the
# evidence and the notes of this run.

data "aws_partition" "current" {}

locals {
  bucket_arn = "arn:${data.aws_partition.current.partition}:s3:::${var.artifact_bucket}"
  run_folder = "runs/${var.run_id}"
  # The policy that limits the roles and the login, if there is one.
  boundary = var.permissions_boundary == null ? null : "arn:${data.aws_partition.current.partition}:iam::${var.account_id}:policy/${var.permissions_boundary}"
}

resource "aws_iam_role" "machine" {
  for_each             = toset(local.machines)
  name                 = "${local.project}-${each.key}"
  path                 = "/chat-load-test/"
  permissions_boundary = local.boundary
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "machine" {
  for_each = toset(local.machines)
  name     = "artifacts"
  role     = aws_iam_role.machine[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [
        {
          Sid    = "Read"
          Effect = "Allow"
          Action = "s3:GetObject"
          Resource = [
            "${local.bucket_arn}/images/*",
            "${local.bucket_arn}/${local.run_folder}/fleet.json",
            "${local.bucket_arn}/${local.run_folder}/hosts/*",
            "${local.bucket_arn}/${local.run_folder}/state/*",
            "${local.bucket_arn}/${local.run_folder}/secrets/${each.key}/*",
          ]
        },
        {
          Sid      = "List"
          Effect   = "Allow"
          Action   = "s3:ListBucket"
          Resource = local.bucket_arn
          Condition = {
            StringLike = { "s3:prefix" = concat(
              ["${local.run_folder}/hosts/*", "${local.run_folder}/state/*", "${local.run_folder}/secrets/${each.key}/*"],
              each.key == "control" ? ["${local.run_folder}/evidence/*"] : [],
            ) }
          }
        },
      ],
      each.key != "control" ? [] : [
        {
          Sid      = "Write"
          Effect   = "Allow"
          Action   = ["s3:PutObject", "s3:AbortMultipartUpload"]
          Resource = ["${local.bucket_arn}/${local.run_folder}/evidence/*", "${local.bucket_arn}/${local.run_folder}/state/*"]
        },
      ],
    )
  })
}

resource "aws_iam_instance_profile" "machine" {
  for_each = toset(local.machines)
  name     = "${local.project}-${each.key}"
  path     = "/chat-load-test/"
  role     = aws_iam_role.machine[each.key].name
}
