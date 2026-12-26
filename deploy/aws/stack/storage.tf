# The files that the test users send. The bucket for images and evidence is in
# the guard stack.
#
# The Media service has the names of its two buckets, "media" and "transfer", in
# its code, and such names are long taken in S3. Its client puts the name into
# the path, so with this bucket's own host name as S3_ENDPOINT the two become
# folders: https://<this bucket>.s3.<region>.amazonaws.com/media/<key>. The name
# must not contain a dot, or its TLS certificate would not fit.

resource "aws_s3_bucket" "media" {
  bucket_prefix = "chat-load-test-media-"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "media" {
  bucket                  = aws_s3_bucket.media.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "media" {
  bucket = aws_s3_bucket.media.id
  rule {
    id     = "delete-after-a-day"
    status = "Enabled"
    filter {}
    expiration {
      days = 1
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

# Media signs with a fixed key pair (credentials.NewStaticV4 without a session
# token), so the role of the machine does not work for it. This login can do
# nothing except use this one bucket, from inside this network, until the end of
# the run.
resource "aws_iam_user" "media" {
  name                 = "${local.project}-media"
  path                 = "/chat-load-test/"
  permissions_boundary = local.boundary
}

resource "aws_iam_access_key" "media" {
  user = aws_iam_user.media.name
}

resource "aws_iam_user_policy" "media" {
  name = "media-files"
  user = aws_iam_user.media.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"]
        Resource  = aws_s3_bucket.media.arn
        Condition = local.media_only_here_and_now
      },
      {
        Effect    = "Allow"
        Action    = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource  = "${aws_s3_bucket.media.arn}/*"
        Condition = local.media_only_here_and_now
      },
    ]
  })
}

locals {
  media_only_here_and_now = {
    StringEquals = { "aws:SourceVpc" = aws_vpc.main.id }
    DateLessThan = { "aws:CurrentTime" = var.expires_at }
  }
}
