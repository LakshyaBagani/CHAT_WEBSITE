output "run_id" {
  value = var.run_id
}

output "expires_at" {
  value = var.expires_at
}

output "function" {
  value = aws_lambda_function.guard.function_name
}

output "artifact_bucket" {
  value = aws_s3_bucket.artifacts.id
}
