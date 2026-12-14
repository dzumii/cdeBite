output "raw_bucket_name" {
  description = "Name of the private project-owned raw S3 bucket."
  value       = aws_s3_bucket.raw.bucket
}

output "raw_bucket_arn" {
  description = "ARN of the private project-owned raw S3 bucket."
  value       = aws_s3_bucket.raw.arn
}

output "raw_snapshot_writer_role_arn" {
  description = "ARN of the least-privilege role for publishing raw snapshots."
  value       = aws_iam_role.raw_snapshot_writer.arn
}
