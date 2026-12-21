output "workgroup_name" {
  description = "Name of the private Redshift Serverless workgroup."
  value       = aws_redshiftserverless_workgroup.warehouse.workgroup_name
}

output "namespace_name" {
  description = "Redshift Serverless namespace name."
  value       = aws_redshiftserverless_namespace.warehouse.namespace_name
}

output "workgroup_endpoint" {
  description = "Private Redshift workgroup endpoint address."
  value       = aws_redshiftserverless_workgroup.warehouse.endpoint[0].address
}

output "database_name" {
  description = "Initial Redshift database name."
  value       = var.database_name
}

output "admin_password_secret_arn" {
  description = "Secrets Manager ARN for the AWS-managed Redshift administrator password."
  value       = aws_redshiftserverless_namespace.warehouse.admin_password_secret_arn
}

output "dbt_runner_security_group_id" {
  description = "Security group to attach to the on-demand dbt Fargate task."
  value       = aws_security_group.dbt_runner.id
}

output "raw_bucket_name" {
  description = "Project raw-data bucket available to Redshift for snapshot loading."
  value       = local.raw_bucket_name
}

output "ecs_cluster_name" {
  description = "ECS cluster for on-demand dbt Fargate tasks."
  value       = aws_ecs_cluster.dbt_runner.name
}

output "ecs_task_definition_arn" {
  description = "Fargate task definition ARN; the runner image must be pushed before launching tasks."
  value       = aws_ecs_task_definition.dbt_runner.arn
}

output "ecr_repository_url" {
  description = "ECR repository URL for the dbt runner image."
  value       = aws_ecr_repository.dbt_runner.repository_url
}

output "github_actions_ecr_publish_role_arn" {
  description = "OIDC role trusted by the main branch of dzumii/cdeBite to publish the dbt runner image."
  value       = aws_iam_role.github_actions_ecr_publish.arn
}

output "dbt_runner_task_role_name" {
  description = "IAM role name mapped to the Redshift IAM database user."
  value       = aws_iam_role.dbt_runner_task.name
}

output "redshift_copy_role_arn" {
  description = "IAM role Redshift assumes to read staged Parquet files from S3."
  value       = aws_iam_role.redshift_s3_read.arn
}

output "warehouse_subnet_ids" {
  description = "Default VPC subnets used for the workgroup and Fargate tasks."
  value       = data.aws_subnets.default.ids
}
