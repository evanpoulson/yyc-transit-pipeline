output "lake_bucket" {
  description = "S3 data-lake bucket name."
  value       = aws_s3_bucket.lake.bucket
}

output "ecs_cluster_name" {
  description = "Shared ECS cluster name."
  value       = aws_ecs_cluster.main.name
}

output "catcher_ecr_url" {
  description = "ECR repository URL for catcher images."
  value       = aws_ecr_repository.catcher.repository_url
}

output "loader_ecr_url" {
  description = "ECR repository URL for loader images."
  value       = aws_ecr_repository.loader.repository_url
}

output "loader_task_definition" {
  description = "Loader ECS task definition family ARN (without revision)."
  value       = aws_ecs_task_definition.loader.arn_without_revision
}

output "loader_schedules" {
  description = "EventBridge schedule ARNs for each loader source."
  value       = { for k, v in aws_scheduler_schedule.loader : k => v.arn }
}
