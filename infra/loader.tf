locals {
  loader_sources = toset([
    "trip_updates",
    "vehicle_positions",
    "service_alerts",
    "transit_schedule",
  ])
}

resource "aws_ecr_repository" "loader" {
  name                 = "yyc-transit/loader"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }
}

resource "aws_ecr_lifecycle_policy" "loader" {
  repository = aws_ecr_repository.loader.name
  policy     = local.ecr_lifecycle_policy
}

resource "aws_cloudwatch_log_group" "loader" {
  name              = "/yyc-transit/loader"
  retention_in_days = 90
}

resource "aws_ssm_parameter" "loader_image_tag" {
  name        = "/yyc-transit/loader/image-tag"
  description = "Currently deployed ECR image tag for loader (updated by CD)."
  type        = "String"
  value       = var.loader_initial_image_tag

  lifecycle {
    ignore_changes = [value]
  }
}

resource "aws_ecs_task_definition" "loader" {
  family                   = "yyc-transit-loader"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = var.loader_cpu
  memory                   = var.loader_memory
  execution_role_arn       = aws_iam_role.ecs_executor.arn
  task_role_arn            = aws_iam_role.loader_runner.arn
  skip_destroy             = true

  runtime_platform {
    cpu_architecture        = "ARM64"
    operating_system_family = "LINUX"
  }

  container_definitions = jsonencode([
    {
      name      = "loader"
      image     = "${aws_ecr_repository.loader.repository_url}:${aws_ssm_parameter.loader_image_tag.value}"
      essential = true
      environment = [
        {
          name  = "S3_BUCKET_NAME"
          value = aws_s3_bucket.lake.bucket
        },
        {
          name  = "AWS_REGION"
          value = var.aws_region
        },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.loader.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "loader"
        }
      }
    },
  ])
}

# One daily EventBridge Schedule per source, sharing the single loader task
# definition and passing --source <feed> via containerOverrides.
resource "aws_scheduler_schedule" "loader" {
  for_each = local.loader_sources

  name                         = "yyc-transit-loader-${replace(each.key, "_", "-")}"
  group_name                   = aws_scheduler_schedule_group.main.name
  description                  = "Daily bronze and archive load for ${each.key}."
  schedule_expression          = "cron(15 0 * * ? *)"
  schedule_expression_timezone = "UTC"
  state                        = var.loader_schedules_enabled ? "ENABLED" : "DISABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_ecs_cluster.main.arn
    role_arn = aws_iam_role.loader_scheduler.arn

    ecs_parameters {
      task_definition_arn     = aws_ecs_task_definition.loader.arn_without_revision
      launch_type             = "FARGATE"
      platform_version        = "LATEST"
      task_count              = 1
      enable_ecs_managed_tags = true

      network_configuration {
        subnets          = data.aws_subnets.default.ids
        security_groups  = [aws_security_group.ecs_tasks.id]
        assign_public_ip = true
      }
    }

    input = jsonencode({
      containerOverrides = [
        {
          name    = "loader"
          command = ["--source", each.key]
        },
      ]
    })

    retry_policy {
      maximum_event_age_in_seconds = 86400
      maximum_retry_attempts       = 0
    }
  }
}
