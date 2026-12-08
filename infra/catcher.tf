resource "aws_ecr_repository" "catcher" {
  name                 = "yyc-transit/catcher"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }
}

resource "aws_ecr_lifecycle_policy" "catcher" {
  repository = aws_ecr_repository.catcher.name
  policy     = local.ecr_lifecycle_policy
}

resource "aws_cloudwatch_log_group" "catcher" {
  name              = "/yyc-transit/catcher"
  retention_in_days = 90
}

resource "aws_ssm_parameter" "catcher_image_tag" {
  name        = "/yyc-transit/catcher/image-tag"
  description = "Currently deployed ECR image tag for catcher (updated by CD)."
  type        = "String"
  value       = var.catcher_initial_image_tag

  lifecycle {
    ignore_changes = [value]
  }
}

resource "aws_ecs_task_definition" "catcher" {
  family                   = "yyc-transit-catcher"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.ecs_executor.arn
  task_role_arn            = aws_iam_role.catcher_runner.arn
  skip_destroy             = true

  runtime_platform {
    cpu_architecture        = "ARM64"
    operating_system_family = "LINUX"
  }

  container_definitions = jsonencode([
    {
      name      = "catcher"
      image     = "${aws_ecr_repository.catcher.repository_url}:${aws_ssm_parameter.catcher_image_tag.value}"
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
          "awslogs-group"         = aws_cloudwatch_log_group.catcher.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "catcher"
        }
      }
    },
  ])
}

resource "aws_ecs_service" "catcher" {
  name                               = "yyc-transit-catcher"
  cluster                            = aws_ecs_cluster.main.id
  task_definition                    = aws_ecs_task_definition.catcher.arn
  desired_count                      = 1
  launch_type                        = "FARGATE"
  platform_version                   = "LATEST"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  availability_zone_rebalancing      = "DISABLED"

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets          = data.aws_subnets.default.ids
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = true
  }

  lifecycle {
    # CD updates the running task definition revision on deploys; don't fight it.
    ignore_changes = [task_definition]
  }
}
