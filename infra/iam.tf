# ------------------------------------------------------------------------------
# GitHub Actions OIDC Provider & Deploy Role
# ------------------------------------------------------------------------------

resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

resource "aws_iam_role" "github_deploy" {
  name        = "yyc-transit-github-deploy"
  description = "Deploy role the github CD pipeline will take on"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Federated = aws_iam_openid_connect_provider.github.arn
        }
        Action = "sts:AssumeRoleWithWebIdentity"
        Condition = {
          StringEquals = {
            "token.actions.githubusercontent.com:sub" = var.github_oidc_sub
            "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          }
        }
      },
    ]
  })
}

resource "aws_iam_role_policy" "github_deploy" {
  name = "yyc-transit-github-deployPolicy"
  role = aws_iam_role.github_deploy.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "EcrLogin"
        Effect   = "Allow"
        Action   = "ecr:GetAuthorizationToken"
        Resource = "*"
      },
      {
        Sid    = "EcrPush"
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability",
          "ecr:InitiateLayerUpload",
          "ecr:UploadLayerPart",
          "ecr:CompleteLayerUpload",
          "ecr:PutImage",
          "ecr:BatchGetImage",
          "ecr:DescribeImages",
        ]
        Resource = [
          aws_ecr_repository.catcher.arn,
          aws_ecr_repository.loader.arn,
        ]
      },
      {
        Sid    = "TaskDefinitions"
        Effect = "Allow"
        Action = [
          "ecs:RegisterTaskDefinition",
          "ecs:DescribeTaskDefinition",
        ]
        Resource = "*"
      },
      {
        Sid    = "PassTaskRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          aws_iam_role.catcher_runner.arn,
          aws_iam_role.loader_runner.arn,
          aws_iam_role.ecs_executor.arn,
        ]
        Condition = {
          StringEquals = {
            "iam:PassedToService" = "ecs-tasks.amazonaws.com"
          }
        }
      },
      {
        Sid    = "DeployCatcherService"
        Effect = "Allow"
        Action = [
          "ecs:UpdateService",
          "ecs:DescribeServices",
        ]
        Resource = aws_ecs_service.catcher.id
      },
      {
        Sid    = "UpdateLoaderSchedules"
        Effect = "Allow"
        Action = [
          "scheduler:GetSchedule",
          "scheduler:UpdateSchedule",
        ]
        Resource = "arn:aws:scheduler:${var.aws_region}:${data.aws_caller_identity.current.account_id}:schedule/${aws_scheduler_schedule_group.main.name}/yyc-transit-loader-*"
      },
      {
        Sid      = "PassSchedulerRole"
        Effect   = "Allow"
        Action   = "iam:PassRole"
        Resource = aws_iam_role.loader_scheduler.arn
        Condition = {
          StringEquals = {
            "iam:PassedToService" = "scheduler.amazonaws.com"
          }
        }
      },
    ]
  })
}

# ------------------------------------------------------------------------------
# Shared ECS Task Execution Role (pulls ECR images & writes CloudWatch logs)
# ------------------------------------------------------------------------------

resource "aws_iam_role" "ecs_executor" {
  name        = "yyc-transit-ecs-executor"
  description = "Executor for all YYC Transit project ECS tasks"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = ""
        Effect = "Allow"
        Principal = {
          Service = "ecs-tasks.amazonaws.com"
        }
        Action = "sts:AssumeRole"
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_executor" {
  role       = aws_iam_role.ecs_executor.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# ------------------------------------------------------------------------------
# Catcher Task Role (writes raw snapshots to S3)
# ------------------------------------------------------------------------------

resource "aws_iam_role" "catcher_runner" {
  name        = "yyc-transit-catcher-runner"
  description = "Role that allows the YYC Transit project catcher to run and write to s3"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = ""
        Effect = "Allow"
        Principal = {
          Service = "ecs-tasks.amazonaws.com"
        }
        Action = "sts:AssumeRole"
      },
    ]
  })
}

resource "aws_iam_role_policy" "catcher_runner" {
  name = "yyc-transit-catcher-runnerPolicy"
  role = aws_iam_role.catcher_runner.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "WriteRawSnapshots"
        Effect   = "Allow"
        Action   = "s3:PutObject"
        Resource = "${aws_s3_bucket.lake.arn}/raw/*"
      },
    ]
  })
}

# ------------------------------------------------------------------------------
# Loader Task Role (reads raw/, writes bronze/ and archive/)
# ------------------------------------------------------------------------------

resource "aws_iam_role" "loader_runner" {
  name        = "yyc-transit-loader-runner"
  description = "Role that allows YYC Transit bronze loaders to read raw and write bronze/archive objects in S3"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Service = "ecs-tasks.amazonaws.com"
        }
        Action = "sts:AssumeRole"
      },
    ]
  })
}

resource "aws_iam_role_policy" "loader_runner" {
  name = "yyc-transit-loader-runnerPolicy"
  role = aws_iam_role.loader_runner.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListLakeBucket"
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = aws_s3_bucket.lake.arn
      },
      {
        Sid      = "ReadRawObjects"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${aws_s3_bucket.lake.arn}/raw/*"
      },
      {
        Sid    = "WriteBronzeAndArchiveObjects"
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:AbortMultipartUpload",
        ]
        Resource = [
          "${aws_s3_bucket.lake.arn}/bronze/*",
          "${aws_s3_bucket.lake.arn}/archive/*",
        ]
      },
    ]
  })
}

# ------------------------------------------------------------------------------
# EventBridge Scheduler Role (runs loader Fargate tasks on schedule)
# ------------------------------------------------------------------------------

resource "aws_iam_role" "loader_scheduler" {
  name        = "yyc-transit-loader-scheduler"
  description = "Role that allows EventBridge Scheduler to launch YYC Transit loader ECS tasks"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Service = "scheduler.amazonaws.com"
        }
        Action = "sts:AssumeRole"
        Condition = {
          StringEquals = {
            "aws:SourceAccount" = data.aws_caller_identity.current.account_id
          }
        }
      },
    ]
  })
}

resource "aws_iam_role_policy" "loader_scheduler" {
  name = "yyc-transit-loader-schedulerPolicy"
  role = aws_iam_role.loader_scheduler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "RunLoaderTask"
        Effect = "Allow"
        Action = "ecs:RunTask"
        Resource = [
          aws_ecs_task_definition.loader.arn_without_revision,
          "${aws_ecs_task_definition.loader.arn_without_revision}:*",
        ]
        Condition = {
          ArnEquals = {
            "ecs:cluster" = aws_ecs_cluster.main.arn
          }
        }
      },
      {
        Sid    = "PassLoaderRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          aws_iam_role.ecs_executor.arn,
          aws_iam_role.loader_runner.arn,
        ]
        Condition = {
          StringEquals = {
            "iam:PassedToService" = "ecs-tasks.amazonaws.com"
          }
        }
      },
    ]
  })
}
