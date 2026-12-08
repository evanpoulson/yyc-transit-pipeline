variable "aws_region" {
  description = "AWS region where all YYC Transit pipeline infrastructure lives."
  type        = string
  default     = "ca-central-1"
}

variable "lake_bucket_name" {
  description = "S3 bucket storing raw, bronze, and archive layers for the pipeline."
  type        = string
  default     = "yyc-transit-lake-860574615377-ca-central-1-an"
}

variable "github_oidc_sub" {
  description = "GitHub OIDC subject claim allowed to assume the deploy role."
  type        = string
  default     = "repo:evanpoulson@109011511/yyc-transit-pipeline@1344208991:ref:refs/heads/main"
}

variable "catcher_initial_image_tag" {
  description = "Initial ECR image tag seeded into SSM for catcher (subsequently updated by CD)."
  type        = string
  default     = "9bbbf29"
}

variable "loader_initial_image_tag" {
  description = "Initial ECR image tag seeded into SSM for loader (subsequently updated by CD)."
  type        = string
  default     = "bench-1"
}

variable "loader_cpu" {
  description = "Fargate CPU units for the loader task definition (initial sizing pending benchmarks)."
  type        = string
  default     = "512"
}

variable "loader_memory" {
  description = "Fargate memory (MiB) for the loader task definition (initial sizing pending benchmarks)."
  type        = string
  default     = "1024"
}

variable "loader_schedules_enabled" {
  description = "Whether the nightly EventBridge schedules for the loaders are enabled."
  type        = bool
  default     = false
}

locals {
  # Shared ECR retention policy: clean up untagged layers after 1 day and keep the 10 newest images.
  ecr_lifecycle_policy = jsonencode({
    rules = [
      {
        rulePriority = 1
        description  = "Delete untagged images"
        selection = {
          tagStatus   = "untagged"
          countType   = "sinceImagePushed"
          countUnit   = "days"
          countNumber = 1
        }
        action = {
          type = "expire"
        }
      },
      {
        rulePriority = 2
        description  = "Retain only the last 10 images"
        selection = {
          tagStatus   = "any"
          countType   = "imageCountMoreThan"
          countNumber = 10
        }
        action = {
          type = "expire"
        }
      },
    ]
  })
}
