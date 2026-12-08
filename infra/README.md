# infra

Terraform configuration managing all AWS resources for the YYC Transit Pipeline in `ca-central-1`.

## Remote state

State is stored in a dedicated, versioned, encrypted S3 bucket (`yyc-transit-tfstate-860574615377-ca-central-1`) using Terraform's native S3 lockfile (`use_lockfile = true`, Terraform `>= 1.10`). Never commit `*.tfstate` or `*.tfvars`; **do** commit `.terraform.lock.hcl`.

## File layout

| File | Manages |
|---|---|
| [`versions.tf`](versions.tf) | Terraform & AWS provider version constraints, S3 backend configuration. |
| [`variables.tf`](variables.tf) | Region, bucket name, GitHub OIDC subject, Fargate sizing, schedule toggle, shared ECR lifecycle policy. |
| [`storage.tf`](storage.tf) | S3 data-lake bucket (`prevent_destroy = true`), versioning, AES256 encryption, public access block, lifecycle rules (`raw/` expiry, `archive/` Deep Archive transition). |
| [`ecs.tf`](ecs.tf) | Default VPC/subnet data lookups, `yyc-transit-ecs-sg` security group, `yyc-transit` ECS cluster & capacity providers, `yyc-transit` EventBridge schedule group. |
| [`iam.tf`](iam.tf) | GitHub OIDC provider, `yyc-transit-github-deploy` role, `yyc-transit-ecs-executor`, `yyc-transit-catcher-runner`, `yyc-transit-loader-runner`, `yyc-transit-loader-scheduler`. |
| [`catcher.tf`](catcher.tf) | `yyc-transit/catcher` ECR repo + lifecycle policy, `/yyc-transit/catcher` log group, `/yyc-transit/catcher/image-tag` SSM parameter, `yyc-transit-catcher` task definition & ECS service. |
| [`loader.tf`](loader.tf) | `yyc-transit/loader` ECR repo + lifecycle policy, `/yyc-transit/loader` log group, `/yyc-transit/loader/image-tag` SSM parameter, `yyc-transit-loader` task definition, and 4 daily `00:15 UTC` EventBridge schedules. |
| [`alerts.tf`](alerts.tf) | `yyc-transit-alerts` SNS topic + policy, catcher CloudWatch alarms (`catcher-error-alarm`, `catcher-silent-alarm`), loader failure EventBridge rule (`yyc-transit-loader-task-failed`), and loader CloudWatch alarms (`loader-scheduler-dropped-alarm`, `loader-missing-run-alarm`, `loader-empty-output-alarm`). |
| [`outputs.tf`](outputs.tf) | Bucket name, cluster name, ECR URLs, loader task definition family ARN, and schedule ARNs. |

## Usage

Authenticate with AWS CLI (`aws login`), then run Terraform from the repo root using `-chdir=infra`:

```bash
# Initialize providers & S3 backend (first time or after provider changes)
terraform -chdir=infra init

# Format check & offline validation (same checks run in CI)
terraform -chdir=infra fmt -check -recursive
terraform -chdir=infra validate

# Preview changes against live AWS
terraform -chdir=infra plan

# Apply changes
terraform -chdir=infra apply
```

## Notes on CD & image tags

- Deployed Docker image tags are stored in SSM Parameter Store (`/yyc-transit/catcher/image-tag` and `/yyc-transit/loader/image-tag`) with `lifecycle { ignore_changes = [value] }`.
- GitHub Actions CD updates those parameters after successful deployments, so running `terraform apply` for CPU/memory/env-var edits automatically preserves the live deployed images without passing `-var` flags.
- Loader schedules are controlled exclusively by `loader_schedules_enabled` in [`variables.tf`](variables.tf) (CD never toggles schedules). See [`docs/deployment.md`](../docs/deployment.md) for the full release flow.
