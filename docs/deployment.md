# CI/CD & Deployment

## Branching workflow

```text
feat/<topic>  ──(PR + CI)──►  dev  ──(PR + CI)──►  main  ──(CD)──►  AWS (ECR + ECS + SSM)
```

- All feature work branches off `dev` using `feat/*`.
- Feature branches merge into `dev` via pull request once all CI checks pass.
- Production releases merge `dev` into `main` via pull request, triggering path-scoped CD workflows.

## Continuous Integration ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml))

Runs on pushes to `dev` / `feat/**` and on pull requests targeting `dev` / `main`. Executes four independent parallel jobs:

| Job | What it checks |
|---|---|
| `lint` | `uvx ruff==0.16.8 check .` across the entire repository. |
| `test-catcher` | `uv sync --locked && uv run pytest` inside `catcher/`. |
| `test-loader` | `uv sync --locked && uv run pytest && uv run python -m loader --help` inside `loader/`. |
| `validate-infra` | `terraform fmt -check -recursive`, `terraform init -backend=false`, `terraform validate` inside `infra/` (offline, no AWS credentials). |

## Continuous Deployment

Both CD workflows run on native ARM64 runners (`ubuntu-24.04-arm`), authenticate to AWS via GitHub OIDC (`yyc-transit-github-deploy`, restricted to `refs/heads/main`), and use immutable 7-character commit-SHA tags (`${GITHUB_SHA::7}`).

### Separation of ownership: Terraform vs. CD

- **Terraform (`infra/`)** owns all AWS infrastructure and task definition configuration (CPU, memory, environment variables, IAM roles, log groups, EventBridge schedules). Infrastructure changes are planned and applied locally via `terraform -chdir=infra plan` / `apply`.
- **GitHub Actions CD** owns container image releases only:
  1. Checks ECR for `${GITHUB_SHA::7}`; skips build if already pushed (idempotent re-runs with immutable tags).
  2. Builds and pushes the `linux/arm64` Docker image from the component's directory (`docker build --platform linux/arm64 -t "$IMAGE" <component>`).
  3. Fetches the latest Terraform-managed task definition from AWS (`aws ecs describe-task-definition`), strips read-only fields, and swaps **only** the container `image`.
  4. Registers the new task definition revision:
     - **`deploy-catcher.yml`** updates the `yyc-transit-catcher` ECS service, waits for stability, and explicitly verifies the rollout reaches `COMPLETED` on the new revision (failing the job if the ECS circuit breaker rolled back).
     - **`deploy-loader.yml`** registers the new `yyc-transit-loader` revision; all 4 EventBridge schedules target `arn_without_revision` and automatically run the latest revision on the next `00:15 UTC` trigger.
  5. Writes the verified SHA to AWS SSM Parameter Store (`/yyc-transit/catcher/image-tag` or `/yyc-transit/loader/image-tag`). Because `infra/` reads those SSM parameters, future `terraform apply` runs automatically keep the live deployed image without manual `-var` flags.

## Enabling nightly loader schedules

Loader schedules start `DISABLED` (`loader_schedules_enabled = false` in [`infra/variables.tf`](../infra/variables.tf)) and are never toggled by app CD. After merging `dev` -> `main` and confirming `deploy-loader.yml` succeeded:

1. Set `loader_schedules_enabled = true` in [`infra/variables.tf`](../infra/variables.tf).
2. Run `terraform -chdir=infra plan` and `terraform -chdir=infra apply`.
3. Commit and merge that change so Git and AWS stay in sync.
