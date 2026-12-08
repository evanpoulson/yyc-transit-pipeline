# YYC Transit Pipeline

A data pipeline that captures Calgary Transit's GTFS-RT and GTFS Static feeds, archives every raw snapshot immutably, and loads explicitly typed bronze Parquet tables in S3 to measure arrival-prediction accuracy and build better arrival predictors.

## Why

Calgary Transit publishes live arrival predictions that riders rely on every day, but nobody publicly measures how accurate those predictions are, which routes or times of day degrade most, or how live feeds compare to published schedules. This pipeline continuously captures the feeds into an S3 lakehouse so those questions can be answered reliably over time.

## Architecture

```text
Calgary Open Data (GTFS-RT + GTFS Static)
  │
  ▼
catcher/ (ECS Fargate service, 24/7)
  │  writes immutable raw snapshots (.pb / .zip)
  ▼
S3 raw/
  │
  ▼
loader/ (4 nightly ECS Fargate tasks @ 00:15 UTC via EventBridge Scheduler)
  ├──► S3 bronze/   (zstd-compressed, explicitly typed Parquet + capture_log)
  └──► S3 archive/  (daily raw.tar.zst bundles of unmodified raw bytes)
```

### Repository layout

| Path | Role |
|---|---|
| [`catcher/`](catcher/README.md) | Always-on ingestion service polling 3 GTFS-RT feeds (every 5s) + GTFS Static schedules (every 24h) into S3 `raw/`. |
| [`loader/`](loader/README.md) | Streaming daily batch CLI (`--source`, `--date`) converting `raw/` into `bronze/` Parquet and `archive/` `.tar.zst` tarballs. |
| [`infra/`](infra/README.md) | Terraform managing all AWS resources (S3, ECR, ECS, EventBridge Scheduler, IAM, SSM, CloudWatch/SNS) with S3 remote state. |
| [`docs/`](docs/) | Architecture, data contracts, CI/CD & deployment guide, and operational runbooks. |
| `silver/` / `dbt/` / `dashboard/` | Downstream transformations, quality tests, and accuracy reporting *(planned)*. |

## Tech stack

- **Runtime & Packaging**: Python 3.15, standalone `src/` packages managed per component with `uv` (no workspace coupling), PyArrow, `boto3`, `gtfs-realtime-bindings`.
- **Infrastructure & Compute**: AWS ECS Fargate (ARM64), EventBridge Scheduler, S3, ECR, SSM Parameter Store, CloudWatch Logs/Alarms, SNS, Terraform (S3 remote state + native lockfile).
- **CI/CD**: GitHub Actions (parallel `lint`, `test-catcher`, `test-loader`, `validate-infra` jobs + OIDC-authenticated ARM64 Docker CD workflows).

## Local development

Each component is a self-contained directory with its own `pyproject.toml`, `uv.lock`, `.venv`, `Dockerfile`, `.dockerignore`, and `tests/`.

```bash
# Catcher tests
cd catcher && uv sync && uv run pytest

# Loader tests & CLI help
cd loader && uv sync && uv run pytest
cd loader && uv run python -m loader --help

# Repo-wide linting (Ruff)
uvx ruff==0.16.8 check .

# Terraform dry-run plan
terraform -chdir=infra plan
```

## Documentation

- [Architecture & Fargate sizing](docs/architecture.md)
- [Bronze & Archive data contracts](docs/data-contracts.md)
- [CI/CD & deployment workflow](docs/deployment.md)
- [Operational runbooks](docs/runbooks.md)
