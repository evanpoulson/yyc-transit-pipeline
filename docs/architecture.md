# Architecture

## System overview

```mermaid
flowchart LR
    OD["Calgary Open Data<br/>(GTFS-RT .pb + GTFS Static .zip)"]
    subgraph AWS["AWS (ca-central-1)"]
        subgraph ECS["ECS Fargate Cluster: yyc-transit (ARM64)"]
            C["catcher service<br/>(256 CPU / 512 MiB, 24/7)"]
            L["loader tasks x4<br/>(512 CPU / 1024 MiB, 00:15 UTC)"]
        end
        EB["EventBridge Scheduler<br/>(group: yyc-transit)"]
        subgraph S3["S3 Lake: yyc-transit-lake-..."]
            RAW["raw/"]
            BRONZE["bronze/"]
            ARCH["archive/"]
        end
        CW["CloudWatch Logs & Alarms<br/>(/yyc-transit/catcher, /yyc-transit/loader)"]
        SNS["SNS: yyc-transit-alerts"]
    end

    OD -->|HTTP GET + If-None-Match| C
    C -->|PutObject| RAW
    EB -->|"4 schedules: --source feed"| L
    RAW -->|ListBucket + GetObject| L
    L -->|Parquet zstd| BRONZE
    L -->|raw.tar.zst| ARCH
    C --> CW
    L --> CW
    CW --> SNS
```

## Components

### 1. Ingestion (`catcher/`)
- Runs continuously as a single-task ECS Fargate service (`yyc-transit-catcher`, `256` CPU / `512` MiB, ARM64).
- Spawns four daemon threads — one per feed (`trip_updates`, `vehicle_positions`, `service_alerts` every 5s; `transit_schedule` every 24h) — using `If-None-Match` (`ETag`) conditional GETs so unchanged responses return `304`.
- Writes raw, unmodified payloads to `s3://<bucket>/raw/...`. Capture never filters or rejects malformed bytes; downstream loaders archive raw payloads and judge quality in `capture_log`.
- Protected by ECS deployment circuit breaker (`enable = true`, `rollback = true`), `minimumHealthyPercent = 100`, `maximumPercent = 200`, and `STOPSIGNAL SIGINT` for graceful thread shutdown.

### 2. Bronze & Archive loading (`loader/`)
- Packaged as a single ARM64 Docker image containing all four loaders; `--source <feed>` selects and instantiates only the requested loader at runtime.
- Triggered nightly at `00:15 UTC` by four EventBridge Scheduler schedules in group `yyc-transit`, each passing `["--source", "<feed>"]` via `containerOverrides` against the unversioned `yyc-transit-loader` family ARN.
- Defaults `--date` to **yesterday in UTC** (`datetime.now(UTC).date() - timedelta(days=1)`) because raw objects are partitioned in UTC and EventBridge Scheduler does not support date arithmetic.
- Streams downloads through a bounded sliding window (`max_in_flight`), archives all raw bytes to `archive/.../raw.tar.zst` before decoding, and flushes explicitly typed Arrow `RecordBatch`es to zstd-compressed Parquet in bounded row groups.

### 3. Storage layers (S3)
- **`raw/`**: Immutable per-snapshot captures written by `catcher` (`raw/<source>/YYYY/MM/DD/HH/<source>_<epoch>.<ext>`). Expired by S3 Lifecycle after 7 days (noncurrent versions after 1 day).
- **`bronze/`**: Explicitly typed, zstd-compressed daily Parquet partitions (`bronze/<source>/<table>/date=YYYY-MM-DD/<table>.parquet`), plus `capture_log` for GTFS-RT feeds. Kept in S3 Standard (overwritten noncurrent versions expire after 30 days).
- **`archive/`**: Daily zstd-compressed tarballs of all unmodified raw snapshots (`archive/<source>/date=YYYY-MM-DD/raw.tar.zst`), enabling full replay or forensics on corrupt upstream payloads. Transitioned to S3 Glacier Deep Archive after 7 days (objects ≥ 128 KB).
- **`silver/` / `gold/`** *(planned)*: Downstream dbt/DuckDB transformations and analytics.

## Fargate right-sizing & benchmarks

Loader sizing (`512` CPU / `1024` MiB, ARM64) was chosen from end-to-end benchmarks on AWS Fargate against the busiest recent weekday (`2026-12-04`, 2.81 GB raw `trip_updates`) and most recent static schedule zip (`2026-11-23`):

| Feed | Date | Raw objects | Decoded rows | Fargate runtime (`512`/`1024`) | Fargate `peak_rss` |
|---|---|---:|---:|---:|---:|
| `transit_schedule` | `2026-11-23` | 1 zip (9.6 MB) | 1,307,414 | 3.09s | 257.5 MB |
| `service_alerts` | `2026-12-04` | 3,041 | 139,933 | 13.19s | 231.1 MB |
| `vehicle_positions` | `2026-12-04` | 3,042 | 1,027,847 | 52.89s | 209.3 MB |
| `trip_updates` | `2026-12-04` | 3,206 (2.81 GB) | 94,917,674 | 1292.16s (21m 32s) | 278.5 MB |

- **Memory**: Peak RSS stayed under 280 MB across all feeds (>3.6x headroom within `1024` MiB).
- **Cost**: Roughly \$0.008/day (~\$0.25/month) in `ca-central-1` across all four daily tasks.

## Security & IAM boundaries

Every principal follows least privilege (defined in [`infra/iam.tf`](../infra/iam.tf)):

| IAM Role | Assumed by | Allowed scope |
|---|---|---|
| `yyc-transit-ecs-executor` | `ecs-tasks.amazonaws.com` | Managed `AmazonECSTaskExecutionRolePolicy` (ECR pull + CloudWatch Logs write). |
| `yyc-transit-catcher-runner` | `ecs-tasks.amazonaws.com` | `s3:PutObject` on `raw/*` only. |
| `yyc-transit-loader-runner` | `ecs-tasks.amazonaws.com` | `s3:ListBucket` on lake bucket, `s3:GetObject` on `raw/*`, `s3:PutObject`/`AbortMultipartUpload` on `bronze/*` and `archive/*`. |
| `yyc-transit-loader-scheduler` | `scheduler.amazonaws.com` | `ecs:RunTask` on `yyc-transit-loader` in cluster `yyc-transit`; `iam:PassRole` for executor & loader runner. |
| `yyc-transit-github-deploy` | GitHub OIDC (`main` branch only) | ECR push to `catcher`/`loader`, ECS task def register & `catcher` service deploy, `ssm:PutParameter` on `/yyc-transit/*/image-tag`. |

- Networking runs in the default VPC subnets with `yyc-transit-ecs-sg` allowing egress only (zero inbound rules).
- S3 lake and Terraform state buckets enforce versioning, AES256 SSE with Bucket Key, and all four public access blocks.
