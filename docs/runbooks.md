# Operational Runbooks

All commands assume `aws login` has been run against account `860574615377` in `ca-central-1`.

---

## 1. Backfill or re-run a single day for a loader

Loader runs are idempotent — re-running a date overwrites that date's `bronze/` and `archive/` keys cleanly.

### Option A: Run a one-off Fargate task (recommended for `trip_updates` / zero egress)

```bash
SUBNETS=$(aws ec2 describe-subnets \
  --filters "Name=default-for-az,Values=true" \
  --query "Subnets[].SubnetId" --output text --region ca-central-1 | tr '\t' ',')

SG=$(aws ec2 describe-security-groups \
  --filters "Name=group-name,Values=yyc-transit-ecs-sg" \
  --query "SecurityGroups[0].GroupId" --output text --region ca-central-1)

aws ecs run-task \
  --cluster yyc-transit \
  --task-definition yyc-transit-loader \
  --launch-type FARGATE \
  --platform-version LATEST \
  --network-configuration "awsvpcConfiguration={subnets=[$SUBNETS],securityGroups=[$SG],assignPublicIp=ENABLED}" \
  --overrides '{"containerOverrides":[{"name":"loader","command":["--source","trip_updates","--date","2026-12-04"]}]}' \
  --region ca-central-1
```

Replace `"trip_updates"` with any of `trip_updates`, `vehicle_positions`, `service_alerts`, `transit_schedule`, and `"2026-12-04"` with the target UTC date (`YYYY-MM-DD`).

### Option B: Run locally in Docker

```bash
cd loader
docker build --platform linux/arm64 -t yyc-transit-loader .
eval "$(aws configure export-credentials --format env)"
docker run --rm --platform linux/arm64 \
  --cpus=1 --memory=1g --memory-swap=1g \
  -e S3_BUCKET_NAME=yyc-transit-lake-860574615377-ca-central-1-an \
  -e AWS_REGION=ca-central-1 \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
  yyc-transit-loader --source service_alerts --date 2026-12-04
```

---

## 2. Check logs & investigate `catcher` alerts

CloudWatch log groups (90-day retention):
- Catcher: `/yyc-transit/catcher`
- Loader: `/yyc-transit/loader`

Tail recent logs:

```bash
aws logs tail /yyc-transit/catcher --since 30m --region ca-central-1
aws logs tail /yyc-transit/loader --since 24h --region ca-central-1
```

Check ECS service status and recent events if `catcher-silent-alarm` or `catcher-error-alarm` fires:

```bash
aws ecs describe-services \
  --cluster yyc-transit \
  --services yyc-transit-catcher \
  --query 'services[0].{running:runningCount,desired:desiredCount,taskDef:taskDefinition,events:events[:5]}' \
  --region ca-central-1
```

- **`catcher-error-alarm`**: 10+ `ERROR` log lines in 5 minutes (typically sustained Calgary Open Data 5xx or S3 write failure). Check `/yyc-transit/catcher` for tracebacks; the catcher retries automatically every `delay` seconds.
- **`catcher-silent-alarm`**: Zero log events in 5 minutes (task crashed, OOM-killed, or hung). Check stopped tasks on cluster `yyc-transit` for `stoppedReason` / `exitCode`.
- **`yyc-transit-loader-task-failed` (EventBridge → SNS)**: Fires immediately when any `yyc-transit-loader` task exits non-zero (Python exception, OOM `exitCode = 137`, missing raw GTFS-RT keys) or fails to start (`TaskFailedToStart`). Inspect `/yyc-transit/loader` for the task ID included in the alert, then backfill the date via Section 1.
- **`loader-scheduler-dropped-alarm`**: EventBridge Scheduler failed to invoke `ecs:RunTask` for one or more nightly schedules (IAM, subnet, or task-definition error). Verify schedules in group `yyc-transit` and backfill any missed feeds.
- **`loader-missing-run-alarm`**: Zero loader completions across 25 consecutive hours (auto-silenced when `loader_schedules_enabled = false`). Check EventBridge Scheduler state and `/yyc-transit/loader`.
- **`loader-empty-output-alarm`**: A GTFS-RT loader exited `0` but skipped uploading `data.parquet` (0 rows decoded) or `raw.tar.zst` (0 objects downloaded). Inspect `capture_log.parquet` (Section 3) to distinguish an upstream empty-feed outage from a parser regression.

---

## 3. Inspect `capture_log` or recover corrupt payloads

Each GTFS-RT daily run writes `bronze/<source>/capture_log/date=YYYY-MM-DD/capture_log.parquet` with one row per raw snapshot (`ok`, `download_failed`, `parse_failed`). Every downloaded payload (including `parse_failed` bytes) is archived unmodified in `archive/<source>/date=YYYY-MM-DD/raw.tar.zst`.

Download and inspect a day's capture log or archive:

```bash
aws s3 cp \
  s3://yyc-transit-lake-860574615377-ca-central-1-an/bronze/trip_updates/capture_log/date=2026-12-04/capture_log.parquet \
  /tmp/capture_log.parquet

aws s3 cp \
  s3://yyc-transit-lake-860574615377-ca-central-1-an/archive/trip_updates/date=2026-12-04/raw.tar.zst \
  /tmp/raw.tar.zst
```

---

## 4. Apply Terraform changes & pause/resume schedules

```bash
# Always inspect the plan first
terraform -chdir=infra plan

# Apply after verifying the diff
terraform -chdir=infra apply
```

- **Pause all nightly loader runs**: Set `loader_schedules_enabled = false` in [`infra/variables.tf`](../infra/variables.tf) and run `terraform -chdir=infra apply` (or pass `-var="loader_schedules_enabled=false"` temporarily).
- **Note on SSM image tags**: Because Terraform reads `/yyc-transit/*/image-tag` from SSM, running `terraform plan` after a CD deploy may show a harmless task-definition revision update matching the live deployed SHA — no rollback occurs.
