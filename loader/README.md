# loader

Daily batch service that reads one UTC day of raw snapshots from S3, archives the unmodified raw bytes into a `.tar.zst` bundle, and writes explicitly typed, zstd-compressed bronze Parquet tables back to S3.

A single Docker image packages all four loaders; the CLI `--source` flag selects and instantiates only the requested loader.

## Sources

| `--source` | Base class | Raw input | Bronze tables | `max_in_flight` |
|---|---|---|---|---:|
| `trip_updates` | `GtfsRtLoader` | `.pb` | `data`, `capture_log` | 16 |
| `vehicle_positions` | `GtfsRtLoader` | `.pb` | `data`, `capture_log` | 16 |
| `service_alerts` | `GtfsRtLoader` | `.pb` | `data`, `capture_log` | 16 |
| `transit_schedule` | `Loader` | `.zip` | 8 GTFS Static tables | 1 |

## Output layout

```text
bronze/<source_name>/<table>/date=YYYY-MM-DD/<table>.parquet
archive/<source_name>/date=YYYY-MM-DD/raw.tar.zst
```

See [`docs/data-contracts.md`](../docs/data-contracts.md) for full column schemas and conventions.

## Design & failure guarantees

- **Bounded memory**: `Loader._iter_raw_objects()` downloads raw objects through a sliding window capped at `max_in_flight`; `GtfsRtLoader` flushes Arrow `RecordBatch`es to Parquet in `row_group_size` chunks (`250,000` rows for `trip_updates`/`vehicle_positions`, `100,000` for `service_alerts`), and `TransitScheduleLoader` streams CSVs in 16 MB blocks. On a 95M-row weekday, peak RSS stays under 290 MB.
- **Raw archive before parse**: Every downloaded payload (including corrupt protobufs or zips) is written to `raw.tar.zst` before decoding so upstream anomalies stay recoverable.
- **Safe partial/empty uploads (GTFS-RT)**:
  - Raises `RuntimeError` if zero raw keys exist for the target date.
  - Always uploads `capture_log.parquet` when keys exist.
  - Skips uploading `data.parquet` if 0 rows decoded and skips `raw.tar.zst` if 0 objects downloaded (never overwriting good partitions with empty files).
  - Lets PyArrow schema errors fail loudly rather than masking them as `parse_failed`.
- **Atomic bronze writes (GTFS Static)**:
  - Returns cleanly without error on days with no published `.zip`.
  - Archives all zips for the day, converts all 8 tables from the latest zip locally, and only uploads to `bronze/` once all 8 succeed.

## CLI & configuration

Required environment variables (injected via Terraform in ECS; place in a gitignored `loader/.env` for local runs):

- `S3_BUCKET_NAME` — data-lake S3 bucket
- `AWS_REGION` — AWS region (e.g. `ca-central-1`)
- `LOG_LEVEL` *(optional)* — default log verbosity if `--log-level` is not passed (defaults to `INFO`)

CLI flags:

```text
python -m loader --source {service_alerts,transit_schedule,trip_updates,vehicle_positions}
                 [--date YYYY-MM-DD]
                 [--log-level {DEBUG,INFO,WARNING,ERROR,CRITICAL}]
```

- `--date` defaults to **yesterday in UTC** so nightly `00:15 UTC` EventBridge schedules require no date math in AWS.

## Local usage

Run all commands from inside `loader/`:

```bash
# Install dependencies (including pytest dev group)
uv sync

# Run unit tests
uv run pytest

# Show CLI help
uv run python -m loader --help

# Build and run the ARM64 container image locally
docker build --platform linux/arm64 -t yyc-transit-loader .
```
