# catcher

Always-on ingestion service that polls Calgary Transit's Open Data feeds and writes every new snapshot to S3 as immutable raw bytes.

## Sources

Each source subclasses `Catcher` ([`base_catcher.py`](src/catcher/base_catcher.py)) and runs on its own daemon thread started by [`__main__.py`](src/catcher/__main__.py):

| Source | Format | Poll interval (`delay`) | Timeouts (`connect` / `read`) |
|---|---|---|---|
| `trip_updates` | `.pb` (GTFS-RT) | 5s | 5s / 10s |
| `vehicle_positions` | `.pb` (GTFS-RT) | 5s | 5s / 10s |
| `service_alerts` | `.pb` (GTFS-RT) | 5s | 5s / 10s |
| `transit_schedule` | `.zip` (GTFS Static) | 86400s (24h) | 300s / 600s |

### Capture behavior

- **ETag deduplication**: Sends `If-None-Match` with the last stored `ETag` (Socrata file ID) so unchanged feeds return `304` with no body transfer; `current_id` is only updated after S3 `put_object` succeeds.
- **No filtering at capture time**: Raw bytes are stored unmodified under UTC-partitioned keys:
  ```text
  raw/<source_name>/<YYYY>/<MM>/<DD>/<HH>/<source_name>_<epoch>.<ext>
  ```
  Validation and quality auditing happen downstream in [`loader/`](../loader/README.md).
- **Fault handling & shutdown**: Poll errors are caught and logged (`WARNING` on timeouts, `ERROR` with traceback on HTTP/S3/unexpected errors). A health-check loop exits non-zero if any worker thread dies so ECS restarts the task. `Dockerfile` sets `STOPSIGNAL SIGINT` so ECS stop signals trigger graceful thread shutdown.

## Configuration

Required environment variables (injected via Terraform in ECS; place in a gitignored `catcher/.env` for local runs):

- `S3_BUCKET_NAME` — destination data-lake S3 bucket
- `AWS_REGION` — AWS region (e.g. `ca-central-1`)

## Local usage

Run all commands from inside `catcher/`:

```bash
# Install dependencies (including pytest dev group)
uv sync

# Run unit tests
uv run pytest

# Run locally (requires AWS credentials and env vars)
uv run python -m catcher

# Build the ARM64 container image
docker build --platform linux/arm64 -t yyc-transit-catcher .
```
