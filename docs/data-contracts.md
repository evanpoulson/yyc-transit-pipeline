# Data Contracts

All bronze tables use explicit PyArrow schemas declared in [`loader/src/loader/schemas.py`](../loader/src/loader/schemas.py) so empty batches or quiet days never drift to `pa.null()`. All Parquet files use `zstd` compression, and all partitions use **UTC dates**.

## S3 key conventions

| Layer | Key pattern | Content type |
|---|---|---|
| `raw` | `raw/<source>/<YYYY>/<MM>/<DD>/<HH>/<source>_<epoch>.<ext>` | `application/octet-stream` |
| `bronze` | `bronze/<source>/<table>/date=<YYYY-MM-DD>/<table>.parquet` | `application/octet-stream` |
| `archive` | `archive/<source>/date=<YYYY-MM-DD>/raw.tar.zst` | `application/zstd` |

## Cross-cutting schema conventions

- **Opaque string IDs**: `entity_id`, `trip_id`, `route_id`, `stop_id`, `service_id`, `shape_id`, `block_id`, `vehicle_id`, and `agency_id` stay `string` even when numeric-looking (leading zeros preserved).
- **Presence checks (`HasField`)**: Optional GTFS-RT protobuf fields are checked via `HasField()` so absent values become `NULL` rather than protobuf defaults (`0` or `""`). Explicit zeros (`direction_id = 0`, `delay = 0`, `speed = 0.0`) are preserved. Blank `entity.id` and blank translated strings normalize to `NULL`.
- **Raw enum & flag codes**: Protobuf enums (`schedule_relationship`, `current_status`, `cause`, `effect`, etc.) and GTFS Static codes (`route_type`, `monday`–`sunday`, `exception_type`, `timepoint`) stay `int64` in bronze; human-readable labels belong in silver/dbt.
- **Timestamps & schedule times**:
  - `header_timestamp` (`int64`, POSIX UTC seconds) comes from `FeedHeader.timestamp` and is stored separately from entity-level `timestamp`.
  - GTFS Static dates (`YYYYMMDD`) and timetable times (`HH:MM:SS`, which may exceed `24:00:00` for overnight trips) stay `string` in bronze.

---

## GTFS-RT bronze schemas

### `capture_log` (shared by `trip_updates`, `vehicle_positions`, `service_alerts`)

One audit row per discovered raw `.pb` key on the target UTC date. Always uploaded when at least one raw key is discovered.

| Column | Type | Notes |
|---|---|---|
| `object_key` | `string` | Full S3 key of the raw snapshot. |
| `capture_timestamp` | `int64` | POSIX UTC epoch parsed from `<source>_<epoch>.pb`, or `NULL` if non-conforming. |
| `header_timestamp` | `int64` | `FeedHeader.timestamp` from decoded protobuf, or `NULL` if omitted/failed. |
| `status` | `string` | `"ok"`, `"download_failed"`, or `"parse_failed"`. |
| `byte_size` | `int64` | Raw payload length in bytes (`NULL` if download failed). |
| `row_count` | `int64` | Decoded rows produced by this snapshot (`NULL` if download or parse failed). |

### `trip_updates` (`bronze/trip_updates/data/...`)

Explodes each `TripUpdate` entity into one row per `stop_time_update` (or one null-stop row if a trip has no stop updates).

| Column | Type |
|---|---|
| `header_timestamp` | `int64` |
| `entity_id`, `trip_id`, `route_id` | `string` |
| `direction_id` | `int64` |
| `start_time`, `start_date` | `string` |
| `schedule_relationship` | `int64` |
| `vehicle_id`, `vehicle_label` | `string` |
| `timestamp`, `delay` | `int64` |
| `stop_sequence` | `int64` |
| `stop_id` | `string` |
| `arrival_delay`, `arrival_time`, `departure_delay`, `departure_time` | `int64` |
| `departure_occupancy_status`, `stop_schedule_relationship` | `int64` |

### `vehicle_positions` (`bronze/vehicle_positions/data/...`)

One row per `VehiclePosition` entity; `multi_carriage_details` stays inline as a list of structs (`NULL` when empty).

| Column | Type |
|---|---|
| `header_timestamp` | `int64` |
| `entity_id`, `trip_id`, `route_id` | `string` |
| `direction_id` | `int64` |
| `start_time`, `start_date` | `string` |
| `schedule_relationship` | `int64` |
| `vehicle_id`, `vehicle_label`, `license_plate` | `string` |
| `latitude`, `longitude`, `bearing`, `odometer`, `speed` | `float64` |
| `current_stop_sequence` | `int64` |
| `stop_id` | `string` |
| `current_status`, `timestamp`, `congestion_level`, `occupancy_status`, `occupancy_percentage` | `int64` |
| `multi_carriage_details` | `list<struct<id: string, label: string, occupancy_status: int64, occupancy_percentage: int64, carriage_sequence: int64>>` |

### `service_alerts` (`bronze/service_alerts/data/...`)

Explodes each `Alert` entity into one row per `informed_entity` selector (or one null-selector row for system-wide alerts). If a selector omits top-level `route_id` or `direction_id`, it falls back to `informed_entity.trip`. Translated text prefers English (`"en"` / `"en-*"`) and falls back to the first non-empty translation.

| Column | Type |
|---|---|
| `header_timestamp` | `int64` |
| `entity_id` | `string` |
| `cause`, `effect`, `severity_level` | `int64` |
| `header_text`, `description_text`, `url` | `string` |
| `active_period` | `list<struct<start: int64, end: int64>>` |
| `agency_id`, `route_id` | `string` |
| `route_type` | `int64` |
| `trip_id`, `stop_id` | `string` |
| `direction_id` | `int64` |

---

## GTFS Static (`transit_schedule`) bronze schemas

Unpacked from the latest `.zip` published on the target UTC date (all `.zip`s for the day are archived to `raw.tar.zst`). Optional columns absent from a CSV are filled with typed nulls; empty cells (`""`) normalize to `NULL`. Days with no published `.zip` are skipped cleanly.

| Table | Columns |
|---|---|
| `agency` | `agency_name`, `agency_url`, `agency_timezone`, `agency_lang`, `agency_phone` (`string`) |
| `calendar` | `service_id` (`string`), `monday`–`sunday` (`int64`), `start_date`, `end_date` (`string`) |
| `calendar_dates` | `service_id`, `date` (`string`), `exception_type` (`int64`) |
| `routes` | `route_id`, `route_short_name`, `route_long_name`, `route_desc` (`string`), `route_type` (`int64`), `route_url`, `route_color`, `route_text_color` (`string`) |
| `shapes` | `shape_id` (`string`), `shape_pt_lat`, `shape_pt_lon` (`float64`), `shape_pt_sequence` (`int64`), `shape_dist_traveled` (`float64`) |
| `stop_times` | `trip_id`, `arrival_time`, `departure_time`, `stop_id` (`string`), `stop_sequence`, `pickup_type`, `drop_off_type` (`int64`), `shape_dist_traveled` (`float64`), `timepoint` (`int64`) |
| `stops` | `stop_id`, `stop_code`, `stop_name`, `stop_desc` (`string`), `stop_lat`, `stop_lon` (`float64`), `zone_id`, `stop_url` (`string`), `location_type` (`int64`) |
| `trips` | `route_id`, `service_id`, `trip_id`, `trip_headsign` (`string`), `direction_id` (`int64`), `block_id`, `shape_id` (`string`) |
