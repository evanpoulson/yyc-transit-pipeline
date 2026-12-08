"""Explicit PyArrow data-contract schemas for the bronze layer.

Schemas are declared explicitly rather than inferred so every daily Parquet
partition and streamed ``RecordBatch`` shares identical column types—preventing
all-null batches or quiet days from drifting to ``pa.null()``.

Conventions:
- Identifiers (``entity_id``, ``trip_id``, ``route_id``, ``stop_id``,
  ``service_id``, ``shape_id``, ``block_id``, ...) are kept as strings even
  when numeric-looking, because GTFS treats them as opaque IDs rather than
  quantities.
- Protobuf enum fields and GTFS Static integer codes/flags
  (``schedule_relationship``, ``route_type``, ``exception_type``,
  ``monday``–``sunday``, ``timepoint``, ...) stay as raw ``int64`` codes in
  bronze; mapping codes to labels or booleans belongs in silver/dbt.
- GTFS Static dates (``YYYYMMDD``) and timetable times (``HH:MM:SS``, which
  may exceed ``24:00:00`` for overnight trips) stay as strings in bronze.
- ``header_timestamp`` (POSIX UTC seconds, ``int64``) records when the feed
  snapshot was issued and is kept separate from entity-level ``timestamp``.
- ``capture_log`` is shared across real-time loaders and records one audit row
  per discovered raw S3 object (``ok``, ``download_failed``, or ``parse_failed``).
- ``GTFS_RT_SCHEMAS`` defines the three GTFS-RT feed tables plus the shared
  ``capture_log`` audit table.
- ``TRANSIT_SCHEDULE_SCHEMAS`` defines the eight GTFS Static tables unpacked
  from each ``transit_schedule`` zip archive.
"""

import pyarrow as pa

GTFS_RT_SCHEMAS: dict[str, pa.Schema] = {
    "capture_log": pa.schema(
        [
            ("object_key", pa.string()),
            ("capture_timestamp", pa.int64()),
            ("header_timestamp", pa.int64()),
            ("status", pa.string()),
            ("byte_size", pa.int64()),
            ("row_count", pa.int64()),
        ]
    ),
    "trip_updates": pa.schema(
        [
            ("header_timestamp", pa.int64()),
            ("entity_id", pa.string()),
            ("trip_id", pa.string()),
            ("route_id", pa.string()),
            ("direction_id", pa.int64()),
            ("start_time", pa.string()),
            ("start_date", pa.string()),
            ("schedule_relationship", pa.int64()),
            ("vehicle_id", pa.string()),
            ("vehicle_label", pa.string()),
            ("timestamp", pa.int64()),
            ("delay", pa.int64()),
            ("stop_sequence", pa.int64()),
            ("stop_id", pa.string()),
            ("arrival_delay", pa.int64()),
            ("arrival_time", pa.int64()),
            ("departure_delay", pa.int64()),
            ("departure_time", pa.int64()),
            ("departure_occupancy_status", pa.int64()),
            ("stop_schedule_relationship", pa.int64()),
        ]
    ),
    "vehicle_positions": pa.schema(
        [
            ("header_timestamp", pa.int64()),
            ("entity_id", pa.string()),
            ("trip_id", pa.string()),
            ("route_id", pa.string()),
            ("direction_id", pa.int64()),
            ("start_time", pa.string()),
            ("start_date", pa.string()),
            ("schedule_relationship", pa.int64()),
            ("vehicle_id", pa.string()),
            ("vehicle_label", pa.string()),
            ("license_plate", pa.string()),
            ("latitude", pa.float64()),
            ("longitude", pa.float64()),
            ("bearing", pa.float64()),
            ("odometer", pa.float64()),
            ("speed", pa.float64()),
            ("current_stop_sequence", pa.int64()),
            ("stop_id", pa.string()),          # identifier, not a quantity: kept string
            ("current_status", pa.int64()),
            ("timestamp", pa.int64()),
            ("congestion_level", pa.int64()),
            ("occupancy_status", pa.int64()),
            ("occupancy_percentage", pa.int64()),
            ("multi_carriage_details", pa.list_(pa.struct([
                ("id", pa.string()),
                ("label", pa.string()),
                ("occupancy_status", pa.int64()),
                ("occupancy_percentage", pa.int64()),
                ("carriage_sequence", pa.int64()),
                ]))),
        ]
    ),
    "service_alerts": pa.schema(
        [
            ("header_timestamp", pa.int64()),
            ("entity_id", pa.string()),
            ("cause", pa.int64()),
            ("effect", pa.int64()),
            ("severity_level", pa.int64()),
            ("header_text", pa.string()),
            ("description_text", pa.string()),
            ("url", pa.string()),
            ("active_period", pa.list_(pa.struct([
                ("start", pa.int64()),
                ("end", pa.int64()),
            ]))),
            ("agency_id", pa.string()),
            ("route_id", pa.string()),
            ("route_type", pa.int64()),
            ("trip_id", pa.string()),
            ("stop_id", pa.string()),
            ("direction_id", pa.int64()),
        ]
    ),
}

TRANSIT_SCHEDULE_SCHEMAS: dict[str, pa.Schema] = {
    "agency": pa.schema(
        [
            ("agency_name", pa.string()),
            ("agency_url", pa.string()),
            ("agency_timezone", pa.string()),
            ("agency_lang", pa.string()),
            ("agency_phone", pa.string()),
        ]
    ),
    "calendar": pa.schema(
        [
            ("service_id", pa.string()),
            ("monday", pa.int64()),
            ("tuesday", pa.int64()),
            ("wednesday", pa.int64()),
            ("thursday", pa.int64()),
            ("friday", pa.int64()),
            ("saturday", pa.int64()),
            ("sunday", pa.int64()),
            ("start_date", pa.string()),
            ("end_date", pa.string()),
        ]
    ),
    "calendar_dates": pa.schema(
        [
            ("service_id", pa.string()),
            ("date", pa.string()),
            ("exception_type", pa.int64()),
        ]
    ),
    "routes": pa.schema(
        [
            ("route_id", pa.string()),
            ("route_short_name", pa.string()),
            ("route_long_name", pa.string()),
            ("route_desc", pa.string()),
            ("route_type", pa.int64()),
            ("route_url", pa.string()),
            ("route_color", pa.string()),
            ("route_text_color", pa.string()),
        ]
    ),
    "shapes": pa.schema(
        [
            ("shape_id", pa.string()),
            ("shape_pt_lat", pa.float64()),
            ("shape_pt_lon", pa.float64()),
            ("shape_pt_sequence", pa.int64()),
            ("shape_dist_traveled", pa.float64()),
        ]
    ),
    "stop_times": pa.schema(
        [
            ("trip_id", pa.string()),
            ("arrival_time", pa.string()),
            ("departure_time", pa.string()),
            ("stop_id", pa.string()),
            ("stop_sequence", pa.int64()),
            ("pickup_type", pa.int64()),
            ("drop_off_type", pa.int64()),
            ("shape_dist_traveled", pa.float64()),
            ("timepoint", pa.int64()),
        ]
    ),
    "stops": pa.schema(
        [
            ("stop_id", pa.string()),
            ("stop_code", pa.string()),
            ("stop_name", pa.string()),
            ("stop_desc", pa.string()),
            ("stop_lat", pa.float64()),
            ("stop_lon", pa.float64()),
            ("zone_id", pa.string()),
            ("stop_url", pa.string()),
            ("location_type", pa.int64()),
        ]
    ),
    "trips": pa.schema(
        [
            ("route_id", pa.string()),
            ("service_id", pa.string()),
            ("trip_id", pa.string()),
            ("trip_headsign", pa.string()),
            ("direction_id", pa.int64()),
            ("block_id", pa.string()),
            ("shape_id", pa.string()),
        ]
    ),
}

