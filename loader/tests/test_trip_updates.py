"""Tests for TripUpdatesLoader protobuf flattening and presence semantics."""

from google.transit import gtfs_realtime_pb2

from loader.schemas import GTFS_RT_SCHEMAS
from loader.sources.trip_updates import TripUpdatesLoader


def _make_loader(fake_s3, thread_pool, target_date) -> TripUpdatesLoader:
    return TripUpdatesLoader(
        s3_client=fake_s3,
        bucket="test-bucket",
        thread_pool=thread_pool,
        target_date=target_date,
    )


def test_explodes_stop_updates_and_distinguishes_explicit_zero_from_unset(
    fake_s3, thread_pool, target_date
):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = 1_764_806_400

    entity = feed.entity.add()
    entity.id = "tu-1"
    tu = entity.trip_update
    tu.trip.trip_id = "00123"
    tu.trip.route_id = "1"
    tu.trip.direction_id = 0  # explicit zero must not become None
    tu.trip.schedule_relationship = 0
    tu.delay = 0
    # Leave vehicle, timestamp, start_time, start_date unset -> must stay None.

    s1 = tu.stop_time_update.add()
    s1.stop_sequence = 0  # explicit zero
    s1.stop_id = "1001"
    s1.arrival.delay = 0
    s1.arrival.time = 1_764_806_500

    s2 = tu.stop_time_update.add()
    s2.stop_sequence = 2
    s2.stop_id = "1002"
    s2.departure.delay = -15
    s2.departure.time = 1_764_806_600
    s2.departure_occupancy_status = 0
    s2.schedule_relationship = 1

    header_ts, batch = loader._parse_snapshot(feed.SerializeToString())

    assert header_ts == 1_764_806_400
    assert batch.schema.equals(GTFS_RT_SCHEMAS["trip_updates"])
    assert batch.to_pydict() == {
        "header_timestamp": [1_764_806_400, 1_764_806_400],
        "entity_id": ["tu-1", "tu-1"],
        "trip_id": ["00123", "00123"],
        "route_id": ["1", "1"],
        "direction_id": [0, 0],
        "start_time": [None, None],
        "start_date": [None, None],
        "schedule_relationship": [0, 0],
        "vehicle_id": [None, None],
        "vehicle_label": [None, None],
        "timestamp": [None, None],
        "delay": [0, 0],
        "stop_sequence": [0, 2],
        "stop_id": ["1001", "1002"],
        "arrival_delay": [0, None],
        "arrival_time": [1_764_806_500, None],
        "departure_delay": [None, -15],
        "departure_time": [None, 1_764_806_600],
        "departure_occupancy_status": [None, 0],
        "stop_schedule_relationship": [None, 1],
    }


def test_preserves_trip_without_stop_updates_as_null_stop_row(
    fake_s3, thread_pool, target_date
):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    entity = feed.entity.add()
    entity.id = ""  # blank entity.id normalizes to None
    entity.trip_update.trip.trip_id = "cancelled-trip"
    entity.trip_update.trip.schedule_relationship = 3

    _, batch = loader._parse_snapshot(feed.SerializeToString())
    rows = batch.to_pylist()
    assert len(rows) == 1
    assert rows[0]["entity_id"] is None
    assert rows[0]["trip_id"] == "cancelled-trip"
    assert rows[0]["schedule_relationship"] == 3
    assert rows[0]["stop_sequence"] is None
    assert rows[0]["stop_id"] is None


def test_skips_non_trip_update_entities(fake_s3, thread_pool, target_date):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    entity = feed.entity.add()
    entity.id = "vp-1"
    entity.vehicle.vehicle.id = "bus-42"

    _, batch = loader._parse_snapshot(feed.SerializeToString())
    assert batch.num_rows == 0
    assert batch.schema.equals(GTFS_RT_SCHEMAS["trip_updates"])
