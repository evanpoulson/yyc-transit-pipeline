"""Tests for VehiclePositionsLoader protobuf flattening and presence semantics."""

from google.transit import gtfs_realtime_pb2

from loader.schemas import GTFS_RT_SCHEMAS
from loader.sources.vehicle_positions import VehiclePositionsLoader


def _make_loader(fake_s3, thread_pool, target_date) -> VehiclePositionsLoader:
    return VehiclePositionsLoader(
        s3_client=fake_s3,
        bucket="test-bucket",
        thread_pool=thread_pool,
        target_date=target_date,
    )


def test_flattens_vehicle_position_with_explicit_zeros_and_unset_fields(
    fake_s3, thread_pool, target_date
):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = 1_764_806_400

    entity = feed.entity.add()
    entity.id = "vp-1"
    vp = entity.vehicle
    vp.trip.trip_id = "00999"
    vp.trip.direction_id = 0
    vp.vehicle.id = "bus-1"
    vp.position.latitude = 51.0447
    vp.position.longitude = -114.0719
    vp.position.bearing = 0.0
    vp.position.speed = 0.0
    vp.current_stop_sequence = 0
    vp.current_status = 0
    vp.occupancy_percentage = 0
    # Leave odometer, congestion_level, stop_id, license_plate, multi_carriage_details unset.

    _, batch = loader._parse_snapshot(feed.SerializeToString())

    assert batch.schema.equals(GTFS_RT_SCHEMAS["vehicle_positions"])
    rows = batch.to_pylist()
    assert len(rows) == 1
    row = rows[0]
    assert row["direction_id"] == 0
    assert row["bearing"] == 0.0
    assert row["speed"] == 0.0
    assert row["current_stop_sequence"] == 0
    assert row["current_status"] == 0
    assert row["occupancy_percentage"] == 0
    assert row["odometer"] is None
    assert row["congestion_level"] is None
    assert row["stop_id"] is None
    assert row["license_plate"] is None
    assert row["multi_carriage_details"] is None


def test_preserves_multi_carriage_details_structs(fake_s3, thread_pool, target_date):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"

    entity = feed.entity.add()
    entity.id = "train-1"
    c1 = entity.vehicle.multi_carriage_details.add()
    c1.id = "car-1"
    c1.occupancy_status = 0
    c1.occupancy_percentage = 0
    c1.carriage_sequence = 1

    c2 = entity.vehicle.multi_carriage_details.add()
    c2.label = "Rear"

    _, batch = loader._parse_snapshot(feed.SerializeToString())
    assert batch.to_pylist()[0]["multi_carriage_details"] == [
        {
            "id": "car-1",
            "label": None,
            "occupancy_status": 0,
            "occupancy_percentage": 0,
            "carriage_sequence": 1,
        },
        {
            "id": None,
            "label": "Rear",
            "occupancy_status": None,
            "occupancy_percentage": None,
            "carriage_sequence": None,
        },
    ]


def test_skips_non_vehicle_entities(fake_s3, thread_pool, target_date):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    entity = feed.entity.add()
    entity.id = "alert-1"
    entity.alert.cause = 1

    _, batch = loader._parse_snapshot(feed.SerializeToString())
    assert batch.num_rows == 0
    assert batch.schema.equals(GTFS_RT_SCHEMAS["vehicle_positions"])
