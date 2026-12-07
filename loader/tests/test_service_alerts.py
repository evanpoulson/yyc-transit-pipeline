"""Tests for ServiceAlertsLoader text extraction, selector explosion, and fallbacks."""

from google.transit import gtfs_realtime_pb2

from loader.schemas import GTFS_RT_SCHEMAS
from loader.sources.service_alerts import ServiceAlertsLoader


def _make_loader(fake_s3, thread_pool, target_date) -> ServiceAlertsLoader:
    return ServiceAlertsLoader(
        s3_client=fake_s3,
        bucket="test-bucket",
        thread_pool=thread_pool,
        target_date=target_date,
    )


def test_extract_translated_text_prefers_english_and_normalizes_blank():
    ts_en = gtfs_realtime_pb2.TranslatedString()
    t1 = ts_en.translation.add()
    t1.language = "fr"
    t1.text = "Détour"
    t2 = ts_en.translation.add()
    t2.language = "EN-ca"
    t2.text = "Detour"
    assert ServiceAlertsLoader._extract_translated_text(ts_en) == "Detour"

    ts_fallback = gtfs_realtime_pb2.TranslatedString()
    t_empty = ts_fallback.translation.add()
    t_empty.language = "en"
    t_empty.text = ""
    t_fr = ts_fallback.translation.add()
    t_fr.language = "fr"
    t_fr.text = "Détour"
    assert ServiceAlertsLoader._extract_translated_text(ts_fallback) == "Détour"

    ts_blank = gtfs_realtime_pb2.TranslatedString()
    t_blank = ts_blank.translation.add()
    t_blank.text = ""
    assert ServiceAlertsLoader._extract_translated_text(ts_blank) is None


def test_explodes_selectors_falls_back_to_trip_and_preserves_active_periods(
    fake_s3, thread_pool, target_date
):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = 1_764_806_400

    entity = feed.entity.add()
    entity.id = "al-1"
    al = entity.alert
    al.cause = 1
    al.effect = 3
    header_tr = al.header_text.translation.add()
    header_tr.text = ""  # blank header_text normalizes to None
    desc_tr = al.description_text.translation.add()
    desc_tr.language = "en"
    desc_tr.text = "Route detour"

    ap = al.active_period.add()
    ap.start = 1_764_800_000
    # Leave ap.end unset -> None

    ie1 = al.informed_entity.add()
    ie1.route_id = "301"
    ie1.direction_id = 0  # explicit zero

    ie2 = al.informed_entity.add()
    ie2.trip.trip_id = "trip-9"
    ie2.trip.route_id = "302"
    ie2.trip.direction_id = 1

    _, batch = loader._parse_snapshot(feed.SerializeToString())

    assert batch.schema.equals(GTFS_RT_SCHEMAS["service_alerts"])
    rows = batch.to_pylist()
    assert len(rows) == 2
    assert rows[0]["header_text"] is None
    assert rows[0]["description_text"] == "Route detour"
    assert rows[0]["active_period"] == [{"start": 1_764_800_000, "end": None}]
    assert rows[0]["route_id"] == "301"
    assert rows[0]["direction_id"] == 0
    assert rows[0]["trip_id"] is None

    # Selector 2 falls back to nested trip descriptor for route_id and direction_id.
    assert rows[1]["route_id"] == "302"
    assert rows[1]["direction_id"] == 1
    assert rows[1]["trip_id"] == "trip-9"


def test_preserves_system_wide_alert_without_selectors(
    fake_s3, thread_pool, target_date
):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    entity = feed.entity.add()
    entity.id = "sys-1"
    entity.alert.effect = 8

    _, batch = loader._parse_snapshot(feed.SerializeToString())
    rows = batch.to_pylist()
    assert len(rows) == 1
    assert rows[0]["entity_id"] == "sys-1"
    assert rows[0]["active_period"] is None
    assert rows[0]["route_id"] is None
    assert rows[0]["stop_id"] is None


def test_skips_non_alert_entities(fake_s3, thread_pool, target_date):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    entity = feed.entity.add()
    entity.id = "tu-1"
    entity.trip_update.trip.trip_id = "t1"

    _, batch = loader._parse_snapshot(feed.SerializeToString())
    assert batch.num_rows == 0
    assert batch.schema.equals(GTFS_RT_SCHEMAS["service_alerts"])
