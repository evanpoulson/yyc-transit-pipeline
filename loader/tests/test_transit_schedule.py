"""Tests for TransitScheduleLoader GTFS Static archiving and Parquet loading."""

import io
import tarfile
import zipfile

import pyarrow.parquet as pq
import pytest

from loader.schemas import TRANSIT_SCHEDULE_SCHEMAS
from loader.sources.transit_schedule import TransitScheduleLoader


def _make_loader(fake_s3, thread_pool, target_date) -> TransitScheduleLoader:
    return TransitScheduleLoader(
        s3_client=fake_s3,
        bucket="test-bucket",
        thread_pool=thread_pool,
        target_date=target_date,
    )


def _make_schedule_zip(
    *,
    agency_name: str = "Calgary Transit",
    omit_table: str | None = None,
) -> bytes:
    """Build a minimal valid 8-table GTFS Static zip archive in memory."""

    tables = {
        # Deliberately omit optional agency_phone to verify missing columns become typed nulls.
        "agency.txt": (
            "agency_name,agency_url,agency_timezone,agency_lang\n"
            f"{agency_name},https://calgarytransit.com,America/Edmonton,\n"
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "001,1,1,1,1,1,0,0,20261201,20261231\n"
        ),
        "calendar_dates.txt": "service_id,date,exception_type\n",
        "routes.txt": (
            "route_id,route_short_name,route_long_name,route_desc,route_type,route_url,route_color,route_text_color\n"
            "001,1,Bowness,,3,,,\n"
        ),
        "shapes.txt": (
            "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence,shape_dist_traveled\n"
            "shp1,51.05,-114.07,1,0.0\n"
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence,pickup_type,drop_off_type,shape_dist_traveled,timepoint\n"
            "0099,25:10:00,25:10:00,0500,1,0,0,,1\n"
        ),
        "stops.txt": (
            "stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,location_type\n"
            "0500,0500,Main St,,51.05,-114.07,,,0\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign,direction_id,block_id,shape_id\n"
            "001,001,0099,Downtown,0,blk1,shp1\n"
        ),
    }

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for filename, content in tables.items():
            if filename == omit_table:
                continue
            zf.writestr(filename, content)
    return buf.getvalue()


def test_empty_day_skips_cleanly_without_error_or_upload(
    fake_s3, thread_pool, target_date, caplog
):
    loader = _make_loader(fake_s3, thread_pool, target_date)

    with caplog.at_level("INFO"):
        loader.run()

    assert fake_s3.uploaded == {}
    assert any("skipping bronze load" in r.getMessage() for r in caplog.records)


def test_archives_all_zips_parses_latest_and_logs_per_table_rows(
    fake_s3, thread_pool, target_date, caplog
):
    loader = _make_loader(fake_s3, thread_pool, target_date)
    k1 = "raw/transit_schedule/2026/12/04/00/transit_schedule_1000.zip"
    k2 = "raw/transit_schedule/2026/12/04/12/transit_schedule_2000.zip"
    zip1 = _make_schedule_zip(agency_name="Old Agency")
    zip2 = _make_schedule_zip(agency_name="Latest Agency")
    fake_s3.objects = {k1: zip1, k2: zip2}

    with caplog.at_level("INFO"):
        loader.run()

    archive_key = "archive/transit_schedule/date=2026-12-04/raw.tar.zst"
    expected_bronze_keys = {
        f"bronze/transit_schedule/{table}/date=2026-12-04/{table}.parquet"
        for table in TRANSIT_SCHEDULE_SCHEMAS
    }
    assert set(fake_s3.uploaded) == {archive_key, *expected_bronze_keys}
    assert fake_s3.uploaded_content_types[archive_key] == "application/zstd"

    # Both raw zips are preserved in the archive.
    with tarfile.open(fileobj=io.BytesIO(fake_s3.uploaded[archive_key]), mode="r:zst") as tf:
        archived = {m.name: tf.extractfile(m).read() for m in tf.getmembers()}
    assert archived == {k1: zip1, k2: zip2}

    # Every bronze table conforms strictly to its declared schema.
    for table_name, expected_schema in TRANSIT_SCHEDULE_SCHEMAS.items():
        key = f"bronze/transit_schedule/{table_name}/date=2026-12-04/{table_name}.parquet"
        tbl = pq.read_table(io.BytesIO(fake_s3.uploaded[key]))
        assert tbl.schema.equals(expected_schema)

    # Latest zip won, omitted optional columns became NULL, empty cells became NULL.
    agency = pq.read_table(
        io.BytesIO(
            fake_s3.uploaded["bronze/transit_schedule/agency/date=2026-12-04/agency.parquet"]
        )
    ).to_pylist()
    assert agency == [
        {
            "agency_name": "Latest Agency",
            "agency_url": "https://calgarytransit.com",
            "agency_timezone": "America/Edmonton",
            "agency_lang": None,
            "agency_phone": None,
        }
    ]

    # Numeric-looking IDs and >24h overnight GTFS times stay strings.
    stop_times = pq.read_table(
        io.BytesIO(
            fake_s3.uploaded[
                "bronze/transit_schedule/stop_times/date=2026-12-04/stop_times.parquet"
            ]
        )
    ).to_pylist()
    assert stop_times[0]["trip_id"] == "0099"
    assert stop_times[0]["stop_id"] == "0500"
    assert stop_times[0]["arrival_time"] == "25:10:00"
    assert stop_times[0]["shape_dist_traveled"] is None

    # Per-table row counts logged at INFO.
    messages = [r.getMessage() for r in caplog.records if r.levelname == "INFO"]
    assert any("wrote 1 rows for agency" in m for m in messages)
    assert any("wrote 0 rows for calendar_dates" in m for m in messages)


def test_corrupt_zip_archives_raw_before_failing_with_no_bronze_uploads(
    fake_s3, thread_pool, target_date
):
    loader = _make_loader(fake_s3, thread_pool, target_date)
    key = "raw/transit_schedule/2026/12/04/00/transit_schedule_1000.zip"
    fake_s3.objects = {key: b"not-a-valid-zip"}

    with pytest.raises(zipfile.BadZipFile):
        loader.run()

    # Raw zip was archived before parsing failed; zero bronze tables were uploaded.
    assert list(fake_s3.uploaded) == [
        "archive/transit_schedule/date=2026-12-04/raw.tar.zst"
    ]


def test_missing_table_fails_before_uploading_any_bronze_tables(
    fake_s3, thread_pool, target_date
):
    loader = _make_loader(fake_s3, thread_pool, target_date)
    key = "raw/transit_schedule/2026/12/04/00/transit_schedule_1000.zip"
    # Omit the last table ("trips.txt") so earlier tables would have been converted first.
    fake_s3.objects = {key: _make_schedule_zip(omit_table="trips.txt")}

    with pytest.raises(KeyError):
        loader.run()

    # Atomic bronze invariant: no partial table set uploaded to bronze/.
    assert not any(k.startswith("bronze/") for k in fake_s3.uploaded)
