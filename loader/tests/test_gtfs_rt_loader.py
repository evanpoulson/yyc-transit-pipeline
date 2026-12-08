"""Tests for the shared GTFS-RT bronze pipeline in gtfs_rt_loader.GtfsRtLoader."""

import io
import tarfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from google.protobuf import message
from google.transit import gtfs_realtime_pb2


def _make_feed(
    entity_ids: list[str],
    header_timestamp: int | None = 1_764_806_400,
) -> bytes:
    """Serialize a minimal valid GTFS-RT FeedMessage with the given entity IDs."""

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    if header_timestamp is not None:
        feed.header.timestamp = header_timestamp
    for eid in entity_ids:
        entity = feed.entity.add()
        entity.id = eid
    return feed.SerializeToString()


def test_parse_snapshot_rejects_corrupt_and_truncated_proto2(fake_rt_loader):
    with pytest.raises(message.DecodeError):
        fake_rt_loader._parse_snapshot(b"\xff\xffnot-a-protobuf")

    # Proto2 ParseFromString accepts wire-valid payloads missing required fields;
    # IsInitialized() must reject a FeedMessage without required gtfs_realtime_version.
    incomplete = gtfs_realtime_pb2.FeedMessage()
    incomplete.header.timestamp = 1_764_806_400
    raw_incomplete = incomplete.SerializePartialToString()
    with pytest.raises(message.DecodeError):
        fake_rt_loader._parse_snapshot(raw_incomplete)

    # Omitted optional header.timestamp must decode as None, not 0.
    header_ts, batch = fake_rt_loader._parse_snapshot(
        _make_feed(["e1"], header_timestamp=None)
    )
    assert header_ts is None
    assert batch.schema.equals(fake_rt_loader.data_schema)
    assert batch.to_pydict() == {"header_timestamp": [None], "entity_id": ["e1"]}


def test_append_capture_log_parses_epoch_or_sets_none(fake_rt_loader):
    log = fake_rt_loader._new_buffer(fake_rt_loader.capture_log_schema)
    fake_rt_loader._append_capture_log(
        log,
        key="raw/test_rt/2026/12/04/00/test_rt_1764806400.pb",
        status="ok",
        header_timestamp=1_764_806_399,
        byte_size=128,
        row_count=3,
    )
    fake_rt_loader._append_capture_log(
        log,
        key="raw/test_rt/2026/12/04/00/malformed.pb",
        status="parse_failed",
        byte_size=4,
    )

    assert log["capture_timestamp"] == [1_764_806_400, None]
    assert log["status"] == ["ok", "parse_failed"]
    assert log["row_count"] == [3, None]


def test_run_raises_when_no_raw_keys_discovered(fake_rt_loader, fake_s3):
    with pytest.raises(RuntimeError, match="No raw keys discovered"):
        fake_rt_loader.run()
    assert fake_s3.uploaded == {}


def test_run_mixed_outcomes_archives_corrupt_flushes_row_groups_and_logs(
    fake_rt_loader, fake_s3, caplog
):
    k1 = "raw/test_rt/2026/12/04/00/test_rt_1000.pb"
    k2 = "raw/test_rt/2026/12/04/00/test_rt_1010.pb"
    k3 = "raw/test_rt/2026/12/04/00/test_rt_1020.pb"
    k4 = "raw/test_rt/2026/12/04/00/test_rt_1030.pb"

    blob1 = _make_feed(["e1", "e2"], header_timestamp=1000)
    blob2 = _make_feed(["e3"], header_timestamp=1010)
    corrupt_blob = b"\xff\xfe\xfdcorrupt"
    s3_err = ClientError(
        {"Error": {"Code": "InternalError", "Message": "boom"}}, "GetObject"
    )

    fake_s3.objects = {k1: blob1, k2: blob2, k3: corrupt_blob, k4: s3_err}

    with caplog.at_level("WARNING"):
        fake_rt_loader.run()

    data_key = "bronze/test_rt/data/date=2026-12-04/data.parquet"
    log_key = "bronze/test_rt/capture_log/date=2026-12-04/capture_log.parquet"
    archive_key = "archive/test_rt/date=2026-12-04/raw.tar.zst"

    assert set(fake_s3.uploaded) == {data_key, log_key, archive_key}
    assert fake_s3.uploaded_content_types[archive_key] == "application/zstd"

    # Data Parquet has all 3 decoded rows flushed across 2 row groups (row_group_size=2).
    pf = pq.ParquetFile(io.BytesIO(fake_s3.uploaded[data_key]))
    assert pf.num_row_groups == 2
    data_table = pf.read()
    assert data_table.schema.equals(fake_rt_loader.data_schema)
    assert data_table.to_pydict() == {
        "header_timestamp": [1000, 1000, 1010],
        "entity_id": ["e1", "e2", "e3"],
    }

    # Capture log records every discovered key with accurate status and metrics.
    log_table = pq.read_table(io.BytesIO(fake_s3.uploaded[log_key]))
    assert log_table.schema.equals(fake_rt_loader.capture_log_schema)
    assert log_table.to_pydict() == {
        "object_key": [k1, k2, k3, k4],
        "capture_timestamp": [1000, 1010, 1020, 1030],
        "header_timestamp": [1000, 1010, None, None],
        "status": ["ok", "ok", "parse_failed", "download_failed"],
        "byte_size": [len(blob1), len(blob2), len(corrupt_blob), None],
        "row_count": [2, 1, None, None],
    }

    # Archive preserves unmodified raw bytes of all downloaded objects, including corrupt ones.
    with tarfile.open(fileobj=io.BytesIO(fake_s3.uploaded[archive_key]), mode="r:zst") as tf:
        archived = {m.name: tf.extractfile(m).read() for m in tf.getmembers()}
    assert archived == {k1: blob1, k2: blob2, k3: corrupt_blob}

    assert any(r.levelname == "WARNING" and k4 in r.getMessage() for r in caplog.records)


def test_run_skips_empty_data_and_empty_archive_uploads(fake_rt_loader, fake_s3):
    # Case 1: every download fails -> upload capture_log only.
    k1 = "raw/test_rt/2026/12/04/00/test_rt_1000.pb"
    fake_s3.objects = {
        k1: ClientError(
            {"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject"
        )
    }
    fake_rt_loader.run()
    assert set(fake_s3.uploaded) == {
        "bronze/test_rt/capture_log/date=2026-12-04/capture_log.parquet"
    }

    # Case 2: snapshots download cleanly but produce 0 rows -> upload capture_log + archive, skip data.
    fake_s3.uploaded.clear()
    fake_s3.objects = {k1: _make_feed([], header_timestamp=1000)}
    fake_rt_loader.run()
    assert set(fake_s3.uploaded) == {
        "bronze/test_rt/capture_log/date=2026-12-04/capture_log.parquet",
        "archive/test_rt/date=2026-12-04/raw.tar.zst",
    }


def test_run_propagates_arrow_schema_errors(fake_rt_loader, fake_s3):
    k1 = "raw/test_rt/2026/12/04/00/test_rt_1000.pb"
    fake_s3.objects = {k1: _make_feed(["e1"])}

    def broken_append(entity, header_timestamp, buf):
        buf["header_timestamp"].append("not-an-int")
        buf["entity_id"].append(entity.id)

    fake_rt_loader._append_entity = broken_append

    with pytest.raises((pa.ArrowInvalid, pa.ArrowTypeError)):
        fake_rt_loader.run()
    assert fake_s3.uploaded == {}
