"""Tests for shared S3 lakehouse primitives in base_loader.Loader."""

import threading
import time
from unittest.mock import Mock

import pytest


def test_get_raw_paths_filters_extension_across_pages(fake_loader):
    paginator = Mock()
    paginator.paginate.return_value = [
        {
            "Contents": [
                {"Key": "raw/test_source/2026/12/04/"},
                {"Key": "raw/test_source/2026/12/04/00/a.test"},
                {"Key": "raw/test_source/2026/12/04/00/stray.json"},
            ]
        },
        {
            "Contents": [
                {"Key": "raw/test_source/2026/12/04/01/empty.test"},
            ]
        },
        {},  # Empty page without Contents key
    ]
    fake_loader.s3_client.get_paginator.return_value = paginator

    paths = fake_loader._get_raw_paths()

    paginator.paginate.assert_called_once_with(
        Bucket="test-bucket",
        Prefix="raw/test_source/2026/12/04/",
    )
    assert paths == [
        "raw/test_source/2026/12/04/00/a.test",
        "raw/test_source/2026/12/04/01/empty.test",
    ]


def test_iter_raw_objects_preserves_order_and_bounds_concurrency(fake_loader):
    keys = [f"k{i}" for i in range(6)]
    lock = threading.Lock()
    in_flight = 0
    peak_in_flight = 0

    def slow_first_download(key: str) -> bytes:
        nonlocal in_flight, peak_in_flight
        with lock:
            in_flight += 1
            peak_in_flight = max(peak_in_flight, in_flight)
        try:
            # Earlier keys sleep longer so out-of-order completion would expose ordering bugs.
            if key in ("k0", "k2"):
                time.sleep(0.03)
            return key.encode()
        finally:
            with lock:
                in_flight -= 1

    fake_loader._get_raw_object = slow_first_download

    results = [
        (key, future.result())
        for key, future in fake_loader._iter_raw_objects(keys, max_in_flight=2)
    ]

    assert results == [(k, k.encode()) for k in keys]
    assert peak_in_flight <= 2


def test_iter_raw_objects_rejects_non_positive_limit(fake_loader):
    with pytest.raises(ValueError, match="max_in_flight"):
        list(fake_loader._iter_raw_objects(["k1"], max_in_flight=0))


@pytest.mark.parametrize(
    "layer, table, expected",
    [
        ("bronze", "data", "bronze/test_source/data/date=2026-12-04/data.parquet"),
        (
            "bronze",
            "capture_log",
            "bronze/test_source/capture_log/date=2026-12-04/capture_log.parquet",
        ),
        ("archive", None, "archive/test_source/date=2026-12-04/raw.tar.zst"),
    ],
)
def test_build_key_formats_lakehouse_paths(fake_loader, layer, table, expected):
    assert fake_loader._build_key(layer=layer, table=table) == expected


@pytest.mark.parametrize(
    "layer, table",
    [
        ("bronze", None),
        ("bronze", ""),
        ("silver", "data"),
    ],
)
def test_build_key_rejects_invalid_layer_or_missing_table(fake_loader, layer, table):
    with pytest.raises(ValueError):
        fake_loader._build_key(layer=layer, table=table)


def test_upload_file_streams_with_content_type_and_logs(fake_loader, tmp_path, caplog):
    local_file = tmp_path / "raw.tar.zst"
    local_file.write_bytes(b"compressed-bytes")

    with caplog.at_level("INFO"):
        fake_loader._upload_file(
            local_path=str(local_file),
            key="archive/test_source/date=2026-12-04/raw.tar.zst",
            content_type="application/zstd",
        )

    fake_loader.s3_client.upload_file.assert_called_once_with(
        Filename=str(local_file),
        Bucket="test-bucket",
        Key="archive/test_source/date=2026-12-04/raw.tar.zst",
        ExtraArgs={"ContentType": "application/zstd"},
    )
    assert any(
        "test_source" in r.getMessage()
        and "archive/test_source/date=2026-12-04/raw.tar.zst" in r.getMessage()
        for r in caplog.records
    )
