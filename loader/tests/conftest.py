"""Shared fixtures and fakes for the loader test suite.

FakeS3 stores objects and captured uploads in memory so every loader test
exercises real protobuf/CSV parsing, Parquet writing, and zstd archiving
without touching AWS.
"""

import io
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from unittest.mock import Mock

import pyarrow as pa
import pytest
from google.transit import gtfs_realtime_pb2

from loader.base_loader import Loader
from loader.gtfs_rt_loader import GtfsRtLoader


class FakeS3:
    """In-memory stand-in for the subset of boto3 S3 client methods used by Loader."""

    def __init__(self, objects: dict[str, bytes | Exception] | None = None):
        self.objects: dict[str, bytes | Exception] = dict(objects or {})
        self.uploaded: dict[str, bytes] = {}
        self.uploaded_content_types: dict[str, str] = {}
        self.list_calls: list[dict] = []

    def get_paginator(self, operation_name: str):
        assert operation_name == "list_objects_v2"
        s3 = self

        class _Paginator:
            def paginate(self, *, Bucket: str, Prefix: str):
                s3.list_calls.append({"Bucket": Bucket, "Prefix": Prefix})
                matching = sorted(k for k in s3.objects if k.startswith(Prefix))
                yield {"Contents": [{"Key": k} for k in matching]}

        return _Paginator()

    def get_object(self, *, Bucket: str, Key: str) -> dict:
        value = self.objects[Key]
        if isinstance(value, Exception):
            raise value
        return {"Body": io.BytesIO(value)}

    def upload_file(
        self,
        *,
        Filename: str,
        Bucket: str,
        Key: str,
        ExtraArgs: dict | None = None,
    ) -> None:
        self.uploaded[Key] = Path(Filename).read_bytes()
        if ExtraArgs and "ContentType" in ExtraArgs:
            self.uploaded_content_types[Key] = ExtraArgs["ContentType"]


class FakeLoader(Loader):
    source_name = "test_source"
    source_path = "raw/test_source/"
    raw_extension = "test"
    max_in_flight = 2

    def run(self) -> None:
        pass


class FakeGtfsRtLoader(GtfsRtLoader):
    source_name = "test_rt"
    source_path = "raw/test_rt/"
    data_schema = pa.schema(
        [
            ("header_timestamp", pa.int64()),
            ("entity_id", pa.string()),
        ]
    )
    row_group_size = 2
    max_in_flight = 2

    def _append_entity(
        self,
        entity: gtfs_realtime_pb2.FeedEntity,
        header_timestamp: int | None,
        buf: dict[str, list],
    ) -> None:
        buf["header_timestamp"].append(header_timestamp)
        buf["entity_id"].append(entity.id or None)


@pytest.fixture
def target_date() -> date:
    return date(2026, 12, 4)


@pytest.fixture
def thread_pool():
    with ThreadPoolExecutor(max_workers=4) as pool:
        yield pool


@pytest.fixture
def fake_s3() -> FakeS3:
    return FakeS3()


@pytest.fixture
def fake_loader(thread_pool, target_date) -> FakeLoader:
    return FakeLoader(
        s3_client=Mock(),
        bucket="test-bucket",
        thread_pool=thread_pool,
        target_date=target_date,
    )


@pytest.fixture
def fake_rt_loader(fake_s3, thread_pool, target_date) -> FakeGtfsRtLoader:
    return FakeGtfsRtLoader(
        s3_client=fake_s3,
        bucket="test-bucket",
        thread_pool=thread_pool,
        target_date=target_date,
    )
