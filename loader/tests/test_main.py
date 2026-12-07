"""Tests for the loader CLI entrypoint in loader.__main__."""

import argparse
import os
from datetime import UTC, date, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from loader import __main__ as loader_main


@pytest.mark.parametrize("bad_date", ["20261204", "2026-W01-1", "2026-13-01", "nope"])
def test_parse_date_rejects_non_yyyy_mm_dd(bad_date):
    with pytest.raises(argparse.ArgumentTypeError):
        loader_main._parse_date(bad_date)


def test_parse_args_requires_single_known_source():
    with pytest.raises(SystemExit):
        loader_main._parse_args([])
    with pytest.raises(SystemExit):
        loader_main._parse_args(["--source", "all"])


def test_main_constructs_only_selected_loader_and_sizes_pools():
    seen: dict = {}

    def capture_init(self, s3_client, bucket, thread_pool, target_date):
        seen["bucket"] = bucket
        seen["target_date"] = target_date
        seen["max_workers"] = thread_pool._max_workers

    with (
        patch.dict(
            os.environ,
            {"S3_BUCKET_NAME": "lake-bucket", "AWS_REGION": "ca-central-1"},
            clear=False,
        ),
        patch("loader.__main__.boto3.client") as mock_boto,
        patch.object(loader_main.TripUpdatesLoader, "__init__", capture_init),
        patch.object(loader_main.TripUpdatesLoader, "run", MagicMock()) as mock_run,
        patch.object(
            loader_main.TransitScheduleLoader,
            "__init__",
            side_effect=AssertionError("unused loader must not be constructed"),
        ),
    ):
        loader_main.main(["--source", "trip_updates"])

    mock_run.assert_called_once()
    assert seen["bucket"] == "lake-bucket"
    assert seen["target_date"] == (datetime.now(UTC) - timedelta(days=1)).date()
    assert seen["max_workers"] == loader_main.TripUpdatesLoader.max_in_flight
    assert mock_boto.call_args.kwargs["region_name"] == "ca-central-1"
    assert mock_boto.call_args.kwargs["config"].max_pool_connections == 16


def test_main_uses_explicit_date_and_floors_connection_pool():
    seen: dict = {}

    def capture_init(self, s3_client, bucket, thread_pool, target_date):
        seen["target_date"] = target_date
        seen["max_workers"] = thread_pool._max_workers

    with (
        patch.dict(
            os.environ,
            {"S3_BUCKET_NAME": "lake-bucket", "AWS_REGION": "ca-central-1"},
            clear=False,
        ),
        patch("loader.__main__.boto3.client") as mock_boto,
        patch.object(loader_main.TransitScheduleLoader, "__init__", capture_init),
        patch.object(loader_main.TransitScheduleLoader, "run", MagicMock()),
    ):
        loader_main.main(
            [
                "--source",
                "transit_schedule",
                "--date",
                "2026-11-23",
                "--log-level",
                "debug",
            ]
        )

    assert seen == {"target_date": date(2026, 11, 23), "max_workers": 1}
    assert mock_boto.call_args.kwargs["config"].max_pool_connections == 10


def test_main_exits_nonzero_on_missing_env_or_loader_failure(caplog):
    with (
        patch.dict(os.environ, {}, clear=True),
        caplog.at_level("ERROR"),
        pytest.raises(SystemExit) as exc_info,
    ):
        loader_main.main(["--source", "service_alerts"])
    assert exc_info.value.code == 1
    assert any("S3_BUCKET_NAME" in r.getMessage() for r in caplog.records)

    caplog.clear()
    with (
        patch.dict(
            os.environ,
            {"S3_BUCKET_NAME": "lake-bucket", "AWS_REGION": "ca-central-1"},
            clear=False,
        ),
        patch("loader.__main__.boto3.client"),
        patch.object(
            loader_main.ServiceAlertsLoader,
            "run",
            side_effect=RuntimeError("boom"),
        ),
        caplog.at_level("ERROR"),
        pytest.raises(SystemExit) as exc_info,
    ):
        loader_main.main(["--source", "service_alerts", "--date", "2026-12-04"])
    assert exc_info.value.code == 1
    assert any("service_alerts" in r.getMessage() for r in caplog.records)
