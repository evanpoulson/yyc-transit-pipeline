"""CLI entrypoint for running a single source's bronze loader."""

import argparse
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta

import boto3
from botocore.config import Config

from loader.base_loader import Loader
from loader.sources.service_alerts import ServiceAlertsLoader
from loader.sources.transit_schedule import TransitScheduleLoader
from loader.sources.trip_updates import TripUpdatesLoader
from loader.sources.vehicle_positions import VehiclePositionsLoader

logger = logging.getLogger(__name__)

LOADERS: dict[str, type[Loader]] = {
    cls.source_name: cls
    for cls in (
        ServiceAlertsLoader,
        TransitScheduleLoader,
        TripUpdatesLoader,
        VehiclePositionsLoader,
    )
}

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")


def _parse_date(value: str) -> date:
    """Parse a ``YYYY-MM-DD`` date string for argparse."""

    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"invalid date {value!r}; expected YYYY-MM-DD"
        ) from exc
    if parsed.isoformat() != value:
        raise argparse.ArgumentTypeError(
            f"invalid date {value!r}; expected YYYY-MM-DD"
        )
    return parsed


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the bronze loader entrypoint."""

    parser = argparse.ArgumentParser(
        prog="python -m loader",
        description="Run a single source's daily bronze and archive load.",
    )
    parser.add_argument(
        "--source",
        required=True,
        choices=sorted(LOADERS),
        help="Data source to load.",
    )
    parser.add_argument(
        "--date",
        type=_parse_date,
        default=None,
        help="Target UTC date in YYYY-MM-DD format (defaults to yesterday UTC).",
    )
    parser.add_argument(
        "--log-level",
        type=str.upper,
        choices=LOG_LEVELS,
        default=os.environ.get("LOG_LEVEL", "INFO").upper(),
        help="Logging verbosity (defaults to LOG_LEVEL env var or INFO).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Construct and run the requested bronze loader for the target UTC date."""

    args = _parse_args(argv)

    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    try:
        bucket = os.environ["S3_BUCKET_NAME"]
        region = os.environ["AWS_REGION"]
    except KeyError as exc:
        logger.error("Missing required environment variable: %s", exc.args[0])
        raise SystemExit(1) from exc

    target_date = args.date or (datetime.now(UTC) - timedelta(days=1)).date()
    loader_cls = LOADERS[args.source]

    s3_client = boto3.client(
        "s3",
        region_name=region,
        config=Config(max_pool_connections=max(10, loader_cls.max_in_flight)),
    )

    try:
        with ThreadPoolExecutor(max_workers=loader_cls.max_in_flight) as thread_pool:
            loader = loader_cls(
                s3_client=s3_client,
                bucket=bucket,
                thread_pool=thread_pool,
                target_date=target_date,
            )
            loader.run()
    except Exception as exc:
        logger.exception(
            "%s: bronze load failed for %s",
            args.source,
            target_date,
        )
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
