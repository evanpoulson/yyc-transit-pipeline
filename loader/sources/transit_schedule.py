"""Bronze loader for the transit_schedule GTFS-ST feed."""

import io
import logging
import resource
import sys
import time
import zipfile
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.csv as pcsv
import pyarrow.parquet as pq
from base_loader import Loader
from schemas import TRANSIT_SCHEDULE_SCHEMAS

logger = logging.getLogger(__name__)

class TransitScheduleLoader(Loader):
    """"""

    source_name = "transit_schedule"
    source_path = f"raw/{source_name}/"
    table_schemas = {
        "agency": TRANSIT_SCHEDULE_SCHEMAS["agency"],
        "calendar": TRANSIT_SCHEDULE_SCHEMAS["calendar"],
        "calendar_dates": TRANSIT_SCHEDULE_SCHEMAS["calendar_dates"],
        "routes": TRANSIT_SCHEDULE_SCHEMAS["routes"],
        "shapes": TRANSIT_SCHEDULE_SCHEMAS["shapes"],
        "stop_times": TRANSIT_SCHEDULE_SCHEMAS["stop_times"],
        "stops": TRANSIT_SCHEDULE_SCHEMAS["stops"],
        "trips": TRANSIT_SCHEDULE_SCHEMAS["trips"]
    }
    raw_extension = "zip"
    max_in_flight = 1

    def run(self) -> None:
        """"""

        start_time = time.monotonic()
        logger.info(
            "%s: starting bronze load for %s",
            self.source_name,
            self.target_date,
        )

        keys = self._get_raw_paths()
        logger.info(
            "%s: discovered %d raw objects for %s",
            self.source_name,
            len(keys),
            self.target_date,
        )

        if keys:
            blob = self._get_raw_object(keys[-1])
            with (
                TemporaryDirectory() as tmpdir,
                zipfile.ZipFile(io.BytesIO(blob)) as zf,
            ):
                pass

            elapsed = time.monotonic() - start_time
            # ru_maxrss is reported in bytes on macOS and KiB on Linux/Fargate.
            ru_maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            peak_rss_mb = (
                ru_maxrss / (1024 * 1024) if sys.platform == "darwin" else ru_maxrss / 1024
            )
            logger.info(
                "%s: finished bronze load for %s in %.2fs "
                "(discovered=%d, rows=%d, archived=%d, " 
                "peak_rss=%.1fMB)",
                self.source_name,
                self.target_date,
                elapsed,
                len(keys),
                total_rows,
                archived_count,
                peak_rss_mb,
            )