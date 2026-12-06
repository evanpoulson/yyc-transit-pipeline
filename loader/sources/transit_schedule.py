"""Bronze loader for the transit_schedule GTFS-ST feed."""

import io
import logging
import resource
import sys
import tarfile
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

    @staticmethod
    def _write_table(
        zf: zipfile.ZipFile,
        table_name: str,
        schema: pa.Schema,
        local_path: str
    ) -> int:
        """"""

        rows = 0
        with (
            zf.open(f"{table_name}.txt") as member,
            pcsv.open_csv(
                member,
                read_options=pcsv.ReadOptions(block_size=16 * 1024 * 1024),
                convert_options=pcsv.ConvertOptions(
                    column_types=schema,
                    include_columns=schema.names,
                    include_missing_columns=True,
                    null_values=[""],
                    strings_can_be_null=True,
                ),
            ) as reader,
            pq.ParquetWriter(local_path, schema, compression="zstd") as writer,
        ):
            for batch in reader:
                writer.write_batch(batch)
                rows += batch.num_rows
        return rows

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
            total_rows = 0
            archived_count = 0
            latest_blob = b""

            with TemporaryDirectory() as tmpdir:
                archive_path = f"{tmpdir}/raw.tar.zst"
                with tarfile.open(archive_path, "w:zst") as archive:
                    for key in keys:
                        raw = self._get_raw_object(key)
                        # Archive raw bytes before parsing so corrupt zips stay recoverable.
                        tarinfo = tarfile.TarInfo(name=key)
                        tarinfo.size = len(raw)
                        archive.addfile(tarinfo=tarinfo, fileobj=io.BytesIO(raw))
                        archived_count += 1
                        latest_blob = raw

                self._upload_file(
                    local_path=archive_path,
                    key=self._build_key(layer="archive"),
                    content_type="application/zstd",
                )

                with zipfile.ZipFile(io.BytesIO(latest_blob)) as zf:
                    for table_name, schema in self.table_schemas.items():
                        local_path = f"{tmpdir}/{table_name}.parquet"
                        rows = self._write_table(zf, table_name, schema, local_path)
                        total_rows += rows

                for table_name in self.table_schemas:
                    self._upload_file(
                        local_path=f"{tmpdir}/{table_name}.parquet",
                        key=self._build_key(layer="bronze", table=table_name),
                    )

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