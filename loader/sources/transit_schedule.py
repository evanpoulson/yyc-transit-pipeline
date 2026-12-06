"""Bronze loader for the transit_schedule GTFS-ST feed."""

import io
import logging
import resource
import sys
import tarfile
import time
import zipfile
from tempfile import TemporaryDirectory
from typing import ClassVar

import pyarrow as pa
import pyarrow.csv as pcsv
import pyarrow.parquet as pq

from loader.base_loader import Loader
from loader.schemas import TRANSIT_SCHEDULE_SCHEMAS

logger = logging.getLogger(__name__)


class TransitScheduleLoader(Loader):
    """Bronze loader for the ``transit_schedule`` GTFS Static feed.

    Streams each daily ``.zip`` archive from S3, preserves every discovered
    raw zip in a daily ``raw.tar.zst`` archive, and converts all eight GTFS
    Static ``.txt`` CSV tables from the latest zip into explicitly typed,
    zstd-compressed bronze Parquet files using PyArrow's streaming CSV reader.

    Attributes:
        source_name: Source identifier used in S3 key prefixes and logs.
        source_path: S3 prefix where raw schedule zips are stored.
        table_schemas: Mapping of each GTFS Static table name to its explicit
            PyArrow bronze schema.
        raw_extension: File extension of raw schedule objects (``"zip"``).
        max_in_flight: Maximum concurrent S3 downloads in the sliding window.
    """

    source_name = "transit_schedule"
    source_path = f"raw/{source_name}/"
    table_schemas: ClassVar[dict[str, pa.Schema]] = TRANSIT_SCHEDULE_SCHEMAS
    raw_extension = "zip"
    max_in_flight = 1

    @staticmethod
    def _write_table(
        zf: zipfile.ZipFile,
        table_name: str,
        schema: pa.Schema,
        local_path: str,
    ) -> int:
        """Stream one GTFS Static ``.txt`` table from ``zf`` to a Parquet file.

        Decompresses ``<table_name>.txt`` on the fly in 16 MB CSV blocks,
        enforces ``schema`` (filling any omitted optional columns with typed
        nulls and normalizing only empty cells to ``NULL``), and writes each
        Arrow ``RecordBatch`` directly to a zstd-compressed Parquet file.

        Args:
            zf: Open ``ZipFile`` containing the GTFS Static ``.txt`` files.
            table_name: Table name without the ``.txt`` extension (for example,
                ``"stop_times"``).
            schema: Explicit PyArrow schema for the bronze Parquet table.
            local_path: Destination local path for the Parquet output file.

        Returns:
            Number of data rows written to ``local_path`` (``0`` for a
            header-only table).

        Raises:
            KeyError: If ``<table_name>.txt`` is missing from ``zf``.
            pyarrow.ArrowInvalid: If CSV values cannot be parsed into
                ``schema``.
        """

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
        """Load one day of raw ``transit_schedule`` zips into bronze and archive.

        Lists raw ``.zip`` keys for ``self.target_date``. Because static
        schedules are only published periodically, days with no raw keys log
        and return cleanly without error. When keys are present, all raw zips
        are archived to ``raw.tar.zst`` before parsing so corrupt payloads
        remain recoverable, then all eight tables from the latest zip are
        converted locally into ``tmpdir`` before uploading to bronze so partial
        table sets are never uploaded on failure.
        """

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
        if not keys:
            logger.info(
                "%s: no raw objects for %s, skipping bronze load",
                self.source_name,
                self.target_date,
            )
            return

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
                    logger.info(
                        "%s: wrote %d rows for %s",
                        self.source_name,
                        rows,
                        table_name,
                    )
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
            "(discovered=%d, rows=%d, archived=%d, peak_rss=%.1fMB)",
            self.source_name,
            self.target_date,
            elapsed,
            len(keys),
            total_rows,
            archived_count,
            peak_rss_mb,
        )
