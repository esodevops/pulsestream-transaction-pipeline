"""Generate and preserve the original transaction CSVs."""

import csv
import os
from datetime import datetime, timezone
from pathlib import Path
from shutil import copyfileobj
from tempfile import NamedTemporaryFile

from include.generator import BATCH_SIZE, generate_rows, write_csv

DATA_DIRECTORY = Path("/opt/airflow/data")
ARCHIVE_DIRECTORY = Path("/opt/airflow/output")


def generate_batch(logical_date: datetime, interval_end: datetime | None) -> dict:
    """Save a new batch or read the original CSV on a retry."""
    logical_date = logical_date.astimezone(timezone.utc)
    batch_id = logical_date.strftime("%Y%m%dT%H%M%S")
    if logical_date.microsecond:
        batch_id += logical_date.strftime("-%f")
    path = ARCHIVE_DIRECTORY / f"transactions_{batch_id}.csv"

    if not path.exists():
        rows_per_batch = int(os.environ.get("ROWS_PER_BATCH", str(BATCH_SIZE)))
        rows = generate_rows(rows_per_batch, batch_id, interval_end or logical_date)
        try:
            write_csv(rows, path)
        except FileExistsError:
            pass  # Another attempt already saved the batch.

    with path.open(encoding="utf-8", newline="") as file:
        count = 0
        for _ in csv.DictReader(file):
            count += 1
    print(f"Batch {batch_id} has {count} transactions in {path}")
    return {"batch_id": batch_id, "path": str(path), "count": count}


def archive_existing_csvs() -> int:
    """Copy original batch files to the host without replacing existing copies."""
    copied = 0
    for source in sorted(DATA_DIRECTORY.glob("*.csv")):
        destination = ARCHIVE_DIRECTORY / source.name
        if destination.exists():
            if destination.read_bytes() != source.read_bytes():
                raise ValueError(f"Archive already contains a different file named {source.name}")
            continue

        with NamedTemporaryFile(dir=ARCHIVE_DIRECTORY, delete=False) as temporary:
            temporary_path = Path(temporary.name)
            try:
                with source.open("rb") as file:
                    copyfileobj(file, temporary)
                temporary.close()
                os.link(temporary_path, destination)
                copied += 1
            finally:
                temporary_path.unlink(missing_ok=True)
    return copied
