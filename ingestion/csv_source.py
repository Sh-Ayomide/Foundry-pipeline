from __future__ import annotations

import csv
from pathlib import Path

from ingestion.config import Settings
from ingestion.warehouse import load_raw_records


def ingest_csv(settings: Settings) -> int:
    path = Path(settings.source_csv_path)
    if not path.exists():
        raise FileNotFoundError(f"CSV source not found: {path}")

    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        records = [dict(row) for row in reader]

    return load_raw_records(
        settings,
        table_name=settings.source_csv_raw_table,
        source="csv",
        records=records,
    )
