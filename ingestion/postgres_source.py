from __future__ import annotations

import re

import psycopg2
from psycopg2.extras import RealDictCursor

from ingestion.config import Settings
from ingestion.warehouse import load_raw_records


_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")


def ingest_postgres(settings: Settings) -> int:
    table = settings.source_pg_table
    if not _TABLE_RE.match(table):
        raise ValueError(f"Unsupported source table name: {table}")

    with psycopg2.connect(
        host=settings.source_pg_host,
        port=settings.source_pg_port,
        dbname=settings.source_pg_db,
        user=settings.source_pg_user,
        password=settings.source_pg_password,
    ) as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(f"SELECT * FROM {table}")  # table name validated above
            rows = cur.fetchall()

    records = [dict(row) for row in rows]
    return load_raw_records(
        settings,
        table_name=settings.source_pg_raw_table,
        source="postgres",
        records=records,
    )
