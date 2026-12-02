from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from typing import Any, Iterable

import psycopg2
from psycopg2.extras import Json, execute_values

from ingestion.config import Settings


_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _qualified_raw_table(settings: Settings, table_name: str) -> str:
    schema = settings.warehouse_schema_raw
    if not _IDENTIFIER_RE.match(schema):
        raise ValueError(f"Unsupported warehouse schema name: {schema}")
    if not _IDENTIFIER_RE.match(table_name):
        raise ValueError(f"Unsupported raw table name: {table_name}")
    return f"{schema}.{table_name}"


def get_connection(settings: Settings):
    return psycopg2.connect(
        host=settings.warehouse_host,
        port=settings.warehouse_port,
        dbname=settings.warehouse_db,
        user=settings.warehouse_user,
        password=settings.warehouse_password,
    )


def ensure_raw_table(settings: Settings, table_name: str) -> None:
    schema = settings.warehouse_schema_raw
    if not _IDENTIFIER_RE.match(schema):
        raise ValueError(f"Unsupported warehouse schema name: {schema}")
    qualified = _qualified_raw_table(settings, table_name)
    sql = f"""
    CREATE SCHEMA IF NOT EXISTS {schema};
    CREATE TABLE IF NOT EXISTS {qualified} (
        _load_id BIGSERIAL PRIMARY KEY,
        _loaded_at TIMESTAMPTZ NOT NULL,
        _source TEXT NOT NULL,
        payload JSONB NOT NULL
    );
    """
    with get_connection(settings) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()


def load_raw_records(
    settings: Settings,
    *,
    table_name: str,
    source: str,
    records: Iterable[dict[str, Any]],
) -> int:
    rows = list(records)
    if not rows:
        return 0

    ensure_raw_table(settings, table_name)
    qualified = _qualified_raw_table(settings, table_name)
    loaded_at = datetime.now(timezone.utc)
    values = [(loaded_at, source, Json(record)) for record in rows]

    with get_connection(settings) as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                f"INSERT INTO {qualified} (_loaded_at, _source, payload) VALUES %s",
                values,
            )
        conn.commit()
    return len(rows)
