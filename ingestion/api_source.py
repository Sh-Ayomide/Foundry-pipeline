from __future__ import annotations

from typing import Any

import requests

from ingestion.config import Settings
from ingestion.warehouse import load_raw_records


def ingest_api(settings: Settings) -> int:
    url = settings.source_api_base_url.rstrip("/") + "/" + settings.source_api_endpoint.lstrip("/")
    headers: dict[str, str] = {}
    if settings.source_api_key and settings.source_api_key != "replace_me_if_needed":
        headers[settings.source_api_key_header] = settings.source_api_key

    response = requests.get(url, headers=headers, timeout=30)
    response.raise_for_status()
    payload: Any = response.json()

    if isinstance(payload, list):
        records = [item if isinstance(item, dict) else {"value": item} for item in payload]
    elif isinstance(payload, dict):
        records = [payload]
    else:
        records = [{"value": payload}]

    return load_raw_records(
        settings,
        table_name=settings.source_api_raw_table,
        source="api",
        records=records,
    )
