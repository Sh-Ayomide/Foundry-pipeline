from __future__ import annotations

import argparse
import logging
from typing import Callable

from ingestion.api_source import ingest_api
from ingestion.config import Settings, get_settings
from ingestion.csv_source import ingest_csv
from ingestion.postgres_source import ingest_postgres

try:
    from dotenv import load_dotenv

    load_dotenv()
except Exception:
    pass


SOURCE_HANDLERS: dict[str, Callable[[Settings], int]] = {
    "csv": ingest_csv,
    "api": ingest_api,
    "postgres": ingest_postgres,
}


def run_sources(settings: Settings | None = None, sources: list[str] | None = None) -> dict[str, int]:
    settings = settings or get_settings()
    logging.basicConfig(level=getattr(logging, settings.log_level.upper(), logging.INFO))
    logger = logging.getLogger("foundry-pipe.ingestion")

    selected = sources or settings.selected_sources
    results: dict[str, int] = {}
    for source in selected:
        handler = SOURCE_HANDLERS.get(source)
        if handler is None:
            raise ValueError(f"Unknown source '{source}'. Expected one of: {', '.join(SOURCE_HANDLERS)}")
        logger.info("Ingesting source: %s", source)
        count = handler(settings)
        logger.info("Loaded %s records from %s", count, source)
        results[source] = count
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Foundry Pipe ingestion")
    parser.add_argument("--source", action="append", dest="sources", help="Source to ingest (csv, api, postgres). Can be passed multiple times.")
    args = parser.parse_args()
    results = run_sources(sources=args.sources)
    for source, count in results.items():
        print(f"{source}: {count}")


if __name__ == "__main__":
    main()
