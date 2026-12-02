from __future__ import annotations

import os
from dataclasses import dataclass, field


def _getenv(name: str, default: str = "") -> str:
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _getenv_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return int(value)


@dataclass(frozen=True)
class Settings:
    project_name: str = field(default_factory=lambda: _getenv("PROJECT_NAME", "foundry-pipe"))
    env: str = field(default_factory=lambda: _getenv("ENV", "dev"))
    log_level: str = field(default_factory=lambda: _getenv("LOG_LEVEL", "INFO"))
    pipeline_schedule: str = field(default_factory=lambda: _getenv("PIPELINE_SCHEDULE", "daily"))
    pipeline_sources: str = field(default_factory=lambda: _getenv("PIPELINE_SOURCES", "csv,api,postgres"))

    warehouse_provider: str = field(default_factory=lambda: _getenv("WAREHOUSE_PROVIDER", "postgres"))
    warehouse_host: str = field(default_factory=lambda: _getenv("WAREHOUSE_HOST", "postgres-warehouse"))
    warehouse_port: int = field(default_factory=lambda: _getenv_int("WAREHOUSE_PORT", 5432))
    warehouse_db: str = field(default_factory=lambda: _getenv("WAREHOUSE_DB", "warehouse"))
    warehouse_user: str = field(default_factory=lambda: _getenv("WAREHOUSE_USER", "warehouse"))
    warehouse_password: str = field(default_factory=lambda: _getenv("WAREHOUSE_PASSWORD", "warehouse"))
    warehouse_schema_raw: str = field(default_factory=lambda: _getenv("WAREHOUSE_SCHEMA_RAW", "raw"))

    source_csv_path: str = field(default_factory=lambda: _getenv("SOURCE_CSV_PATH", "/opt/airflow/data/incoming/sample.csv"))
    source_csv_raw_table: str = field(default_factory=lambda: _getenv("SOURCE_CSV_RAW_TABLE", "raw_csv_records"))

    source_api_base_url: str = field(default_factory=lambda: _getenv("SOURCE_API_BASE_URL", "https://jsonplaceholder.typicode.com"))
    source_api_endpoint: str = field(default_factory=lambda: _getenv("SOURCE_API_ENDPOINT", "/posts"))
    source_api_key: str = field(default_factory=lambda: _getenv("SOURCE_API_KEY", ""))
    source_api_key_header: str = field(default_factory=lambda: _getenv("SOURCE_API_KEY_HEADER", "Authorization"))
    source_api_raw_table: str = field(default_factory=lambda: _getenv("SOURCE_API_RAW_TABLE", "raw_api_records"))

    source_pg_host: str = field(default_factory=lambda: _getenv("SOURCE_PG_HOST", "postgres-source"))
    source_pg_port: int = field(default_factory=lambda: _getenv_int("SOURCE_PG_PORT", 5432))
    source_pg_db: str = field(default_factory=lambda: _getenv("SOURCE_PG_DB", "sourcedb"))
    source_pg_user: str = field(default_factory=lambda: _getenv("SOURCE_PG_USER", "source"))
    source_pg_password: str = field(default_factory=lambda: _getenv("SOURCE_PG_PASSWORD", "source"))
    source_pg_table: str = field(default_factory=lambda: _getenv("SOURCE_PG_TABLE", "public.source_records"))
    source_pg_raw_table: str = field(default_factory=lambda: _getenv("SOURCE_PG_RAW_TABLE", "raw_postgres_records"))

    @property
    def selected_sources(self) -> list[str]:
        return [s.strip().lower() for s in self.pipeline_sources.split(",") if s.strip()]


def get_settings() -> Settings:
    return Settings()
