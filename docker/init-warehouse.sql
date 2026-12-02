CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;

CREATE TABLE IF NOT EXISTS raw.raw_csv_records (
    _load_id BIGSERIAL PRIMARY KEY,
    _loaded_at TIMESTAMPTZ NOT NULL,
    _source TEXT NOT NULL,
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.raw_api_records (
    _load_id BIGSERIAL PRIMARY KEY,
    _loaded_at TIMESTAMPTZ NOT NULL,
    _source TEXT NOT NULL,
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.raw_postgres_records (
    _load_id BIGSERIAL PRIMARY KEY,
    _loaded_at TIMESTAMPTZ NOT NULL,
    _source TEXT NOT NULL,
    payload JSONB NOT NULL
);
