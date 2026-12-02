# Foundry Pipeline

> A batch data pipeline that ingests raw data, transforms it into analytics-ready models, checks quality, and serves the results. Built on dbt and Apache Airflow.

## Table of contents

- [Overview](#overview)
- [Status](#status)
- [Architecture](#architecture)
- [Repository layout](#repository-layout)
- [Prerequisites](#prerequisites)
- [Quick start](#quick-start)
- [Configuration](#configuration)
- [Docker services](#docker-services)
- [Ingestion](#ingestion)
- [dbt project](#dbt-project)
- [Airflow orchestration](#airflow-orchestration)
- [Testing and validation](#testing-and-validation)
- [Troubleshooting](#troubleshooting)
- [Development notes](#development-notes)
- [Open questions](#open-questions)
- [License](#license)

## Overview

Foundry Pipe is a local MVP for a batch data pipeline. It demonstrates an end-to-end pattern:

1. **Ingest** data from configurable sources.
2. **Land** raw records unchanged in a warehouse raw schema.
3. **Transform** raw JSON payloads with dbt into staging, intermediate, and mart models.
4. **Test** data quality with dbt tests.
5. **Orchestrate** the workflow with Apache Airflow.

The project is designed around **stable environment variable names**. You can switch environments, credentials, schedules, and source selections by changing values in `.env`, without renaming keys used by code or config.

## Status

**Local scaffolded.**

Included:
- Docker Compose stack for Airflow + Postgres.
- Airflow DAG: `foundry_pipe_pipeline`.
- Sample ingestion for CSV, HTTP API, and Postgres sources.
- dbt project with staging/intermediate/mart models and basic tests.
- Environment-driven configuration via `.env.example`.

Still TBD / production hardening:
- Final production data sources and volume.
- Production warehouse destination (BigQuery under evaluation).
- Downstream consumers/BI serving layer.
- Monitoring/alerting integrations.
- CI/CD and deployment workflow.
- Secrets management beyond local `.env`.

## Architecture

### Pipeline stages

| Stage | Purpose | Current implementation |
|---|---|---|
| Ingest | Pull data from source systems into a raw landing zone unchanged. | `ingestion/` Python extractors for CSV, API, and Postgres. |
| Store | Keep raw data partitioned by load date/time in raw storage/schema. | Raw JSONB tables in Postgres `raw` schema with `_loaded_at`, `_source`, `payload`. |
| Transform | Clean and model data across staging/intermediate/marts. | dbt models in `dbt/models/`. |
| Quality checks | Validate row counts, nulls, uniqueness, freshness, etc. | dbt schema tests in `dbt/models/marts/schema.yml`. |
| Orchestrate | Schedule, retry, and sequence runs. | Airflow DAG with configurable schedule. |
| Monitor and alert | Track run status, latency, failures. | Env placeholders for alerting/monitoring; integration TBD. |
| Serve | Publish marts to BI/apps/APIs. | Mart tables in warehouse; serving layer TBD. |

### Data flow

```text
CSV file / HTTP API / Source Postgres
                |
                v
        ingestion.run (selected by PIPELINE_SOURCES)
                |
                v
   Warehouse raw schema (JSONB payload + metadata)
                |
                v
             dbt build
   staging views -> intermediate views -> mart tables + tests
                |
                v
        Analytics-ready marts
```

### Raw landing pattern

Ingestion writes every source record into a raw table with the same shape:

| Column | Type | Description |
|---|---|---|
| `_load_id` | `BIGSERIAL` | Load identifier / primary key. |
| `_loaded_at` | `TIMESTAMPTZ` | UTC timestamp when the record was loaded. |
| `_source` | `TEXT` | Source name (`csv`, `api`, `postgres`). |
| `payload` | `JSONB` | Original record payload, unchanged. |

This keeps raw ingestion flexible while dbt handles typed extraction and modeling downstream.

## Repository layout

```text
foundry-pipe/
├── dags/
│   └── foundry_pipeline_dag.py      # Airflow DAG
├── data/
│   └── incoming/
│       └── sample.csv               # Sample CSV input
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml                 # Uses env vars for warehouse connection
│   ├── macros/
│   │   └── generate_schema_name.sql
│   └── models/
│       ├── staging/
│       │   ├── sources.yml
│       │   ├── stg_csv_records.sql
│       │   ├── stg_postgres_records.sql
│       │   └── stg_api_posts.sql
│       ├── intermediate/
│       │   └── int_person_records.sql
│       └── marts/
│           ├── mart_person_records.sql
│           ├── mart_api_posts.sql
│           └── schema.yml           # dbt tests
├── docker/
│   ├── airflow.Dockerfile
│   ├── requirements.txt
│   ├── init-warehouse.sql
│   └── init-source.sql
├── ingestion/
│   ├── __init__.py
│   ├── config.py                    # Runtime env config
│   ├── warehouse.py                 # Raw table creation/loading
│   ├── csv_source.py
│   ├── api_source.py
│   ├── postgres_source.py
│   └── run.py                       # CLI/dispatcher
├── scripts/                         # Helper scripts (planned)
├── tests/
│   ├── conftest.py
│   └── test_config.py
├── docker-compose.yml
├── .env.example
├── .gitignore
└── README.md
```

## Prerequisites

### For Docker/local MVP

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) or Docker Engine + Compose v2
- Enough disk/memory for Airflow + 3 Postgres containers

### For local Python checks

- Python 3.11+ recommended
- Optional: virtual environment
- Python dependencies from `docker/requirements.txt` if running ingestion/dbt outside Docker

## Quick start

### 1. Create your environment file

```powershell
Copy-Item .env.example .env
```

### 2. Set required Airflow keys

Generate a Fernet key:

```powershell
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

If `cryptography` is not installed, you can generate a compatible key with:

```powershell
python -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Update `.env`:

- `AIRFLOW_FERNET_KEY=<generated-fernet-key>`
- `AIRFLOW_SECRET_KEY=<random-secret-string>`

### 3. Start the stack

```powershell
docker compose up --build -d
```

Check service status:

```powershell
docker compose ps
```

### 4. Open Airflow

- URL: `http://localhost:8080`
- Default username: `admin` (unless changed in `.env`)
- Default password: `admin` (unless changed in `.env`)

Trigger the DAG: **`foundry_pipe_pipeline`**.

### 5. Stop the stack

```powershell
docker compose down
```

To remove volumes too (deletes local DB data):

```powershell
docker compose down -v
```

## Configuration

Configuration is environment-driven. `.env.example` is the template; `.env` is your local, gitignored file.

### Configuration principles

- **Stable keys**: code and config refer to fixed variable names.
- **Swappable values**: change values per environment, run, or credential rotation.
- **Selectable behavior**: some variables choose behavior (schedule, sources, provider).

### Environment variable reference

#### Project / runtime

| Variable | Default | Description |
|---|---|---|
| `PROJECT_NAME` | `foundry-pipe` | Project identifier. |
| `ENV` | `dev` | Environment name (`dev`, `staging`, `prod`, etc.). |
| `TIMEZONE` | `UTC` | Container/runtime timezone. |
| `LOG_LEVEL` | `INFO` | Logging level for ingestion. |
| `PIPELINE_SCHEDULE` | `daily` | DAG schedule mode: `daily`, `hourly`, or `manual`. |
| `PIPELINE_DAILY_CRON` | `0 6 * * *` | Cron used when `PIPELINE_SCHEDULE=daily`. |
| `PIPELINE_HOURLY_CRON` | `0 * * * *` | Cron used when `PIPELINE_SCHEDULE=hourly`. |
| `PIPELINE_SOURCES` | `csv,api,postgres` | Comma-separated sources to ingest. |

#### Airflow

| Variable | Default | Description |
|---|---|---|
| `AIRFLOW_UID` | `50000` | Airflow container user ID. |
| `AIRFLOW_GID` | `0` | Airflow container group ID. |
| `AIRFLOW_WEB_PORT` | `8080` | Host port for Airflow webserver. |
| `AIRFLOW_ADMIN_USERNAME` | `admin` | Initial admin username created by init container. |
| `AIRFLOW_ADMIN_PASSWORD` | `admin` | Initial admin password. Change for non-local use. |
| `AIRFLOW_ADMIN_EMAIL` | `admin@example.com` | Initial admin email. |
| `AIRFLOW_FERNET_KEY` | placeholder | Required by Airflow for encrypted connections/variables. |
| `AIRFLOW_SECRET_KEY` | placeholder | Webserver secret key. |
| `AIRFLOW_DATABASE_URL` | local Postgres URL | Airflow metadata DB SQLAlchemy connection. |

#### Warehouse / dbt

| Variable | Default | Description |
|---|---|---|
| `WAREHOUSE_PROVIDER` | `postgres` | Selected warehouse provider. Local MVP is wired for Postgres. |
| `WAREHOUSE_HOST` | `postgres-warehouse` | Warehouse host. |
| `WAREHOUSE_PORT` | `5432` | Warehouse port. |
| `WAREHOUSE_DB` | `warehouse` | Warehouse database name. |
| `WAREHOUSE_USER` | `warehouse` | Warehouse user. |
| `WAREHOUSE_PASSWORD` | `warehouse` | Warehouse password. |
| `WAREHOUSE_SCHEMA_RAW` | `raw` | Raw landing schema. |
| `WAREHOUSE_SCHEMA_STAGING` | `staging` | Staging schema name (reserved/config). |
| `WAREHOUSE_SCHEMA_MARTS` | `marts` | Marts schema name (reserved/config). |
| `WAREHOUSE_PROJECT` | placeholder | BigQuery project (future/provider-specific). |
| `WAREHOUSE_DATASET_RAW` | `raw` | BigQuery raw dataset placeholder. |
| `WAREHOUSE_DATASET_STAGING` | `staging` | BigQuery staging dataset placeholder. |
| `WAREHOUSE_DATASET_MARTS` | `marts` | BigQuery marts dataset placeholder. |
| `WAREHOUSE_LOCATION` | `US` | BigQuery location placeholder. |
| `WAREHOUSE_CREDENTIALS_PATH` | `/secrets/warehouse-service-account.json` | BigQuery credentials path placeholder. |

#### Source systems

| Variable | Default | Description |
|---|---|---|
| `SOURCE_CSV_PATH` | `/opt/airflow/data/incoming/sample.csv` | CSV file path inside container/runtime. |
| `SOURCE_CSV_RAW_TABLE` | `raw_csv_records` | Raw table for CSV records. |
| `SOURCE_API_BASE_URL` | `https://jsonplaceholder.typicode.com` | API base URL. |
| `SOURCE_API_ENDPOINT` | `/posts` | API endpoint path. |
| `SOURCE_API_KEY` | placeholder | Optional API key/token. |
| `SOURCE_API_KEY_HEADER` | `Authorization` | Header name for API key. |
| `SOURCE_API_RAW_TABLE` | `raw_api_records` | Raw table for API records. |
| `SOURCE_PG_HOST` | `postgres-source` | Source Postgres host. |
| `SOURCE_PG_PORT` | `5432` | Source Postgres port. |
| `SOURCE_PG_DB` | `sourcedb` | Source DB name. |
| `SOURCE_PG_USER` | `source` | Source DB user. |
| `SOURCE_PG_PASSWORD` | `source` | Source DB password. |
| `SOURCE_PG_TABLE` | `public.source_records` | Source table to extract. |
| `SOURCE_PG_RAW_TABLE` | `raw_postgres_records` | Raw table for Postgres source records. |

#### Monitoring / alerting

| Variable | Default | Description |
|---|---|---|
| `ALERT_CHANNEL_EMAIL` | placeholder | Alert recipient email. |
| `ALERT_SLACK_WEBHOOK_URL` | empty | Slack incoming webhook URL. |
| `MONITORING_DASHBOARD_URL` | empty | Monitoring dashboard URL. |
| `FRESHNESS_SLA_MINUTES` | `1440` | Freshness SLA threshold in minutes. |

## Docker services

Defined in `docker-compose.yml`:

| Service | Purpose | Ports | Notes |
|---|---|---|---|
| `postgres-airflow` | Airflow metadata database | internal | Persistent volume `postgres_airflow_data`. |
| `postgres-warehouse` | Local analytics warehouse | `5433:5432` | Initializes raw/staging/intermediate/marts schemas and raw tables. |
| `postgres-source` | Sample source database | `5434:5432` | Seeds `public.source_records`. |
| `airflow-init` | One-time init | none | Runs `airflow db migrate` and creates admin user. |
| `airflow-webserver` | Airflow UI/API | `${AIRFLOW_WEB_PORT}:8080` | Depends on init and DB health. |
| `airflow-scheduler` | DAG scheduler | none | Runs scheduled/manual DAG tasks. |

### Volumes

| Volume | Purpose |
|---|---|
| `postgres_airflow_data` | Airflow metadata persistence. |
| `postgres_warehouse_data` | Warehouse data persistence. |
| `postgres_source_data` | Sample source DB persistence. |

## Ingestion

Ingestion code lives in `ingestion/` and is dispatched by `ingestion/run.py`.

### Supported sources

| Source | Handler | Default raw table | Notes |
|---|---|---|---|
| `csv` | `ingestion/csv_source.py` | `raw_csv_records` | Reads CSV from `SOURCE_CSV_PATH`. |
| `api` | `ingestion/api_source.py` | `raw_api_records` | GETs `SOURCE_API_BASE_URL` + `SOURCE_API_ENDPOINT`; optional API key header. |
| `postgres` | `ingestion/postgres_source.py` | `raw_postgres_records` | Reads rows from `SOURCE_PG_TABLE`; table name is validated. |

### Run ingestion manually

Inside the Airflow container / Docker environment:

```bash
python -m ingestion.run
```

Run specific sources:

```bash
python -m ingestion.run --source csv --source postgres
```

From the host (if Python deps and reachable DBs are configured):

```powershell
$env:PYTHONPATH='.'
python -m ingestion.run --source csv
```

### Ingestion behavior

- Selected sources come from CLI `--source` args, or `PIPELINE_SOURCES` when no args are passed.
- Each source extracts records and loads them into the configured raw table.
- Raw tables are created if missing (`ensure_raw_table`).
- Loads append rows; they do not overwrite raw history.
- `ingestion.warehouse` validates schema/table identifiers before building SQL identifiers.

## dbt project

The dbt project is in `dbt/` and uses `dbt-postgres`.

### dbt layout

| Path | Purpose |
|---|---|
| `dbt/dbt_project.yml` | Project config, model paths, materializations. |
| `dbt/profiles.yml` | Postgres connection from env vars. |
| `dbt/macros/generate_schema_name.sql` | Uses custom schema names directly (`staging`, `intermediate`, `marts`). |
| `dbt/models/staging/` | Raw-to-staging extraction from JSONB payloads. |
| `dbt/models/intermediate/` | Intermediate combinations/transforms. |
| `dbt/models/marts/` | Analytics-ready tables and tests. |

### Models

| Model | Type | Description |
|---|---|---|
| `stg_csv_records` | view | Extracts person-like fields from CSV raw payloads. |
| `stg_postgres_records` | view | Extracts person-like fields from Postgres raw payloads. |
| `stg_api_posts` | view | Extracts post fields from API raw payloads. |
| `int_person_records` | view | Unions CSV and Postgres person records. |
| `mart_person_records` | table | Deduplicates person records by `record_source, source_id`, keeping latest record. |
| `mart_api_posts` | table | Deduplicates API posts by `post_id`, keeping latest loaded record. |

### dbt tests

Defined in `dbt/models/marts/schema.yml`:

- `mart_person_records.record_source`: `not_null`
- `mart_person_records.source_id`: `not_null`
- `mart_person_records.email`: `not_null`
- `mart_api_posts.post_id`: `not_null`, `unique`
- `mart_api_posts.user_id`: `not_null`

### Run dbt manually

From the `dbt/` directory:

```powershell
$env:DBT_PROFILES_DIR='.'
dbt build --profiles-dir . --project-dir .
```

Inside Docker/Airflow container:

```bash
cd /opt/airflow/dbt
dbt build --profiles-dir /opt/airflow/dbt --project-dir /opt/airflow/dbt
```

## Airflow orchestration

The DAG is defined in `dags/foundry_pipeline_dag.py`.

### DAG details

| Property | Value |
|---|---|
| DAG ID | `foundry_pipe_pipeline` |
| Schedule | Configurable via `PIPELINE_SCHEDULE` |
| Catchup | `false` |
| Max active runs | `1` |
| Retries | `2` |
| Retry delay | `5 minutes` |
| Tags | `foundry-pipe`, `batch` |

### Schedule behavior

| `PIPELINE_SCHEDULE` | Behavior |
|---|---|
| `daily` | Uses `PIPELINE_DAILY_CRON` (default `0 6 * * *`). |
| `hourly` | Uses `PIPELINE_HOURLY_CRON` (default `0 * * * *`). |
| `manual` | No schedule; trigger manually in Airflow UI. |

### Tasks

1. **`ingest_sources`** - Runs `python -m ingestion.run`.
2. **`dbt_build`** - Runs `dbt build` for the dbt project.

Dependency: `ingest_sources >> dbt_build`.

## Testing and validation

### Python tests

Run the current unit tests:

```powershell
pytest tests/test_config.py -q
```

`tests/conftest.py` adds the repo root to `sys.path`, so tests can import `ingestion`.

### Syntax checks

```powershell
python -m compileall ingestion dags tests
```

### Docker config validation

```powershell
docker compose config
```

### Manual smoke test (local stack)

1. Start Docker Desktop.
2. Run `docker compose up --build -d`.
3. Confirm services with `docker compose ps`.
4. Open Airflow at `http://localhost:8080`.
5. Trigger `foundry_pipe_pipeline`.
6. Inspect warehouse tables in `postgres-warehouse` (port `5433`).

Example warehouse inspection:

```powershell
docker compose exec postgres-warehouse psql -U warehouse -d warehouse -c "\dn"
docker compose exec postgres-warehouse psql -U warehouse -d warehouse -c "SELECT COUNT(*) FROM raw.raw_csv_records;"
docker compose exec postgres-warehouse psql -U warehouse -d warehouse -c "SELECT * FROM marts.mart_person_records LIMIT 10;"
```

## Troubleshooting

### `ModuleNotFoundError: No module named 'ingestion'`

Run pytest from the repo root. This repo includes `tests/conftest.py` to add the root to `sys.path`. If needed, also set:

```powershell
$env:PYTHONPATH='.'
pytest tests/test_config.py -q
```

### Docker error: cannot connect to `dockerDesktopLinuxEngine`

Docker Desktop/daemon is not running. Start Docker Desktop and wait until it reports ready, then rerun compose commands.

### Airflow fails due to Fernet/secret key

Set valid values in `.env`:

- `AIRFLOW_FERNET_KEY`
- `AIRFLOW_SECRET_KEY`

Generate a Fernet key:

```powershell
python -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

### CSV ingestion cannot find file

Check `SOURCE_CSV_PATH`. In Docker, the repo `data/` folder is mounted to `/opt/airflow/data`, so the default is:

```text
/opt/airflow/data/incoming/sample.csv
```

### API ingestion fails

- Confirm `SOURCE_API_BASE_URL` and `SOURCE_API_ENDPOINT`.
- If the API requires auth, set `SOURCE_API_KEY` and `SOURCE_API_KEY_HEADER`.
- Check network access from the container/runtime.

### Postgres source ingestion fails

- Confirm `SOURCE_PG_HOST`, `SOURCE_PG_PORT`, `SOURCE_PG_DB`, `SOURCE_PG_USER`, `SOURCE_PG_PASSWORD`.
- Confirm `SOURCE_PG_TABLE` exists and uses a simple `schema.table` or `table` identifier.

### dbt build fails

- Confirm warehouse env vars are correct.
- Ensure raw tables exist (init SQL creates them; ingestion also ensures them).
- Run with explicit profiles/project dirs:

```bash
dbt build --profiles-dir /opt/airflow/dbt --project-dir /opt/airflow/dbt
```

## Development notes

- **Local secrets**: `.env` is gitignored; `.env.example` is committed.
- **Raw data pattern**: raw payloads are stored as JSONB for flexibility.
- **Idempotency/deduping**: marts currently dedupe by source key using latest load/source timestamp.
- **Provider selection**: `WAREHOUSE_PROVIDER` and BigQuery variables exist, but runtime/dbt switching beyond the local Postgres MVP is not fully implemented yet.
- **Tests/cache**: pytest cache and Python bytecode caches are ignored by `.gitignore`.

## Open questions

- What are the real production data sources and expected volume?
- What is the production destination warehouse (BigQuery, Snowflake, Postgres, etc.)?
- Who consumes the marts, and what freshness/latency do they need?
- What is the production batch frequency/SLA?
- Which monitoring/alerting stack should be integrated (Slack, email, PagerDuty, Datadog, etc.)?
- What CI/CD checks should run on PRs (lint, dbt parse/build, tests, container build)?