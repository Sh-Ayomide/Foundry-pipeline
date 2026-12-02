with source as (
    select
        _load_id,
        _loaded_at,
        _source,
        payload
    from {{ source('raw', 'raw_postgres_records') }}
)

select
    _load_id,
    _loaded_at,
    _source,
    nullif(payload ->> 'id', '')::integer as source_id,
    nullif(payload ->> 'name', '') as name,
    nullif(payload ->> 'email', '') as email,
    nullif(payload ->> 'updated_at', '')::timestamptz as source_updated_at
from source
