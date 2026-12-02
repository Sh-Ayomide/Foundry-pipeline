with source as (
    select
        _load_id,
        _loaded_at,
        _source,
        payload
    from {{ source('raw', 'raw_api_records') }}
)

select
    _load_id,
    _loaded_at,
    _source,
    nullif(payload ->> 'id', '')::integer as post_id,
    nullif(payload ->> 'userId', '')::integer as user_id,
    nullif(payload ->> 'title', '') as title,
    nullif(payload ->> 'body', '') as body
from source
