with records as (
    select * from {{ ref('int_person_records') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by record_source, source_id
            order by coalesce(source_updated_at, _loaded_at) desc, _loaded_at desc
        ) as rn
    from records
)

select
    record_source,
    source_id,
    name,
    email,
    source_updated_at,
    _loaded_at as last_loaded_at
from ranked
where rn = 1
