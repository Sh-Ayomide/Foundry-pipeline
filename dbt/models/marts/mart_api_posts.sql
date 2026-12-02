with posts as (
    select * from {{ ref('stg_api_posts') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by post_id
            order by _loaded_at desc
        ) as rn
    from posts
)

select
    post_id,
    user_id,
    title,
    body,
    _loaded_at as last_loaded_at
from ranked
where rn = 1
