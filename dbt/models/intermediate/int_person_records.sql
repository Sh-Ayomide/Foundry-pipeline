with csv_records as (
    select
        'csv' as record_source,
        source_id,
        name,
        email,
        source_updated_at,
        _loaded_at
    from {{ ref('stg_csv_records') }}
),

postgres_records as (
    select
        'postgres' as record_source,
        source_id,
        name,
        email,
        source_updated_at,
        _loaded_at
    from {{ ref('stg_postgres_records') }}
)

select * from csv_records
union all
select * from postgres_records
