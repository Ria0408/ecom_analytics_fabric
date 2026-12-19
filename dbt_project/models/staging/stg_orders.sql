{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_id'
    )
}}

-- Grain: one row per order_id (latest version wins).
-- Cleans Bronze: trims/nulls blanks, casts types, standardizes the two timestamp
-- formats, and deduplicates on order_id keeping the most recently updated row.

with source as (

    select * from {{ source('bronze', 'bronze_orders') }}

    {% if is_incremental() %}
    -- reprocess the latest loaded batch (safe re-runs) plus anything newer
    where try_cast(_batch_date as date) >= (select max(_batch_date) from {{ this }})
    {% endif %}

),

cleaned as (

    select
        nullif(trim(order_id), '')                  as order_id,
        nullif(trim(customer_id), '')               as customer_id,
        -- '2026-12-01 10:00:00' and '2026-12-01T10:00:00Z' both become datetime2
        try_cast(replace(replace(order_ts,   'T', ' '), 'Z', '') as datetime2(6)) as order_ts,
        lower(nullif(trim(status), ''))             as status,
        upper(nullif(trim(currency), ''))           as currency,
        try_cast(replace(replace(updated_at, 'T', ' '), 'Z', '') as datetime2(6)) as updated_at,
        try_cast(_batch_date as date)               as _batch_date,
        _ingested_at
    from source

),

ranked as (

    select
        *,
        row_number() over (
            partition by order_id
            order by updated_at desc, _batch_date desc, _ingested_at desc
        ) as rn
    from cleaned
    where order_id is not null

)

select
    order_id,
    customer_id,
    order_ts,
    cast(order_ts as date) as order_date,
    status,
    currency,
    updated_at,
    _batch_date
from ranked
where rn = 1
