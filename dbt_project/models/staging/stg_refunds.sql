{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='refund_id'
    )
}}

-- Grain: one row per refund_id (latest version wins). Refunds arrive 1-14 days
-- after the order, so refund_date is NOT the order date - join via order_item_id.

with source as (

    select * from {{ source('bronze', 'bronze_refunds') }}

    {% if is_incremental() %}
    -- reprocess the latest loaded batch (safe re-runs) plus anything newer
    where try_cast(_batch_date as date) >= (select max(_batch_date) from {{ this }})
    {% endif %}

),

cleaned as (

    select
        nullif(trim(refund_id), '')                     as refund_id,
        nullif(trim(order_item_id), '')                 as order_item_id,
        nullif(trim(order_id), '')                      as order_id,
        try_cast(refund_amount as decimal(18, 2))       as refund_amount,
        upper(nullif(trim(currency), ''))               as currency,
        lower(nullif(trim(reason), ''))                 as reason,
        try_cast(refund_date as date)                   as refund_date,
        try_cast(updated_at  as datetime2(6))           as updated_at,
        try_cast(_batch_date as date)                   as _batch_date,
        _ingested_at
    from source

),

ranked as (

    select
        *,
        row_number() over (
            partition by refund_id
            order by updated_at desc, _batch_date desc, _ingested_at desc
        ) as rn
    from cleaned
    where refund_id is not null
)

select
    refund_id,
    order_item_id,
    order_id,
    refund_amount,
    currency,
    reason,
    refund_date,
    updated_at,
    _batch_date
from ranked
where rn = 1
