{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_item_id'
    )
}}

-- Grain: one row per order_item_id. Bronze has exact duplicate lines; keep one.
-- Currency conversion is NOT done here (currency lives on the order) - see the
-- intermediate layer.

with source as (

    select * from {{ source('bronze', 'bronze_order_items') }}

    {% if is_incremental() %}
    -- reprocess the latest loaded batch (safe re-runs) plus anything newer
    where try_cast(_batch_date as date) >= (select max(_batch_date) from {{ this }})
    {% endif %}

),

cleaned as (

    select
        nullif(trim(order_item_id), '')                 as order_item_id,
        nullif(trim(order_id), '')                      as order_id,
        nullif(trim(product_id), '')                    as product_id,
        try_cast(quantity     as int)                   as quantity,
        try_cast(unit_price   as decimal(18, 2))        as unit_price,
        try_cast(discount_pct as decimal(5, 2))         as discount_pct,
        try_cast(_batch_date  as date)                  as _batch_date,
        _ingested_at
    from source

),

ranked as (

    select
        *,
        row_number() over (
            partition by order_item_id
            order by _batch_date desc, _ingested_at desc
        ) as rn
    from cleaned
    where order_item_id is not null

)

select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    discount_pct,
    cast(quantity * unit_price * (1 - discount_pct / 100.0) as decimal(18, 2)) as line_amount,  -- in the order's own currency
    _batch_date
from ranked
where rn = 1
