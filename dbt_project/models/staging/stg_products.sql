{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['product_id', 'updated_at']
    )
}}

-- Grain: one row per product VERSION (product_id + updated_at).
-- Price and category changes are kept as history for dim_product.

with source as (

    select * from {{ source('bronze', 'bronze_products') }}

    {% if is_incremental() %}
    -- reprocess the latest loaded batch (safe re-runs) plus anything newer
    where try_cast(_batch_date as date) >= (select max(_batch_date) from {{ this }})
    {% endif %}

),

cleaned as (

    select
        nullif(trim(product_id), '')                    as product_id,
        nullif(trim(product_name), '')                  as product_name,
        nullif(trim(category), '')                      as category,
        try_cast(list_price_inr as decimal(18, 2))      as list_price_inr,
        try_cast(updated_at  as datetime2(6))           as updated_at,
        try_cast(_batch_date as date)                   as _batch_date,
        _ingested_at
    from source

),

ranked as (

    select
        *,
        row_number() over (
            partition by product_id, updated_at
            order by _batch_date desc, _ingested_at desc
        ) as rn
    from cleaned
    where product_id is not null
)

select
    product_id,
    product_name,
    category,
    list_price_inr,
    updated_at,
    _batch_date
from ranked
where rn = 1
