{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['customer_id', 'updated_at']
    )
}}

-- Grain: one row per customer VERSION (customer_id + updated_at).
-- History is kept on purpose: the SCD Type 2 dimension is built from these rows.
-- Only exact duplicate versions are removed here.

with source as (

    select * from {{ source('bronze', 'bronze_customers') }}

    {% if is_incremental() %}
    -- reprocess the latest loaded batch (safe re-runs) plus anything newer
    where try_cast(_batch_date as date) >= (select max(_batch_date) from {{ this }})
    {% endif %}

),

cleaned as (

    select
        nullif(trim(customer_id), '')                   as customer_id,
        nullif(trim(full_name), '')                     as full_name,
        lower(nullif(trim(email), ''))                  as email,
        nullif(trim(tier), '')                          as tier,
        nullif(trim(city), '')                          as city,
        try_cast(signup_date as date)                   as signup_date,
        try_cast(updated_at  as datetime2(6))           as updated_at,
        try_cast(_batch_date as date)                   as _batch_date,
        _ingested_at
    from source

),

ranked as (

    select
        *,
        row_number() over (
            partition by customer_id, updated_at
            order by _batch_date desc, _ingested_at desc
        ) as rn
    from cleaned
    where customer_id is not null
)

select
    customer_id,
    full_name,
    email,
    tier,
    city,
    signup_date,
    updated_at,
    _batch_date
from ranked
where rn = 1
