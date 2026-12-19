-- SCD Type 2. Grain: one row per product per period in which category/price were constant.
-- Lets "Top Categories" report the category a product had AT ORDER TIME.

with versions as (

    select
        product_id, product_name, category, list_price_inr, updated_at,
        row_number() over (partition by product_id order by updated_at)       as rn,
        lag(category)       over (partition by product_id order by updated_at) as prev_category,
        lag(list_price_inr) over (partition by product_id order by updated_at) as prev_price
    from {{ ref('stg_products') }}

),

changes as (

    select * from versions
    where rn = 1
       or coalesce(category, '') <> coalesce(prev_category, '')
       or coalesce(list_price_inr, -1) <> coalesce(prev_price, -1)

),

scd as (

    select
        product_id, product_name, category, list_price_inr,
        case when rn = 1 then cast('1900-01-01' as datetime2(6)) else updated_at end as valid_from,
        lead(updated_at) over (partition by product_id order by updated_at)          as next_change
    from changes

)

select
    concat(product_id, '|', convert(varchar(19), valid_from, 120))   as product_key,
    product_id,
    product_name,
    category,
    list_price_inr,
    valid_from,
    coalesce(next_change, cast('9999-12-31' as datetime2(6)))         as valid_to,
    case when next_change is null then 1 else 0 end                   as is_current
from scd
