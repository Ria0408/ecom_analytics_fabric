-- SCD Type 2. Grain: one row per customer per period in which tier/city were constant.
-- Built from the full version history in stg_customers, so a full rebuild is idempotent.
-- Tracked attributes: tier, city. (Email changes are not tracked as new versions.)
-- The first version is valid from 1900-01-01 so an order placed on the signup day,
-- before the customer row was stamped, still finds its customer.

with versions as (

    select
        customer_id, full_name, email, tier, city, signup_date, updated_at,
        row_number() over (partition by customer_id order by updated_at) as rn,
        lag(tier) over (partition by customer_id order by updated_at)    as prev_tier,
        lag(city) over (partition by customer_id order by updated_at)    as prev_city
    from {{ ref('stg_customers') }}

),

changes as (

    select * from versions
    where rn = 1
       or coalesce(tier, '') <> coalesce(prev_tier, '')
       or coalesce(city, '') <> coalesce(prev_city, '')

),

scd as (

    select
        customer_id, full_name, email, tier, city, signup_date,
        case when rn = 1 then cast('1900-01-01' as datetime2(6)) else updated_at end as valid_from,
        lead(updated_at) over (partition by customer_id order by updated_at)         as next_change
    from changes

)

select
    concat(customer_id, '|', convert(varchar(19), valid_from, 120))  as customer_key,
    customer_id,
    full_name,
    email,
    tier,
    city,
    signup_date,
    valid_from,
    coalesce(next_change, cast('9999-12-31' as datetime2(6)))         as valid_to,
    case when next_change is null then 1 else 0 end                   as is_current
from scd
