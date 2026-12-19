-- Grain: one row per order_item_id.
-- Joins items to their order, converts everything to INR, attaches refunds
-- (a refund can arrive up to 14 days after the order, so it is joined by
-- order_item_id and never by date), and numbers each customer's orders.

with items as (

    select * from {{ ref('stg_order_items') }}

),

orders as (

    select * from {{ ref('stg_orders') }}

),

refunds as (

    select
        order_item_id,
        sum(cast(refund_amount * case when currency = 'USD' then {{ var('usd_to_inr') }} else 1 end
                 as decimal(18, 2)))        as refund_amount_inr,
        min(refund_date)                    as first_refund_date,
        count(*)                            as refund_count
    from {{ ref('stg_refunds') }}
    group by order_item_id

)

select
    i.order_item_id,
    i.order_id,
    i.product_id,
    o.customer_id,
    o.order_ts,
    o.order_date,
    o.status                                                        as order_status,
    o.currency                                                      as original_currency,
    i.quantity,
    i.discount_pct,
    cast(i.unit_price * case when o.currency = 'USD' then {{ var('usd_to_inr') }} else 1 end
         as decimal(18, 2))                                         as unit_price_inr,
    cast(i.line_amount * case when o.currency = 'USD' then {{ var('usd_to_inr') }} else 1 end
         as decimal(18, 2))                                         as gross_amount_inr,
    coalesce(r.refund_amount_inr, 0)                                as refund_amount_inr,
    r.first_refund_date,
    dense_rank() over (
        partition by o.customer_id
        order by o.order_ts, o.order_id
    )                                                               as customer_order_number
from items i
left join orders  o on o.order_id = i.order_id
left join refunds r on r.order_item_id = i.order_item_id
