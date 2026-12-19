-- Grain: ONE ROW PER ORDER LINE ITEM (order_item_id).
-- Rebuilt in full each run (not incremental): a refund arriving today changes the
-- net amount of an order placed up to 14 days ago, so old rows must be recomputed.
-- Dimension keys are resolved "as of order time" via the SCD2 validity ranges.
-- Cancelled orders are kept and flagged (is_cancelled); filter them in reporting.

select
    oi.order_item_id,
    oi.order_id,
    c.customer_key,
    p.product_key,
    cast(convert(varchar(8), oi.order_date, 112) as int)       as order_date_key,
    oi.order_ts,
    oi.order_status,
    case when oi.order_status = 'cancelled' then 1 else 0 end  as is_cancelled,
    oi.customer_order_number,
    case when oi.customer_order_number = 1 then 1 else 0 end   as is_first_order,
    oi.quantity,
    oi.unit_price_inr,
    oi.discount_pct,
    oi.gross_amount_inr                                        as gross_amount,
    oi.refund_amount_inr                                       as refund_amount,
    oi.gross_amount_inr - oi.refund_amount_inr                 as net_amount,
    oi.first_refund_date
from {{ ref('int_order_items_enriched') }} oi
left join {{ ref('dim_customer') }} c
       on c.customer_id = oi.customer_id
      and oi.order_ts >= c.valid_from and oi.order_ts < c.valid_to
left join {{ ref('dim_product') }} p
       on p.product_id = oi.product_id
      and oi.order_ts >= p.valid_from and oi.order_ts < p.valid_to
