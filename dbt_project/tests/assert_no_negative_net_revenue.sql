-- Net revenue may only fall below zero if a refund exceeds the sale (data error).
select order_item_id, gross_amount, refund_amount, net_amount
from {{ ref('fact_order_items') }}
where net_amount < 0
