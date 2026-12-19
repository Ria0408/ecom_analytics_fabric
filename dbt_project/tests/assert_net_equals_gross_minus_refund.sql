-- Fails (returns rows) if net_amount != gross_amount - refund_amount beyond 1 paisa.
select order_item_id, gross_amount, refund_amount, net_amount
from {{ ref('fact_order_items') }}
where abs(net_amount - (gross_amount - refund_amount)) > 0.01
