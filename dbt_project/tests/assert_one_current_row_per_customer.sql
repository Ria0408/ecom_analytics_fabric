-- Every customer must have exactly one is_current = 1 row.
select customer_id, sum(is_current) as current_rows
from {{ ref('dim_customer') }}
group by customer_id
having sum(is_current) <> 1
