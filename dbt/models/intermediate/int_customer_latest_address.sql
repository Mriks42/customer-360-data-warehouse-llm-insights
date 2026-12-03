-- One row per person: the address of their most recent order.
--
-- Olist keeps an address per order (customer_id is per order), which is a natural history
-- of where each person lived. fct_orders keeps the address used for each order; the
-- customer dimension shows the latest one, from here.

select
    c.customer_unique_id,
    c.customer_id as latest_customer_id,
    c.zip_code_prefix,
    c.city,
    c.state
from {{ ref('stg_postgres__customers') }} as c
inner join {{ ref('stg_postgres__orders') }} as o on o.customer_id = c.customer_id
qualify row_number() over (
    partition by c.customer_unique_id order by o.purchased_at desc, o.order_id desc
) = 1
