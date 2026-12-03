-- One row per order line (112,650): what was sold, by which seller, to whom, for how much.

with items as (

    select order_id, order_item_id, product_id, seller_id, shipping_limit_at, price_brl, freight_brl
    from {{ ref('stg_postgres__order_items') }}

),

orders as (

    select order_id, customer_key, purchase_date, order_status, is_revenue_order, usd_per_brl
    from {{ ref('fct_orders') }}

)

select
    items.order_id,
    items.order_item_id,
    orders.customer_key,
    {{ dbt_utils.generate_surrogate_key(['items.product_id']) }} as product_key,
    {{ dbt_utils.generate_surrogate_key(['items.seller_id']) }} as seller_key,
    items.product_id,
    items.seller_id,
    orders.purchase_date,
    orders.order_status,
    orders.is_revenue_order,
    items.shipping_limit_at,
    items.price_brl,
    items.freight_brl,
    items.price_brl * orders.usd_per_brl as price_usd,
    items.freight_brl * orders.usd_per_brl as freight_usd
from items
inner join orders on orders.order_id = items.order_id
