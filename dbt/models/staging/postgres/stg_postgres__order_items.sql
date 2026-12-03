-- One row per order line (order_id, order_item_id), from the latest version of each order.
-- Items have no timestamp of their own: they travel with their order, and their window key
-- is the order's updated_at. The latest version's rows are those with the highest key.

with source as (

    select
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date,
        price,
        freight_value,
        _window_key
    from {{ source('postgres', 'postgres_order_items') }}
    qualify _window_key = max(_window_key) over (partition by order_id)

)

select
    order_id,
    order_item_id,  -- 1, 2, 3... within the order; one row per unit sold
    product_id,
    seller_id,
    {{ local_to_utc('shipping_limit_date') }} as shipping_limit_at,
    price as price_brl,
    freight_value as freight_brl
from source
