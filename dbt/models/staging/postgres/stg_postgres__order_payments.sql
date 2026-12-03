-- One row per payment (order_id, payment_sequential), from the latest version of each order.
-- An order can be paid in several parts (e.g. a voucher plus a card).

with source as (

    select
        order_id,
        payment_sequential,
        payment_type,
        payment_installments,
        payment_value,
        _window_key
    from {{ source('postgres', 'postgres_order_payments') }}
    qualify _window_key = max(_window_key) over (partition by order_id)

)

select
    order_id,
    payment_sequential,
    payment_type,
    payment_installments,
    payment_value as payment_value_brl
from source
