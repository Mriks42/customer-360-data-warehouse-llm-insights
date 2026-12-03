-- One row per payment part (103,886): an order can be paid with a voucher plus a card,
-- or split into installments.

with payments as (

    select order_id, payment_sequential, payment_type, payment_installments, payment_value_brl
    from {{ ref('stg_postgres__order_payments') }}

),

orders as (

    select order_id, customer_key, purchase_date, order_status, is_revenue_order, usd_per_brl
    from {{ ref('fct_orders') }}

)

select
    payments.order_id,
    payments.payment_sequential,
    orders.customer_key,
    orders.purchase_date,
    orders.order_status,
    orders.is_revenue_order,
    payments.payment_type,
    payments.payment_installments,
    payments.payment_value_brl,
    payments.payment_value_brl * orders.usd_per_brl as payment_value_usd
from payments
inner join orders on orders.order_id = payments.order_id
