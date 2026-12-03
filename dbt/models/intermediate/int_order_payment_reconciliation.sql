-- One row per order: what was paid versus what the items cost (price + freight).
--
-- Statuses, profiled on the full data before the rules were written:
--   match                 |paid - items| <= 0.01 BRL
--   installment_interest  paid more, in more than one installment (card interest)
--   no_items              paid, but no items (mostly unavailable / canceled orders)
--   no_payments           items, but no payment rows
--   mismatch              anything else; tests/assert_order_payments_reconcile.sql warns
--                         on any and fails above 100 orders

with orders as (

    select order_id, order_status
    from {{ ref('stg_postgres__orders') }}

),

items as (

    select
        order_id,
        count(*) as item_count,
        sum(price_brl) as items_price_brl,
        sum(freight_brl) as items_freight_brl,
        sum(price_brl + freight_brl) as items_total_brl
    from {{ ref('stg_postgres__order_items') }}
    group by order_id

),

payments as (

    select
        order_id,
        count(*) as payment_count,
        sum(payment_value_brl) as paid_brl,
        max(payment_installments) as max_installments,
        max(case when payment_type = 'voucher' then 1 else 0 end) = 1 as used_voucher
    from {{ ref('stg_postgres__order_payments') }}
    group by order_id

)

select
    orders.order_id,
    orders.order_status,
    coalesce(items.item_count, 0) as item_count,
    items.items_price_brl,
    items.items_freight_brl,
    items.items_total_brl,
    coalesce(payments.payment_count, 0) as payment_count,
    payments.paid_brl,
    payments.max_installments,
    coalesce(payments.used_voucher, false) as used_voucher,
    payments.paid_brl - items.items_total_brl as difference_brl,
    case
        when items.order_id is null and payments.order_id is null then 'no_items_no_payments'
        when items.order_id is null then 'no_items'
        when payments.order_id is null then 'no_payments'
        when abs(payments.paid_brl - items.items_total_brl) <= 0.01 then 'match'
        when payments.paid_brl > items.items_total_brl
            and payments.max_installments > 1 then 'installment_interest'
        else 'mismatch'
    end as reconciliation_status
from orders
left join items on items.order_id = orders.order_id
left join payments on payments.order_id = orders.order_id
