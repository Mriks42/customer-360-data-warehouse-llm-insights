-- One row per order (99,441). The order header joined with everything known about it:
-- the person, the address used, delivery performance, money (BRL and USD), the review,
-- the visit that produced it, and email attribution.
--
-- Money:
--   items_total_brl    price + freight of the items (what the order was worth)
--   payment_total_brl  what was paid (can differ: card installment interest, see
--                      int_order_payment_reconciliation)
--   is_revenue_order   false for canceled and unavailable orders; revenue = payment_total
--                      of revenue orders (the same rule that picked the CRM's top 1,000)
-- USD uses the rate of the purchase date (São Paulo day), carried forward over weekends.

with orders as (

    select
        order_id, customer_id, order_status, purchased_at, approved_at,
        delivered_to_carrier_at, delivered_to_customer_at, purchase_date, delivered_date,
        estimated_delivery_date
    from {{ ref('stg_postgres__orders') }}

),

customers as (

    select customer_id, customer_unique_id, zip_code_prefix, city, state
    from {{ ref('stg_postgres__customers') }}

),

identity as (

    select source_identifier as customer_unique_id, customer_key
    from {{ ref('int_customer_identity') }}
    where source_system = 'postgres'

),

money as (

    select
        order_id, item_count, items_price_brl, items_freight_brl, items_total_brl,
        payment_count, paid_brl, max_installments, used_voucher, reconciliation_status
    from {{ ref('int_order_payment_reconciliation') }}

),

fx as (

    select date_day, usd_per_brl
    from {{ ref('int_fx_daily') }}

),

review as (

    select order_id, review_score, reviews_on_order
    from {{ ref('int_order_reviews') }}

),

purchase_session as (

    select
        order_id, purchase_session_id, purchase_platform, session_channel, utm_campaign
    from {{ ref('int_order_purchase_session') }}

),

attribution as (

    select order_id, campaign_id, revenue_brl, clicked_at
    from {{ ref('stg_marketing__email_attributions') }}

),

joined as (

    select
        orders.order_id,
        identity.customer_key,
        customers.customer_unique_id,
        orders.customer_id,
        orders.order_status,
        orders.order_status not in ('canceled', 'unavailable') as is_revenue_order,
        orders.purchased_at,
        orders.purchase_date,
        orders.approved_at,
        orders.delivered_to_carrier_at,
        orders.delivered_to_customer_at,
        orders.delivered_date,
        orders.estimated_delivery_date,
        orders.delivered_to_customer_at is not null as is_delivered,
        -- Same rule as the ticket generator: delivered on a later São Paulo day than the
        -- (date-only) estimate.
        coalesce(orders.delivered_date > orders.estimated_delivery_date, false) as is_late,
        case when orders.delivered_date > orders.estimated_delivery_date
            then {{ dbt.datediff('orders.estimated_delivery_date', 'orders.delivered_date', 'day') }}
            else 0
        end as days_late,
        {{ dbt.datediff('orders.purchase_date', 'orders.delivered_date', 'day') }}
            as days_to_deliver,
        customers.zip_code_prefix as order_zip_code_prefix,
        customers.city as order_city,
        customers.state as order_state,
        coalesce(money.item_count, 0) as item_count,
        money.items_price_brl,
        money.items_freight_brl,
        money.items_total_brl,
        coalesce(money.payment_count, 0) as payment_count,
        money.paid_brl as payment_total_brl,
        money.max_installments,
        money.used_voucher,
        money.reconciliation_status,
        fx.usd_per_brl,
        money.items_total_brl * fx.usd_per_brl as items_total_usd,
        money.paid_brl * fx.usd_per_brl as payment_total_usd,
        review.review_score,
        coalesce(review.reviews_on_order, 0) as reviews_on_order,
        purchase_session.purchase_session_id,
        purchase_session.purchase_platform,
        coalesce(purchase_session.session_channel, 'unknown') as purchase_channel,
        attribution.campaign_id as email_attributed_campaign_id,
        attribution.revenue_brl as email_attributed_revenue_brl,
        attribution.order_id is not null as is_email_attributed
    from orders
    inner join customers on customers.customer_id = orders.customer_id
    left join identity on identity.customer_unique_id = customers.customer_unique_id
    left join money on money.order_id = orders.order_id
    left join fx on fx.date_day = orders.purchase_date
    left join review on review.order_id = orders.order_id
    left join purchase_session on purchase_session.order_id = orders.order_id
    left join attribution on attribution.order_id = orders.order_id

)

select
    *,
    -- 1 = the person's first order. Repeat purchases are rare in Olist (most people buy once).
    row_number() over (
        partition by customer_unique_id order by purchased_at, order_id
    ) as customer_order_number
from joined
