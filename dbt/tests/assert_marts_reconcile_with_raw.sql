-- The star schema must account for everything that landed in RAW: no row lost or doubled
-- by a join. Compares counts and money in the marts with the same measures computed
-- straight from the raw tables (latest versions). Returns a row per measure that differs.

with checks as (

    select
        'orders' as measure,
        (select count(*) from {{ ref('fct_orders') }}) as mart_value,
        (select count(distinct order_id) from {{ source('postgres', 'postgres_orders') }})
            as raw_value

    union all

    select
        'people',
        (select count(*) from {{ ref('dim_customers') }}),
        (select count(distinct customer_unique_id)
         from {{ source('postgres', 'postgres_customer_accounts') }})

    union all

    select
        'order_items',
        (select count(*) from {{ ref('fct_order_items') }}),
        (select count(*) from {{ ref('stg_postgres__order_items') }})

    union all

    select
        'payment_value_brl',
        (select sum(payment_value_brl) from {{ ref('fct_payments') }}),
        (select sum(payment_value_brl) from {{ ref('stg_postgres__order_payments') }})

    union all

    select
        'payments_in_fct_orders_brl',
        (select sum(payment_total_brl) from {{ ref('fct_orders') }}),
        (select sum(payment_value_brl) from {{ ref('stg_postgres__order_payments') }})

    union all

    select
        'reviews',
        (select count(*) from {{ ref('fct_reviews') }}),
        (select count(*) from {{ ref('stg_postgres__order_reviews') }})

    union all

    select
        'tickets',
        (select count(*) from {{ ref('fct_tickets') }}),
        (select count(distinct ticket_id) from {{ source('helpdesk', 'helpdesk_tickets') }})

    union all

    select
        'email_events',
        (select count(*) from {{ ref('fct_marketing_touches') }}),
        (select count(distinct event_id) from {{ source('marketing', 'marketing_email_events') }})

    union all

    select
        'usage_customer_days',
        (select count(*) from {{ ref('fct_usage_daily') }}),
        (select count(*) from {{ source('usage', 'usage_customer_daily') }})

)

select measure, mart_value, raw_value
from checks
where mart_value <> raw_value or mart_value is null or raw_value is null
