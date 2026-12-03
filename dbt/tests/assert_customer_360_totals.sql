-- The 360 mart summarizes the facts; its totals must equal the facts' totals over the same
-- period (before the as-of date). Catches fan-out (a join multiplying rows) and dropped
-- customers. Returns a row per measure that differs.

with as_of as (

    select max(as_of_date) as as_of_date from {{ ref('mart_customer_360') }}

),

checks as (

    select
        'customers' as measure,
        (select cast(count(*) as double) from {{ ref('mart_customer_360') }}) as mart_value,
        (select cast(count(distinct customer_key) as double)
         from {{ ref('fct_orders') }} where purchase_date < (select as_of_date from as_of))
            as fact_value

    union all

    select
        'orders',
        (select cast(sum(order_count) as double) from {{ ref('mart_customer_360') }}),
        (select cast(count(*) as double) from {{ ref('fct_orders') }}
         where purchase_date < (select as_of_date from as_of))

    union all

    select
        'revenue_brl',
        (select cast(sum(lifetime_revenue_brl) as double) from {{ ref('mart_customer_360') }}),
        (select cast(sum(payment_total_brl) as double) from {{ ref('fct_orders') }}
         where is_revenue_order and purchase_date < (select as_of_date from as_of))

    union all

    select
        'sessions',
        (select cast(sum(sessions_total) as double) from {{ ref('mart_customer_360') }}),
        (select cast(sum(u.sessions) as double)
         from {{ ref('fct_usage_daily') }} as u
         inner join {{ ref('mart_customer_360') }} as m on m.customer_key = u.customer_key
         where u.activity_date < (select as_of_date from as_of))

    union all

    select
        'tickets',
        (select cast(sum(ticket_count) as double) from {{ ref('mart_customer_360') }}),
        (select cast(count(*) as double)
         from {{ ref('fct_tickets') }} as t
         inner join {{ ref('mart_customer_360') }} as m on m.customer_key = t.customer_key
         where t.created_date < (select as_of_date from as_of))

)

select measure, mart_value, fact_value
from checks
where abs(coalesce(mart_value, -1) - coalesce(fact_value, -2)) > 0.005
