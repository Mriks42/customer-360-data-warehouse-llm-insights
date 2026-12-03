-- One row per customer: the Customer 360. Every source, summarized per person, as of a
-- fixed date (macros/as_of_date.sql; default: the day after the last order in the data).
-- Activity on or after that date is ignored, so the mart can be rebuilt for any past date.
-- People whose first order comes after the as-of date aren't customers yet and are left out.
--
-- Sources: orders, reviews and addresses are real (Olist). CRM, tickets, usage and email
-- are GENERATED, so those columns describe the generator's rules, not real behavior.
--
-- Lifecycle stage. 96.9% of these customers ordered exactly once, so "days since the last
-- order" alone would call almost everyone churned. The stage therefore also uses
-- engagement: a site or app visit, or an email click. Rules, in order:
--   new            exactly one order, placed in the last 90 days
--   active_repeat  two or more orders, the latest in the last 180 days (repeat buyers'
--                  median gap between orders is 28 days, the 75th percentile 120 days)
--   engaged        no qualifying recent order, but a visit or email click in the last 90 days
--   at_risk        last order, visit or click 90-365 days ago
--   churned        nothing for more than 365 days

with as_of as (

    select
        as_of_date,
        cast({{ dbt.dateadd('day', -30, 'as_of_date') }} as date) as start_30d,
        cast({{ dbt.dateadd('day', -90, 'as_of_date') }} as date) as start_90d,
        cast({{ dbt.dateadd('day', -180, 'as_of_date') }} as date) as start_180d,
        cast({{ dbt.dateadd('day', -365, 'as_of_date') }} as date) as start_365d
    from (select {{ as_of_date() }} as as_of_date) as d

),

customers as (

    select
        customer_key, customer_unique_id, email, email_sha256, first_name, last_name,
        account_created_at, city, state, latitude, longitude, salesforce_contact_id,
        crm_tier, account_manager, is_crm_contact
    from {{ ref('dim_customers') }}

),

orders as (

    select
        o.customer_key,
        count(*) as order_count,
        sum(case when o.is_revenue_order then 1 else 0 end) as revenue_order_count,
        sum(case when o.is_revenue_order then o.payment_total_brl else 0 end)
            as lifetime_revenue_brl,
        sum(case when o.is_revenue_order then o.payment_total_usd else 0 end)
            as lifetime_revenue_usd,
        min(o.purchase_date) as first_order_date,
        max(o.purchase_date) as last_order_date,
        sum(case when o.is_late then 1 else 0 end) as late_delivery_count,
        sum(case when o.order_status = 'canceled' then 1 else 0 end) as canceled_order_count,
        count(o.review_score) as reviewed_order_count,
        avg(o.review_score) as avg_review_score,
        sum(case when o.review_score <= 2 then 1 else 0 end) as low_review_count,
        sum(case when o.is_email_attributed then 1 else 0 end) as email_attributed_order_count,
        sum(coalesce(o.email_attributed_revenue_brl, 0)) as email_attributed_revenue_brl
    from {{ ref('fct_orders') }} as o
    cross join as_of
    where o.purchase_date < as_of.as_of_date
    group by o.customer_key

),

category_ranked as (

    select
        i.customer_key,
        p.category_name,
        row_number() over (
            partition by i.customer_key
            order by sum(i.price_brl) desc, p.category_name
        ) as category_rank
    from {{ ref('fct_order_items') }} as i
    inner join {{ ref('dim_products') }} as p on p.product_key = i.product_key
    cross join as_of
    where i.purchase_date < as_of.as_of_date and i.is_revenue_order
    group by i.customer_key, p.category_name

),

tickets as (

    select
        t.customer_key,
        count(*) as ticket_count,
        sum(case when t.is_open then 1 else 0 end) as open_ticket_count,
        sum(case when t.priority in ('high', 'urgent') then 1 else 0 end)
            as high_priority_ticket_count,
        sum(case when t.satisfaction_rating = 'bad' then 1 else 0 end) as bad_rating_count,
        max(t.created_date) as last_ticket_date
    from {{ ref('fct_tickets') }} as t
    cross join as_of
    where t.created_date < as_of.as_of_date and t.customer_key is not null
    group by t.customer_key

),

usage as (

    select
        u.customer_key,
        sum(u.sessions) as sessions_total,
        sum(case when u.activity_date >= as_of.start_30d then u.sessions else 0 end)
            as sessions_last_30d,
        sum(case when u.activity_date >= as_of.start_90d then u.sessions else 0 end)
            as sessions_last_90d,
        sum(case when u.activity_date >= as_of.start_90d then 1 else 0 end)
            as active_days_last_90d,
        sum(case when u.activity_date >= as_of.start_90d then u.product_views else 0 end)
            as product_views_last_90d,
        sum(case when u.activity_date >= as_of.start_90d then u.cart_abandon_sessions else 0 end)
            as cart_abandon_sessions_last_90d,
        max(u.activity_date) as last_active_date
    from {{ ref('fct_usage_daily') }} as u
    cross join as_of
    where u.activity_date < as_of.as_of_date
    group by u.customer_key

),

email as (

    select
        m.customer_key,
        count(distinct case when m.event_type = 'send' then m.campaign_id end)
            as email_campaigns_received,
        count(distinct case when m.event_type = 'open' then m.campaign_id end)
            as email_campaigns_opened,
        count(distinct case when m.event_type = 'click' then m.campaign_id end)
            as email_campaigns_clicked,
        max(case when m.event_type = 'click' then m.event_date end) as last_email_click_date,
        max(case when m.event_type = 'unsubscribe' then 1 else 0 end) = 1 as is_unsubscribed
    from {{ ref('fct_marketing_touches') }} as m
    cross join as_of
    where m.event_date < as_of.as_of_date and m.customer_key is not null
    group by m.customer_key

),

joined as (

    select
        customers.customer_key,
        customers.customer_unique_id,
        customers.email,
        customers.email_sha256,
        customers.first_name,
        customers.last_name,
        customers.city,
        customers.state,
        customers.latitude,
        customers.longitude,
        customers.account_created_at,
        customers.salesforce_contact_id,
        customers.crm_tier,
        customers.account_manager,
        customers.is_crm_contact,
        as_of.as_of_date,

        orders.order_count,
        orders.revenue_order_count,
        orders.lifetime_revenue_brl,
        orders.lifetime_revenue_usd,
        orders.lifetime_revenue_brl / nullif(orders.revenue_order_count, 0)
            as avg_order_value_brl,
        orders.first_order_date,
        orders.last_order_date,
        {{ dbt.datediff('orders.last_order_date', 'as_of.as_of_date', 'day') }}
            as days_since_last_order,
        orders.order_count >= 2 as is_repeat_buyer,
        category_ranked.category_name as top_category,
        orders.late_delivery_count,
        orders.canceled_order_count,
        orders.reviewed_order_count,
        orders.avg_review_score,
        orders.low_review_count,

        coalesce(tickets.ticket_count, 0) as ticket_count,
        coalesce(tickets.open_ticket_count, 0) as open_ticket_count,
        coalesce(tickets.high_priority_ticket_count, 0) as high_priority_ticket_count,
        coalesce(tickets.bad_rating_count, 0) as bad_ticket_rating_count,
        tickets.last_ticket_date,

        coalesce(usage.sessions_total, 0) as sessions_total,
        coalesce(usage.sessions_last_30d, 0) as sessions_last_30d,
        coalesce(usage.sessions_last_90d, 0) as sessions_last_90d,
        coalesce(usage.active_days_last_90d, 0) as active_days_last_90d,
        coalesce(usage.product_views_last_90d, 0) as product_views_last_90d,
        coalesce(usage.cart_abandon_sessions_last_90d, 0) as cart_abandon_sessions_last_90d,
        usage.last_active_date,

        coalesce(email.email_campaigns_received, 0) as email_campaigns_received,
        coalesce(email.email_campaigns_opened, 0) as email_campaigns_opened,
        coalesce(email.email_campaigns_clicked, 0) as email_campaigns_clicked,
        cast(email.email_campaigns_opened as double)
            / nullif(email.email_campaigns_received, 0) as email_open_rate,
        cast(email.email_campaigns_clicked as double)
            / nullif(email.email_campaigns_received, 0) as email_click_rate,
        email.last_email_click_date,
        coalesce(email.is_unsubscribed, false) as is_email_unsubscribed,
        orders.email_attributed_order_count,
        orders.email_attributed_revenue_brl,

        -- Latest sign of life. GREATEST returns NULL on Snowflake if any argument is NULL
        -- (DuckDB skips NULLs), so missing dates become a sentinel first.
        nullif(greatest(
            coalesce(orders.last_order_date, cast('1900-01-01' as date)),
            coalesce(usage.last_active_date, cast('1900-01-01' as date)),
            coalesce(email.last_email_click_date, cast('1900-01-01' as date))
        ), cast('1900-01-01' as date)) as last_engagement_date

    from customers
    cross join as_of
    inner join orders on orders.customer_key = customers.customer_key
    left join category_ranked
        on category_ranked.customer_key = customers.customer_key
        and category_ranked.category_rank = 1
    left join tickets on tickets.customer_key = customers.customer_key
    left join usage on usage.customer_key = customers.customer_key
    left join email on email.customer_key = customers.customer_key

)

select
    joined.*,
    {{ dbt.datediff('last_engagement_date', 'as_of_date', 'day') }}
        as days_since_last_engagement,
    case
        when order_count = 1 and days_since_last_order <= 90 then 'new'
        when order_count >= 2 and days_since_last_order <= 180 then 'active_repeat'
        when {{ dbt.datediff('last_engagement_date', 'as_of_date', 'day') }} <= 90
            then 'engaged'
        when {{ dbt.datediff('last_engagement_date', 'as_of_date', 'day') }} <= 365
            then 'at_risk'
        else 'churned'
    end as lifecycle_stage
from joined
