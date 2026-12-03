-- One row per customer and São Paulo day with site or app activity (from Phase 3's
-- USAGE_CUSTOMER_DAILY). Counts are additive, so any period is a SUM; `devices` is
-- distinct per day only. GENERATED source.

with daily as (

    select
        activity_date, user_hash, sessions, sessions_logged_in, sessions_stitched, devices,
        active_seconds, events, product_views, searches, add_to_carts, checkouts_started,
        purchases, cart_abandon_sessions, email_sessions, paid_sessions
    from {{ ref('stg_usage__customer_daily') }}

),

identity as (

    select source_identifier, customer_key
    from {{ ref('int_customer_identity') }}
    where source_system = 'usage'

)

select
    daily.activity_date,
    identity.customer_key,
    daily.user_hash,
    daily.sessions,
    daily.sessions_logged_in,
    daily.sessions_stitched,
    daily.devices,
    daily.active_seconds,
    daily.events,
    daily.product_views,
    daily.searches,
    daily.add_to_carts,
    daily.checkouts_started,
    daily.purchases,
    daily.cart_abandon_sessions,
    daily.email_sessions,
    daily.paid_sessions
from daily
left join identity on identity.source_identifier = daily.user_hash
