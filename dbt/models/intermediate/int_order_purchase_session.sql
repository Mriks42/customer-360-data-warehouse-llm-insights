-- One row per order that has a purchase session: the website or app visit in which the
-- order was placed (from the Phase 3 sessions' ORDER_IDS), with how that visit arrived.
-- The channel comes from the landing page's utm tags; no tags = 'direct'.

select
    so.order_id,
    s.session_id as purchase_session_id,
    s.platform as purchase_platform,
    s.session_start_at as purchase_session_start_at,
    s.landing_page,
    s.utm_source,
    s.utm_medium,
    s.utm_campaign,
    case
        when s.utm_medium is null then 'direct'
        when s.utm_medium = 'email' then 'email'
        when s.utm_medium = 'cpc' then 'paid_search'
        when s.utm_medium = 'paid_social' then 'paid_social'
        when s.utm_medium = 'display' then 'display'
        else 'other'
    end as session_channel
from {{ ref('stg_usage__session_orders') }} as so
inner join {{ ref('stg_usage__sessions') }} as s on s.session_id = so.session_id
