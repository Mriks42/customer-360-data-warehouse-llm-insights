-- One row per day, paid channel and campaign: impressions, clicks and spend (BRL, USD).
-- With fct_orders.purchase_channel this gives return on ad spend by channel. GENERATED
-- source: spend is defined as ~10% of each day's real revenue (Phase 1), so ROAS reflects
-- that rule.

with spend as (

    select spend_date, channel, campaign_id, impressions, clicks, spend_brl
    from {{ ref('stg_marketing__ad_spend') }}

),

fx as (

    select date_day, usd_per_brl
    from {{ ref('int_fx_daily') }}

)

select
    spend.spend_date,
    spend.channel,
    {{ dbt_utils.generate_surrogate_key(['spend.campaign_id']) }} as campaign_key,
    spend.campaign_id,
    spend.impressions,
    spend.clicks,
    spend.spend_brl,
    spend.spend_brl * fx.usd_per_brl as spend_usd
from spend
left join fx on fx.date_day = spend.spend_date
