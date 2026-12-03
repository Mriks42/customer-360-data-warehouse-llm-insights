-- One row per day, paid channel and campaign. The day is the ad account's reporting day,
-- taken as the business (São Paulo) day.
--
-- The export's column is called "date", a SQL keyword, so it must be quoted, and quoted in
-- capitals: Snowflake stores unquoted names in upper case and quoted names are
-- case-sensitive there ("date" doesn't exist; "DATE" does). DuckDB ignores case even in
-- quotes, so only Snowflake catches this.

with source as (

    select
        "DATE" as spend_date,
        channel,
        campaign_id,
        impressions,
        clicks,
        spend_brl,
        _window_key
    from {{ source('marketing', 'marketing_ad_spend') }}
    qualify row_number() over (
        partition by "DATE", channel, campaign_id order by _window_key desc
    ) = 1

)

select
    try_cast(spend_date as date) as spend_date,
    channel,
    campaign_id,
    try_cast(impressions as bigint) as impressions,
    try_cast(clicks as bigint) as clicks,
    try_cast(spend_brl as decimal(12, 2)) as spend_brl
from source
