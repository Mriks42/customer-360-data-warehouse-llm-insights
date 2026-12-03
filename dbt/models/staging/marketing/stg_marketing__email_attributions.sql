-- One row per order the email platform attributes to a campaign (last click within 7 days,
-- computed by the platform, as real email tools do).

with source as (

    select
        order_id,
        user_hash,
        campaign_id,
        click_ts,
        attributed_at,
        revenue_brl,
        attribution_model,
        _window_key
    from {{ source('marketing', 'marketing_email_attributions') }}
    qualify row_number() over (partition by order_id order by _window_key desc) = 1

)

select
    order_id,
    lower(trim(user_hash)) as user_hash,
    campaign_id,
    {{ iso_text_to_utc('click_ts') }} as clicked_at,
    {{ iso_text_to_utc('attributed_at') }} as attributed_at,
    try_cast(revenue_brl as decimal(12, 2)) as revenue_brl,
    attribution_model
from source
