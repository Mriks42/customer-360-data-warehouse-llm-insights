-- One row per campaign (email newsletters and always-on paid campaigns). Raw CSV text is
-- cast here; a value that doesn't parse becomes NULL and fails a not_null test, instead of
-- failing the load. If an export repeats a campaign, the latest file wins.

with source as (

    select
        campaign_id,
        campaign_name,
        channel,
        objective,
        start_date,
        end_date,
        created_at,
        _window_key
    from {{ source('marketing', 'marketing_campaigns') }}
    qualify row_number() over (partition by campaign_id order by _window_key desc) = 1

)

select
    campaign_id,
    campaign_name,
    channel,
    objective,
    try_cast(start_date as date) as start_date,
    try_cast(end_date as date) as end_date,
    {{ iso_text_to_utc('created_at') }} as created_at
from source
