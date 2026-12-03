-- One row per email event: send, open, click, unsubscribe. The person is user_hash =
-- sha256(lower(email)); prospects (not customers) are included.

with source as (

    select
        event_id,
        event_type,
        event_ts,
        campaign_id,
        user_hash,
        link_url,
        _window_key
    from {{ source('marketing', 'marketing_email_events') }}
    qualify row_number() over (partition by event_id order by _window_key desc) = 1

)

select
    event_id,
    event_type,
    {{ iso_text_to_utc('event_ts') }} as event_at,
    campaign_id,
    lower(trim(user_hash)) as user_hash,
    link_url
from source
