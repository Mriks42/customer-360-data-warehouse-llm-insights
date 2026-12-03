-- One row per email event (send, open, click, unsubscribe). Recipients are customers and
-- prospects: customer_key is NULL for a prospect whose hash matches no customer, and those
-- rows are kept, because reach and engagement include people who haven't bought yet.
-- GENERATED source.

with events as (

    select event_id, event_type, event_at, campaign_id, user_hash, link_url
    from {{ ref('stg_marketing__email_events') }}

),

identity as (

    select source_identifier, customer_key
    from {{ ref('int_customer_identity') }}
    where source_system = 'marketing'

)

select
    events.event_id,
    events.event_type,
    events.event_at,
    {{ local_date('events.event_at') }} as event_date,
    {{ dbt_utils.generate_surrogate_key(['events.campaign_id']) }} as campaign_key,
    events.campaign_id,
    identity.customer_key,
    events.user_hash,
    identity.customer_key is not null as is_customer,
    events.link_url
from events
left join identity on identity.source_identifier = events.user_hash
