-- One row per ticket: the latest version in RAW (a ticket updated on two days lands in two
-- daily windows). Fields come out of the API's JSON payload.
--
-- requester_email is kept as sent: the helpdesk doesn't normalize it, and ~5% of tickets
-- have mixed case or stray spaces (a deliberate Phase 1 noise rule). Matching uses the
-- normalized form, in int_customer_identity.

with source as (

    select
        ticket_id,
        payload,
        _loaded_at
    from {{ source('helpdesk', 'helpdesk_tickets') }}
    qualify row_number() over (
        partition by ticket_id order by updated_at desc, _loaded_at desc
    ) = 1

)

select
    ticket_id,
    {{ json_text('payload', 'subject') }} as subject,
    {{ json_text('payload', 'description') }} as description,
    {{ json_text('payload', 'status') }} as status,
    {{ json_text('payload', 'priority') }} as priority,
    {{ json_text('payload', 'channel') }} as channel,
    {{ json_text('payload', 'requester_name') }} as requester_name,
    {{ json_text('payload', 'requester_email') }} as requester_email_raw,
    lower(trim({{ json_text('payload', 'requester_email') }})) as requester_email,
    {{ json_text('payload', 'order_reference') }} as order_reference,
    {{ json_text('payload', 'satisfaction_rating') }} as satisfaction_rating,
    {{ iso_text_to_utc(json_text('payload', 'created_at')) }} as created_at,
    {{ iso_text_to_utc(json_text('payload', 'updated_at')) }} as updated_at,
    {{ iso_text_to_utc(json_text('payload', 'solved_at')) }} as solved_at,
    {{ json_value('payload', 'comments') }} as comments_json,
    _loaded_at
from source
