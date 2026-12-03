-- One row per ticket comment, flattened from each ticket's comments array (latest ticket
-- version only). Used for response-time metrics and, in Phase 6, LLM summaries.

select
    t.ticket_id,
    cast({{ json_text('c.value', 'comment_id') }} as integer) as comment_id,
    c.index as comment_position,  -- 0 = the opening message
    {{ json_text('c.value', 'author_type') }} as author_type,
    {{ json_text('c.value', 'author_name') }} as author_name,
    {{ json_text('c.value', 'body') }} as body,
    {{ iso_text_to_utc(json_text('c.value', 'created_at')) }} as created_at
from {{ ref('stg_helpdesk__tickets') }} as t,
    {{ flatten_json_array('t.comments_json', 'c') }}
