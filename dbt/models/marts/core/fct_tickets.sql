-- One row per support ticket (18,681), linked to the person through the requester email
-- (normalized; see int_customer_identity) and, when the ticket names one, to the order.
--
-- Response metrics come from the comments: first response = first agent comment.
-- GENERATED source: the numbers describe the generator's rules, not a real support team.

with tickets as (

    select
        ticket_id, subject, description, status, priority, channel, requester_email_raw,
        order_reference, satisfaction_rating, created_at, updated_at, solved_at
    from {{ ref('stg_helpdesk__tickets') }}

),

identity as (

    select source_identifier, customer_key, customer_unique_id, match_method
    from {{ ref('int_customer_identity') }}
    where source_system = 'helpdesk'

),

comments as (

    select
        ticket_id,
        count(*) as comment_count,
        sum(case when author_type = 'agent' then 1 else 0 end) as agent_comment_count,
        sum(case when author_type = 'customer' then 1 else 0 end) as customer_comment_count,
        min(case when author_type = 'agent' then created_at end) as first_agent_response_at
    from {{ ref('stg_helpdesk__ticket_comments') }}
    group by ticket_id

)

select
    tickets.ticket_id,
    identity.customer_key,
    identity.customer_unique_id,
    identity.match_method as customer_match_method,
    tickets.order_reference as order_id,
    tickets.subject,
    tickets.description,
    tickets.status,
    tickets.status in ('new', 'open', 'pending') as is_open,
    tickets.priority,
    tickets.channel,
    tickets.satisfaction_rating,
    tickets.created_at,
    {{ local_date('tickets.created_at') }} as created_date,
    tickets.updated_at,
    tickets.solved_at,
    comments.first_agent_response_at,
    {{ dbt.datediff('tickets.created_at', 'comments.first_agent_response_at', 'minute') }}
        as first_response_minutes,
    {{ dbt.datediff('tickets.created_at', 'tickets.solved_at', 'hour') }} as hours_to_solve,
    coalesce(comments.comment_count, 0) as comment_count,
    coalesce(comments.agent_comment_count, 0) as agent_comment_count,
    coalesce(comments.customer_comment_count, 0) as customer_comment_count
from tickets
left join identity on identity.source_identifier = tickets.requester_email_raw
left join comments on comments.ticket_id = tickets.ticket_id
