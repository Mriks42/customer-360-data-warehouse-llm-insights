-- Two independent links between a ticket and a person must agree: the requester email
-- (through identity resolution) and the order the ticket names (through Olist's
-- order -> customer). A disagreement means identity resolution matched the wrong person.

select
    t.ticket_id,
    t.order_id,
    t.customer_unique_id as person_from_email,
    o.customer_unique_id as person_from_order
from {{ ref('fct_tickets') }} as t
inner join {{ ref('fct_orders') }} as o on o.order_id = t.order_id
where t.customer_unique_id <> o.customer_unique_id
    or t.customer_unique_id is null
