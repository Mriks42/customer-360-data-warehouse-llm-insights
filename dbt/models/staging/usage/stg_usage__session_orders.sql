-- One row per (session, order): the orders purchased in each session, flattened from the
-- session's ORDER_IDS array. Links Olist orders to the visit that produced them.

select
    s.session_id,
    {{ json_scalar_text('o.value') }} as order_id
from {{ ref('stg_usage__sessions') }} as s,
    {{ flatten_json_array('s.order_ids_json', 'o') }}
