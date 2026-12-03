-- One row per order: the latest version in RAW.
--
-- RAW can hold more than one version of an order: loads replace by window on updated_at,
-- so an order that changes later lands again in a later window while its old row stays in
-- the earlier one. Today each order appears once (Olist is a final-state snapshot), but
-- the rule makes daily incremental loads safe.
--
-- Olist timestamps are São Paulo wall-clock time; they become naive UTC here (`*_at`). The
-- business dates (`*_date`) are the São Paulo calendar days, read straight from the raw
-- local time.

with source as (

    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date,
        updated_at,
        _loaded_at
    from {{ source('postgres', 'postgres_orders') }}
    qualify row_number() over (
        partition by order_id order by updated_at desc, _loaded_at desc
    ) = 1

)

select
    order_id,
    customer_id,  -- the per-order customer record, not the person (see stg_postgres__customers)
    order_status,
    {{ local_to_utc('order_purchase_timestamp') }} as purchased_at,
    {{ local_to_utc('order_approved_at') }} as approved_at,
    {{ local_to_utc('order_delivered_carrier_date') }} as delivered_to_carrier_at,
    {{ local_to_utc('order_delivered_customer_date') }} as delivered_to_customer_at,
    {{ local_to_utc('updated_at') }} as updated_at,
    cast(order_purchase_timestamp as date) as purchase_date,
    cast(order_delivered_customer_date as date) as delivered_date,
    -- Olist estimates are dates (always midnight), so they stay dates.
    cast(order_estimated_delivery_date as date) as estimated_delivery_date,
    _loaded_at
from source
