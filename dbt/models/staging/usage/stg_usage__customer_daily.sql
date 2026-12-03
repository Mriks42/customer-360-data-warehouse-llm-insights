-- One row per São Paulo day and user_hash: additive usage counts, so any period is a SUM
-- (devices is distinct per day and doesn't add up across days).

select
    activity_date,
    user_hash,
    sessions,
    sessions_logged_in,
    sessions_stitched,
    devices,
    active_seconds,
    events,
    product_views,
    searches,
    add_to_carts,
    checkouts_started,
    purchases,
    cart_abandon_sessions,
    email_sessions,
    paid_sessions
from {{ source('usage', 'usage_customer_daily') }}
