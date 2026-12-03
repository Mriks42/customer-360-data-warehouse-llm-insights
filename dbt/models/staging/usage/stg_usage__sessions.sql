-- One row per session. user_hash is set only when the session itself contains a login
-- (Spark's SESSION_USER_HASH, which never changes). Sessions Spark links to a person through
-- their device appear only in the daily table (stg_usage__customer_daily), because that
-- link can change when the device logs in later. Every purchase session has a login.

select
    session_id,
    device_id,
    platform,
    activity_date,  -- São Paulo day the session started on
    {{ tz_to_utc('session_start') }} as session_start_at,
    {{ tz_to_utc('session_end') }} as session_end_at,
    duration_seconds,
    event_count,
    page_views,
    product_views,
    searches,
    add_to_carts,
    remove_from_carts,
    checkouts_started,
    logins,
    purchases,
    distinct_products_viewed,
    order_ids as order_ids_json,
    landing_page,
    utm_source,
    utm_medium,
    utm_campaign,
    session_user_hash as user_hash,
    login_user_count,
    crosses_midnight
from {{ source('usage', 'usage_sessions') }}
