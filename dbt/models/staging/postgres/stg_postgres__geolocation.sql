-- Raw geolocation points: many per zip prefix (Olist trap). The dedup rule lives in
-- intermediate/int_geolocation_by_zip.

select
    geolocation_id,
    geolocation_zip_code_prefix as zip_code_prefix,
    geolocation_lat as latitude,
    geolocation_lng as longitude,
    geolocation_city as city,
    geolocation_state as state
from {{ source('postgres', 'postgres_geolocation') }}
