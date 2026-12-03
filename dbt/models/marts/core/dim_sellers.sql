-- One row per seller, with coordinates from the deduplicated geolocation (NULL for the few
-- zip prefixes Olist's geolocation table doesn't cover).

select
    {{ dbt_utils.generate_surrogate_key(['s.seller_id']) }} as seller_key,
    s.seller_id,
    s.zip_code_prefix,
    s.city,
    s.state,
    g.latitude,
    g.longitude
from {{ ref('stg_postgres__sellers') }} as s
left join {{ ref('int_geolocation_by_zip') }} as g on g.zip_code_prefix = s.zip_code_prefix
