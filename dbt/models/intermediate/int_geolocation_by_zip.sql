-- One row per zip code prefix: the dedup rule for Olist's geolocation table, which has
-- 1,000,163 points for 19,015 prefixes (many per prefix, a few of them wrong).
--
-- Rule:
--   1. Drop points outside Brazil's bounding box (latitude -33.8..5.3, longitude
--      -74.0..-34.7). A few dozen points sit in other countries or the ocean.
--   2. Per prefix, take the MEDIAN latitude and longitude. The median ignores the
--      remaining stray points that an average would be pulled toward, and, unlike MODE,
--      it never has ties, so Snowflake and DuckDB give the same answer.
-- City and state come from the customers and sellers tables themselves, not from here:
-- geolocation spells cities inconsistently (accents) and 8 prefixes span two states.

select
    zip_code_prefix,
    median(latitude) as latitude,
    median(longitude) as longitude,
    count(*) as points_used
from {{ ref('stg_postgres__geolocation') }}
where latitude between -33.8 and 5.3
    and longitude between -74.0 and -34.7
group by zip_code_prefix
