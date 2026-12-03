-- One row per person. GENERATED (not Olist): a synthetic email and name per
-- customer_unique_id. This is the identity spine: the system of record for email.
--
-- The email is normalized (trim + lowercase) and hashed with sha256, the one rule every
-- source's identifier is matched by (see int_customer_identity). Postgres already enforces
-- canonical emails; normalizing again costs nothing and keeps the rule in one place.

select
    customer_unique_id,
    lower(trim(email)) as email,
    {{ sha256_hex('lower(trim(email))') }} as email_sha256,
    first_name,
    last_name,
    {{ local_to_utc('created_at') }} as account_created_at  -- = first purchase
from {{ source('postgres', 'postgres_customer_accounts') }}
