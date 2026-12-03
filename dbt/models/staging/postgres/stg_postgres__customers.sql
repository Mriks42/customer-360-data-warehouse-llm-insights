-- One row per customer_id. Olist trap: customer_id is minted for every order, so this is
-- "the customer as of one order" (with the address used for that order). The person is
-- customer_unique_id. Counting customer_id would overcount people and hide repeat buyers.

select
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix as zip_code_prefix,
    customer_city as city,
    customer_state as state
from {{ source('postgres', 'postgres_customers') }}
