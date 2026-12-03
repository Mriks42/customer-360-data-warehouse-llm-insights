-- One row per person (customer_unique_id): who they are, where they live now, and their
-- CRM attributes. 96,096 people behind 99,441 per-order customer_ids.
--
-- Type 1 (current values only). The CRM history lives in dim_customer_crm_history (from
-- the SCD Type 2 snapshot), and the address at each order lives on fct_orders.

with accounts as (

    select customer_unique_id, email, email_sha256, first_name, last_name, account_created_at
    from {{ ref('stg_postgres__customer_accounts') }}

),

address as (

    select customer_unique_id, zip_code_prefix, city, state
    from {{ ref('int_customer_latest_address') }}

),

geo as (

    select zip_code_prefix, latitude, longitude
    from {{ ref('int_geolocation_by_zip') }}

),

crm as (

    select
        i.customer_unique_id,
        c.contact_id,
        c.tier,
        c.account_manager,
        c.customer_since_date
    from {{ ref('stg_salesforce__contacts') }} as c
    inner join {{ ref('int_customer_identity') }} as i
        on i.source_system = 'salesforce'
        and i.source_identifier = c.contact_id
        and i.is_matched

)

select
    {{ dbt_utils.generate_surrogate_key(['accounts.customer_unique_id']) }} as customer_key,
    accounts.customer_unique_id,
    accounts.email,
    accounts.email_sha256,
    accounts.first_name,
    accounts.last_name,
    accounts.account_created_at,
    address.zip_code_prefix,
    address.city,
    address.state,
    geo.latitude,
    geo.longitude,
    crm.contact_id as salesforce_contact_id,
    crm.tier as crm_tier,
    crm.account_manager,
    crm.customer_since_date as crm_customer_since_date,
    crm.contact_id is not null as is_crm_contact
from accounts
left join address on address.customer_unique_id = accounts.customer_unique_id
left join geo on geo.zip_code_prefix = address.zip_code_prefix
left join crm on crm.customer_unique_id = accounts.customer_unique_id
