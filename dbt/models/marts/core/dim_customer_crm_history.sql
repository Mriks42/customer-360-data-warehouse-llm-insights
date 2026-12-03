-- One row per version of each CRM contact (SCD Type 2), from snap_salesforce_contacts.
-- Answers "which tier was this customer in on date X?":
--     where valid_from <= X and (valid_to > X or valid_to is null)
-- valid_from is Salesforce's own change time (SystemModstamp), not the time dbt ran.
--
-- The snapshot stores each version's original JSON; the fields are parsed here, with the
-- same mapping as stg_salesforce__contacts.

with snapshot as (

    select id, payload, dbt_scd_id, dbt_valid_from, dbt_valid_to
    from {{ ref('snap_salesforce_contacts') }}

),

identity as (

    select source_identifier, customer_key, customer_unique_id
    from {{ ref('int_customer_identity') }}
    where source_system = 'salesforce'

)

select
    snapshot.dbt_scd_id as crm_version_key,
    identity.customer_key,
    identity.customer_unique_id,
    snapshot.id as contact_id,
    {{ json_text('snapshot.payload', 'Tier__c') }} as tier,
    {{ json_text('snapshot.payload', 'Account_Manager__c') }} as account_manager,
    {{ json_text('snapshot.payload', 'MailingCity') }} as mailing_city,
    {{ json_text('snapshot.payload', 'MailingStateCode') }} as mailing_state_code,
    try_cast({{ json_text('snapshot.payload', 'Customer_Since__c') }} as date)
        as customer_since_date,
    {{ tz_to_utc('snapshot.dbt_valid_from') }} as valid_from,
    {{ tz_to_utc('snapshot.dbt_valid_to') }} as valid_to,
    snapshot.dbt_valid_to is null as is_current
from snapshot
left join identity on identity.source_identifier = snapshot.id
