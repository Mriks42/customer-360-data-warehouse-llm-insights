-- One row per Salesforce Contact.
--
-- The org has State/Country picklists enabled, so MailingState holds the state *name*
-- ("Rio de Janeiro") and MailingStateCode the two-letter code that matches Olist (RJ).
-- This model is also the input of the SCD Type 2 snapshot (snapshots/), so it keeps every
-- CRM field, typed and renamed, and nothing else.

with source as (

    select
        id,
        system_modstamp,
        payload
    from {{ source('salesforce', 'salesforce_contacts') }}
    qualify row_number() over (partition by id order by system_modstamp desc) = 1

)

select
    id as contact_id,
    {{ json_text('payload', 'FirstName') }} as first_name,
    {{ json_text('payload', 'LastName') }} as last_name,
    {{ json_text('payload', 'Email') }} as email_raw,
    lower(trim({{ json_text('payload', 'Email') }})) as email,
    {{ json_text('payload', 'MailingCity') }} as mailing_city,
    {{ json_text('payload', 'MailingStateCode') }} as mailing_state_code,
    {{ json_text('payload', 'MailingState') }} as mailing_state_name,
    {{ json_text('payload', 'MailingCountryCode') }} as mailing_country_code,
    {{ json_text('payload', 'Tier__c') }} as tier,
    {{ json_text('payload', 'Account_Manager__c') }} as account_manager,
    try_cast({{ json_text('payload', 'Customer_Since__c') }} as date) as customer_since_date,
    {{ json_text('payload', 'Contact_Key__c') }} as contact_key,
    {{ iso_text_to_utc(json_text('payload', 'CreatedDate')) }} as created_at,
    {{ iso_text_to_utc(json_text('payload', 'LastModifiedDate')) }} as last_modified_at,
    {{ tz_to_utc('system_modstamp') }} as system_modstamp
from source
