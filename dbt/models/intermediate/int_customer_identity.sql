{{ config(materialized='table') }}

-- Identity resolution: every customer identifier in every source, mapped to the person
-- (customer_unique_id). One row per (source_system, source_identifier).
--
-- Each source names people differently, on purpose:
--   postgres    customer_unique_id (the spine: customer_accounts holds each person's email)
--   salesforce  Contact Id, with Email
--   helpdesk    requester email, as typed (~5% mixed case or stray spaces)
--   usage       user_hash = sha256(lower(email)), from login events
--   marketing   user_hash = sha256(lower(email))
--
-- One rule matches them all: normalize the email (trim + lowercase), then compare it, or
-- its sha256, with the spine. The match is exact, not fuzzy. Every source carries an email
-- or its hash, so there is nothing to guess; matching on names would only add false
-- merges (Brazil has many people with the same common names).
--
-- Unmatched identifiers are kept (is_matched = false), e.g. marketing prospects who never
-- bought, so match rates can be reported instead of silently dropping rows. Facts look
-- people up here, so the rule lives in one place. Materialized as a table: every fact
-- table joins to it.

with accounts as (

    select customer_unique_id, email, email_sha256
    from {{ ref('stg_postgres__customer_accounts') }}

),

email_identifiers as (

    select
        'salesforce' as source_system,
        'contact_id' as identifier_type,
        contact_id as source_identifier,
        email_raw as email_as_sent,
        email as email_normalized
    from {{ ref('stg_salesforce__contacts') }}

    union all

    select distinct
        'helpdesk' as source_system,
        'requester_email' as identifier_type,
        requester_email_raw as source_identifier,
        requester_email_raw as email_as_sent,
        requester_email as email_normalized
    from {{ ref('stg_helpdesk__tickets') }}

),

hash_identifiers as (

    select 'usage' as source_system, user_hash
    from {{ ref('stg_usage__customer_daily') }}
    union
    select 'usage' as source_system, user_hash
    from {{ ref('stg_usage__sessions') }}
    where user_hash is not null
    union
    select 'marketing' as source_system, user_hash
    from {{ ref('stg_marketing__email_events') }}
    union
    select 'marketing' as source_system, user_hash
    from {{ ref('stg_marketing__email_attributions') }}

),

matched as (

    select
        'postgres' as source_system,
        'customer_unique_id' as identifier_type,
        customer_unique_id as source_identifier,
        customer_unique_id,
        'system_of_record' as match_method
    from accounts

    union all

    select
        e.source_system,
        e.identifier_type,
        e.source_identifier,
        a.customer_unique_id,
        case
            when a.customer_unique_id is null then 'unmatched'
            when e.email_as_sent = e.email_normalized then 'email_exact'
            else 'email_normalized'  -- matched only after trim + lowercase
        end as match_method
    from email_identifiers as e
    left join accounts as a on a.email = e.email_normalized

    union all

    select
        h.source_system,
        'user_hash' as identifier_type,
        h.user_hash as source_identifier,
        a.customer_unique_id,
        case when a.customer_unique_id is null then 'unmatched' else 'email_sha256' end
            as match_method
    from hash_identifiers as h
    left join accounts as a on a.email_sha256 = h.user_hash

)

select
    source_system,
    identifier_type,
    source_identifier,
    customer_unique_id,
    case when customer_unique_id is not null
        then {{ dbt_utils.generate_surrogate_key(['customer_unique_id']) }}
    end as customer_key,
    match_method,
    customer_unique_id is not null as is_matched
from matched
