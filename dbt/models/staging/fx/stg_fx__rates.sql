-- One row per ECB business day: how many US dollars one Brazilian real buys.

with source as (

    select
        rate_date,
        payload,
        _loaded_at
    from {{ source('fx', 'fx_rates') }}
    qualify row_number() over (partition by rate_date order by _loaded_at desc) = 1

)

select
    rate_date,
    {{ json_text('payload', 'base') }} as base_currency,
    {{ json_text('payload', 'quote') }} as quote_currency,
    cast({{ json_text('payload', 'rate') }} as double) as usd_per_brl
from source
