-- One row per marketing campaign: weekly email newsletters, Black Friday promotions, and
-- always-on paid campaigns (one per paid channel per quarter). GENERATED source.

select
    {{ dbt_utils.generate_surrogate_key(['campaign_id']) }} as campaign_key,
    campaign_id,
    campaign_name,
    channel,
    objective,
    channel <> 'email' as is_paid,
    start_date,
    end_date,
    created_at
from {{ ref('stg_marketing__campaigns') }}
