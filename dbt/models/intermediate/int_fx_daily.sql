-- One row per calendar day: how many US dollars one Brazilian real buys.
--
-- ECB publishes rates on business days only. Weekends and holidays take the last
-- published rate before them (carry forward), which is how finance teams convert
-- weekend revenue. Days before the first published rate get none, and neither do days
-- more than 7 days after the last one: a stale rate is worse than a visible gap. (The
-- longest real gap between ECB publications in this history is 5 days, over Easter.)
--
-- Method: for each day, the latest publication date up to that day is a running MAX over
-- the published dates (MAX skips the NULLs of unpublished days), then that date's rate is
-- looked up. Portable SQL: no engine-specific IGNORE NULLS syntax.

with rates as (

    select
        rate_date,
        usd_per_brl
    from {{ ref('stg_fx__rates') }}

),

days as (

    select
        dim_date.date_day,
        max(rates.rate_date) over (
            order by dim_date.date_day rows between unbounded preceding and current row
        ) as rate_published_date
    from {{ ref('dim_date') }} as dim_date
    left join rates on rates.rate_date = dim_date.date_day

)

select
    days.date_day,
    rates.usd_per_brl,
    days.rate_published_date,
    days.rate_published_date <> days.date_day as is_carried_forward
from days
inner join rates on rates.rate_date = days.rate_published_date
where {{ dbt.datediff('days.rate_published_date', 'days.date_day', 'day') }} <= 7
