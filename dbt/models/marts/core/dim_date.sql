-- One row per calendar day, 2016-01-01 to 2018-12-31 (covers every source's history).
-- The key is the date itself: readable, and BI tools recognise it as a date. Every fact's
-- *_date column (a São Paulo business date) joins here.
--
-- Weekday and month names are computed with CASE rather than engine functions, because
-- Snowflake and DuckDB name and number days differently (DAYOFWEEK, MONTHNAME).

with spine as (

    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2016-01-01' as date)",
        end_date="cast('2019-01-01' as date)"
    ) }}

),

days as (

    select
        cast(date_day as date) as date_day,
        -- 1 = Monday ... 7 = Sunday, counted from a known Monday (2016-01-04)
        mod({{ dbt.datediff("cast('2016-01-04' as date)", "cast(date_day as date)", "day") }} + 7000, 7) + 1
            as day_of_week
    from spine

)

select
    date_day,
    extract(year from date_day) as year,
    extract(quarter from date_day) as quarter,
    extract(month from date_day) as month,
    extract(day from date_day) as day_of_month,
    day_of_week,
    case day_of_week
        when 1 then 'Monday' when 2 then 'Tuesday' when 3 then 'Wednesday'
        when 4 then 'Thursday' when 5 then 'Friday' when 6 then 'Saturday' else 'Sunday'
    end as day_name,
    day_of_week >= 6 as is_weekend,
    case extract(month from date_day)
        when 1 then 'January' when 2 then 'February' when 3 then 'March'
        when 4 then 'April' when 5 then 'May' when 6 then 'June' when 7 then 'July'
        when 8 then 'August' when 9 then 'September' when 10 then 'October'
        when 11 then 'November' else 'December'
    end as month_name,
    cast({{ dbt.date_trunc('month', 'date_day') }} as date) as month_start_date,
    cast({{ dbt.dateadd('day', '1 - day_of_week', 'date_day') }} as date) as week_start_date,  -- Monday
    cast(extract(year from date_day) as varchar) || '-Q'
        || cast(extract(quarter from date_day) as varchar) as year_quarter
from days
