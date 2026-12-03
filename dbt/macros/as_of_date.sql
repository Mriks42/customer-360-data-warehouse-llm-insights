{#
  "Today" for recency, churn and rolling windows, as a SQL date expression.

  The data is historical: real Olist orders end in October 2018. The real current date
  would make every customer look churned, so the default is the day after the last order
  in the data. Override for a backfill or a what-if:
      dbt build --vars '{as_of_date: "2018-06-01"}'
  Activity on or after this date is ignored by the 360 mart.
#}
{% macro as_of_date() -%}
    {%- if var('as_of_date') -%}
        cast('{{ var("as_of_date") }}' as date)
    {%- else -%}
        (select cast({{ dbt.dateadd('day', 1, 'max(purchase_date)') }} as date)
         from {{ ref('stg_postgres__orders') }})
    {%- endif -%}
{%- endmacro %}
