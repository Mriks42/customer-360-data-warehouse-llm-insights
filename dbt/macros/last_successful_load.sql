{#
  Source freshness from RAW.LOAD_LOG: when did the pipeline last load this table?

  Used as `loaded_at_query` on every source instead of `loaded_at_field: _loaded_at`.
  max(_loaded_at) only moves when a load inserts rows, and many daily windows are
  legitimately empty (no FX rate on weekends, a day without reviews). With _loaded_at, a
  table looks stale even though its load ran and succeeded; the load log records every
  load, including zero-row ones, so freshness means "the pipeline loaded this table
  recently", which is what it's meant to say here (the data itself ends in 2018).

  `relation` is the source table (`this` when dbt renders loaded_at_query). LOAD_LOG sits
  next to it in RAW and stores table names in upper case.
#}
{% macro last_successful_load(relation) -%}
    select max(finished_at)
    from {{ relation.schema }}.load_log
    where upper(table_name) = upper('{{ relation.identifier }}')
      and status = 'succeeded'
{%- endmacro %}
