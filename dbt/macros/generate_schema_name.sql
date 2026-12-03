{#
  Use each folder's schema name as is (STAGING, MARTS, ...).

  dbt's default prefixes it with the target schema (e.g. MARTS_STAGING) so that several
  developers sharing one warehouse don't overwrite each other. Here, development happens in
  a local DuckDB file, so the Snowflake target is the only writer and gets clean names that
  BI tools and the text-to-SQL app can rely on.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
