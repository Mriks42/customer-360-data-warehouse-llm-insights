{#
  The few SQL expressions that differ between Snowflake and DuckDB.

  Models call these instead of engine-specific syntax, so the same model runs on both
  targets. adapter.dispatch picks `snowflake__<name>` or `duckdb__<name>` from the active
  target. Everything else in the project is SQL both engines share (QUALIFY, TRY_CAST,
  MEDIAN, MODE, ...) or a cross-database macro from dbt itself (dbt.datediff, dbt.dateadd).

  Time conventions (see dbt_project.yml):
    * every timestamp column in staging and marts is naive UTC (`*_at`)
    * every event also gets a business date in São Paulo (`*_date`)
#}


{# ---- semi-structured data (API payloads land as VARIANT / JSON) ----------------------- #}

{# A top-level key of a JSON document, as text. JSON null -> SQL NULL. Keys are case-sensitive. #}
{% macro json_text(column, key) -%}
    {{ return(adapter.dispatch('json_text')(column, key)) }}
{%- endmacro %}

{% macro snowflake__json_text(column, key) -%}
    {{ column }}:"{{ key }}"::varchar
{%- endmacro %}

{% macro duckdb__json_text(column, key) -%}
    ({{ column }} ->> '{{ key }}')
{%- endmacro %}


{# A top-level key of a JSON document, still as JSON (for arrays and objects). #}
{% macro json_value(column, key) -%}
    {{ return(adapter.dispatch('json_value')(column, key)) }}
{%- endmacro %}

{% macro snowflake__json_value(column, key) -%}
    {{ column }}:"{{ key }}"
{%- endmacro %}

{% macro duckdb__json_value(column, key) -%}
    ({{ column }} -> '{{ key }}')
{%- endmacro %}


{# A JSON scalar (e.g. one element of an array of strings) as text, without quotes. #}
{% macro json_scalar_text(expression) -%}
    {{ return(adapter.dispatch('json_scalar_text')(expression)) }}
{%- endmacro %}

{% macro snowflake__json_scalar_text(expression) -%}
    {{ expression }}::varchar
{%- endmacro %}

{% macro duckdb__json_scalar_text(expression) -%}
    ({{ expression }} ->> '$')
{%- endmacro %}


{#
  One row per element of a JSON array, for use after a FROM item:
      from tickets as t, {{ flatten_json_array('t.payload_comments', 'c') }}
  exposes c.value (the element, as JSON) and c.index (0-based position).
  Rows whose array is NULL or empty produce no output rows (like an inner join).
#}
{% macro flatten_json_array(column, alias) -%}
    {{ return(adapter.dispatch('flatten_json_array')(column, alias)) }}
{%- endmacro %}

{% macro snowflake__flatten_json_array(column, alias) -%}
    lateral flatten(input => {{ column }}) as {{ alias }}
{%- endmacro %}

{% macro duckdb__flatten_json_array(column, alias) -%}
    lateral (
        select
            unnest(cast({{ column }} as json[])) as value,
            generate_subscripts(cast({{ column }} as json[]), 1) - 1 as index
    ) as {{ alias }}
{%- endmacro %}


{# ---- hashing ------------------------------------------------------------------------- #}

{# sha256 as 64 lowercase hex characters, the hash the usage and marketing sources use. #}
{% macro sha256_hex(expression) -%}
    {{ return(adapter.dispatch('sha256_hex')(expression)) }}
{%- endmacro %}

{% macro snowflake__sha256_hex(expression) -%}
    sha2({{ expression }}, 256)
{%- endmacro %}

{% macro duckdb__sha256_hex(expression) -%}
    sha256({{ expression }})
{%- endmacro %}


{# ---- time zones ---------------------------------------------------------------------- #}

{# Naive business-clock (São Paulo) timestamp -> naive UTC. Uses the tz database, so the
   daylight-saving periods Brazil had until 2019 are handled. #}
{% macro local_to_utc(expression) -%}
    {{ return(adapter.dispatch('local_to_utc')(expression)) }}
{%- endmacro %}

{% macro snowflake__local_to_utc(expression) -%}
    convert_timezone('{{ var("business_timezone") }}', 'UTC', {{ expression }})
{%- endmacro %}

{% macro duckdb__local_to_utc(expression) -%}
    ((({{ expression }}) at time zone '{{ var("business_timezone") }}') at time zone 'UTC')
{%- endmacro %}


{# Naive UTC timestamp -> naive business-clock (São Paulo) timestamp. #}
{% macro utc_to_local(expression) -%}
    {{ return(adapter.dispatch('utc_to_local')(expression)) }}
{%- endmacro %}

{% macro snowflake__utc_to_local(expression) -%}
    convert_timezone('UTC', '{{ var("business_timezone") }}', {{ expression }})
{%- endmacro %}

{% macro duckdb__utc_to_local(expression) -%}
    ((({{ expression }}) at time zone 'UTC') at time zone '{{ var("business_timezone") }}')
{%- endmacro %}


{# The business (São Paulo) date of a naive UTC timestamp. #}
{% macro local_date(utc_expression) -%}
    cast({{ utc_to_local(utc_expression) }} as date)
{%- endmacro %}


{# Timestamp with time zone (an instant) -> naive UTC. #}
{% macro tz_to_utc(expression) -%}
    {{ return(adapter.dispatch('tz_to_utc')(expression)) }}
{%- endmacro %}

{% macro snowflake__tz_to_utc(expression) -%}
    convert_timezone('UTC', {{ expression }})::timestamp_ntz
{%- endmacro %}

{% macro duckdb__tz_to_utc(expression) -%}
    (({{ expression }}) at time zone 'UTC')
{%- endmacro %}


{# ISO 8601 text with an offset -> naive UTC; NULL if unparseable. Offsets come as 'Z' or
   '+00:00' (helpdesk, marketing) or '+0000' without a colon (Salesforce). DuckDB reads all
   three; Snowflake's automatic format misses '+0000' and silently returns NULL, so it falls
   back to explicit formats (found by scripts/check_dbt_parity.py). #}
{% macro iso_text_to_utc(expression) -%}
    {{ return(adapter.dispatch('iso_text_to_utc')(expression)) }}
{%- endmacro %}

{% macro snowflake__iso_text_to_utc(expression) -%}
    convert_timezone('UTC', coalesce(
        try_to_timestamp_tz({{ expression }}),
        try_to_timestamp_tz({{ expression }}, 'YYYY-MM-DD"T"HH24:MI:SS.FFTZHTZM'),
        try_to_timestamp_tz({{ expression }}, 'YYYY-MM-DD"T"HH24:MI:SSTZHTZM')
    ))::timestamp_ntz
{%- endmacro %}

{% macro duckdb__iso_text_to_utc(expression) -%}
    (try_cast({{ expression }} as timestamptz) at time zone 'UTC')
{%- endmacro %}
