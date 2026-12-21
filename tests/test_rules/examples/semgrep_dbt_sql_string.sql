{% macro lake_location() -%}
    {%- set bucket = env_var('FOZ_DBT_LAKE_BUCKET', 'fozdata-lake') -%}
    {%- set prefix = env_var("FOZ_DBT_LAKE_PREFIX", "") -%}
    {{ return('s3://' ~ bucket ~ '/' ~ prefix) }}
{%- endmacro %}

{% macro local_time(value) -%}
    ({{ value }})::timestamp at time zone {{ sql_string(var("source_timezone")) }}
{%- endmacro %}

{% macro joined() -%}
    select 'a' || {{ sql_string(env_var('FOZ_DBT_NAME', 'x')) }} || 'b'
{%- endmacro %}

{% macro pattern() -%}
    regexp_replace(value, '{{ timestamp_naive_pattern() }}', '', 'g')
{%- endmacro %}
