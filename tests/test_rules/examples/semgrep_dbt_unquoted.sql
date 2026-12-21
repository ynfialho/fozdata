{% macro lake_location() -%}
    select * from read_parquet('s3://{{ env_var("FOZ_DBT_LAKE_BUCKET") }}/bronze') -- expect
{%- endmacro %}

{% macro local_time(value) -%}
    ({{ value }})::timestamp at time zone '{{ var("source_timezone") }}' -- expect
{%- endmacro %}

{% macro tail() -%}
    select 1 where 'a' = 'b' and name = '{{ env_var('FOZ_DBT_NAME', 'x') }}' -- expect
{%- endmacro %}
