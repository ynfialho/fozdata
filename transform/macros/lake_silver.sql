{% macro lake_silver_location(model_name) -%}
    {%- set parts = model_name.split('__') -%}
    {%- if parts | length != 2 -%}
        {%- do exceptions.raise_compiler_error(
            'silver model ' ~ model_name ~ ' must be named <source>__<dataset>'
        ) -%}
    {%- endif -%}
    {{ return(lake_root() ~ 'silver/' ~ parts[0] ~ '/' ~ parts[1] ~ '.parquet') }}
{%- endmacro %}

{% macro silver_materialization() -%}
    {%- if adapter is defined and target.type == 'duckdb' -%}
        {{ return('external') }}
    {%- endif -%}
    {{ return('table') }}
{%- endmacro %}

{% macro silver_location() -%}
    {%- if adapter is defined and target.type == 'duckdb' -%}
        {{ return(lake_silver_location(model.name)) }}
    {%- endif -%}
    {{ return(none) }}
{%- endmacro %}

{% macro silver_numeric(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('silver_numeric')(expression)) }}
    {%- endif -%}
    {{ return(default__silver_numeric(expression)) }}
{%- endmacro %}

{% macro default__silver_numeric(expression) -%}
    ({{ expression }})::numeric
{%- endmacro %}

{% macro duckdb__silver_numeric(expression) -%}
    ({{ expression }})::decimal(38, 10)
{%- endmacro %}
