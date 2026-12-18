{% macro lake_silver_location(model_name) -%}
    {%- set parts = model_name.split('__') -%}
    {%- if parts | length != 2 -%}
        {%- do exceptions.raise_compiler_error(
            'silver model ' ~ model_name ~ ' must be named <source>__<dataset>'
        ) -%}
    {%- endif -%}
    {{ return(
        lake_root() ~ 'silver/_runs/' ~ lake_run_id() ~ '/'
        ~ parts[0] ~ '/' ~ parts[1] ~ '.parquet'
    ) }}
{%- endmacro %}

{% macro lake_run_id() -%}
    {%- set run_id = env_var('FOZ_DBT_LAKE_RUN_ID', '') -%}
    {%- if not run_id and not execute -%}
        {{ return('unparsed') }}
    {%- endif -%}
    {%- if not modules.re.fullmatch('[A-Za-z0-9]+', run_id) -%}
        {%- do exceptions.raise_compiler_error(
            'FOZ_DBT_LAKE_RUN_ID must be ASCII alphanumeric; run foz transform --target lake'
        ) -%}
    {%- endif -%}
    {{ return(run_id) }}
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

{% macro silver_integer(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('silver_integer')(expression)) }}
    {%- endif -%}
    {{ return(postgres__silver_integer(expression)) }}
{%- endmacro %}

{% macro postgres__silver_integer(expression) -%}
    ({{ expression }})::integer
{%- endmacro %}

{% macro duckdb__silver_integer(expression) -%}
    case
        when {{ expression }} is null then null
        when regexp_full_match(trim({{ expression }}), '[+-]?[0-9]+([.]0+)?')
            then regexp_replace(trim({{ expression }}), '[.]0+$', '')::integer
        else error('silver_integer: not a whole number: ' || {{ expression }})
    end
{%- endmacro %}
