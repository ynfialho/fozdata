{% macro lake_bronze_view(location) -%}
    select
        partition_key,
        run_id,
        loaded_at,
        record_no,
        payload,
        payload_hash
    from read_parquet('{{ location }}/*/*.parquet')
    qualify run_id = max(run_id) over (partition by partition_key)
{%- endmacro %}

{% macro lake_bronze_empty() -%}
    select
        null::varchar as partition_key,
        null::varchar as run_id,
        null::timestamptz as loaded_at,
        null::integer as record_no,
        null::varchar as payload,
        null::varchar as payload_hash
    where false
{%- endmacro %}

{% macro create_lake_bronze_views() -%}
    {%- if execute and target.type == 'duckdb' -%}
        {%- set bucket = env_var('FOZ_DBT_LAKE_BUCKET', 'lumescope-lake') -%}
        {%- set prefix = env_var('FOZ_DBT_LAKE_PREFIX', '') -%}
        {%- do run_query('create schema if not exists bronze') -%}
        {%- for node in graph.sources.values() if node.source_name == 'bronze' -%}
            {%- set location = 's3://' ~ bucket ~ '/' ~ prefix ~ node.meta.lake_path -%}
            {%- set found = run_query(
                "select count(*) from glob('" ~ location ~ "/*/*.parquet')"
            ) -%}
            {%- if found.columns[0].values()[0] > 0 -%}
                {%- set body = lake_bronze_view(location) -%}
            {%- else -%}
                {%- set body = lake_bronze_empty() -%}
            {%- endif -%}
            {%- do run_query(
                'create or replace view bronze.' ~ node.name ~ ' as ' ~ body
            ) -%}
        {%- endfor -%}
    {%- endif -%}
{%- endmacro %}
