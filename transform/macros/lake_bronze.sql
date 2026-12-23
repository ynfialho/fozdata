{% macro lake_quoted_list(values) -%}
    {%- for value in values -%}
        {{ sql_string(value) }}{{ ", " if not loop.last }}
    {%- endfor -%}
{%- endmacro %}

{% macro lake_bronze_view(files) -%}
    select
        partition_key,
        run_id,
        loaded_at,
        record_no,
        payload,
        payload_hash
    from read_parquet([{{ lake_quoted_list(files) }}])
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

{% macro lake_root() -%}
    {%- set bucket = env_var('FOZ_DBT_LAKE_BUCKET', 'fozdata-lake') -%}
    {%- set prefix = env_var('FOZ_DBT_LAKE_PREFIX', '') -%}
    {%- if prefix and not prefix.endswith('/') -%}
        {%- set prefix = prefix ~ '/' -%}
    {%- endif -%}
    {{ return('s3://' ~ bucket ~ '/' ~ prefix) }}
{%- endmacro %}

{% macro lake_allowed_empty(declared) -%}
    {%- set raw = env_var('FOZ_DBT_LAKE_ALLOW_EMPTY', '').strip() -%}
    {%- if raw == 'true' -%}
        {{ return(declared) }}
    {%- endif -%}
    {%- set names = [] -%}
    {%- set unknown = [] -%}
    {%- for part in raw.split(',') if part.strip() -%}
        {%- do names.append(part.strip()) -%}
        {%- if part.strip() not in declared -%}
            {%- do unknown.append(part.strip()) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if unknown -%}
        {%- do exceptions.raise_compiler_error(
            'FOZ_DBT_LAKE_ALLOW_EMPTY names no bronze source: ' ~ unknown | join(', ')
            ~ '; set true or a comma-separated list of: ' ~ declared | join(', ')
        ) -%}
    {%- endif -%}
    {{ return(names) }}
{%- endmacro %}

{% macro create_lake_bronze_views() -%}
    {%- if execute and target.type == 'duckdb' -%}
        {%- set nodes = graph.sources.values()
            | selectattr('source_name', 'equalto', 'bronze') | list -%}
        {%- set allowed_empty = lake_allowed_empty(
            nodes | map(attribute='name') | sort
        ) -%}
        {%- do run_query('create schema if not exists bronze') -%}
        {%- for node in nodes -%}
            {%- if not node.meta.get('lake_path') -%}
                {%- do exceptions.raise_compiler_error(
                    'bronze source ' ~ node.name
                    ~ ' has no meta.lake_path in models/sources.yml'
                ) -%}
            {%- endif -%}
            {%- set location = lake_root() ~ node.meta.lake_path -%}
            {%- set latest = run_query(
                "select file from glob(" ~ sql_string(location ~ '/*/*.parquet') ~ ") "
                ~ "qualify row_number() over ("
                ~ "partition by string_split(file, '/')[-2] "
                ~ "order by string_split(file, '/')[-1] desc) = 1 "
                ~ "order by file"
            ) -%}
            {%- set files = latest.columns[0].values() -%}
            {%- if files | length > 0 -%}
                {%- set body = lake_bronze_view(files) -%}
            {%- elif node.name in allowed_empty -%}
                {%- set body = lake_bronze_empty() -%}
            {%- else -%}
                {%- do exceptions.raise_compiler_error(
                    'no bronze Parquet files at ' ~ location
                    ~ '/<partition>/<run_id>.parquet for source ' ~ node.name
                    ~ '; load it, or set FOZ_DBT_LAKE_ALLOW_EMPTY=true'
                ) -%}
            {%- endif -%}
            {%- do run_query(
                'create or replace view bronze.' ~ node.name ~ ' as ' ~ body
            ) -%}
        {%- endfor -%}
    {%- endif -%}
{%- endmacro %}
