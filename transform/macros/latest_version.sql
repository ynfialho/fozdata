{% macro latest_version_order(recency) -%}
    {% if recency is not none -%}
    {{ recency }} desc nulls last,
    {% endif -%}
    bronze.partition_key desc nulls first,
    bronze.loaded_at desc nulls first,
    bronze.record_no desc nulls first,
    bronze.run_id desc nulls first
{%- endmacro %}

{% macro latest_version(table, key, recency=none) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('latest_version')(table, key, recency)) }}
    {%- else -%}
        {{ postgres__latest_version(table, key, recency) }}
    {%- endif -%}
{%- endmacro %}

{% macro postgres__latest_version(table, key, recency=none) -%}
    select
        ranked.partition_key,
        ranked.run_id,
        ranked.loaded_at,
        ranked.payload
    from (
        select
            bronze.partition_key,
            bronze.run_id,
            bronze.loaded_at,
            bronze.payload,
            row_number() over (
                partition by {{ key }}
                order by {{ latest_version_order(recency) }}
            ) as version_rank
        from {{ source('bronze', table) }} as bronze
    ) as ranked
    where ranked.version_rank = 1
{%- endmacro %}

{% macro duckdb__latest_version(table, key, recency=none) -%}
    select
        bronze.partition_key,
        bronze.run_id,
        bronze.loaded_at,
        bronze.payload
    from {{ source('bronze', table) }} as bronze
    qualify row_number() over (
        partition by {{ key }}
        order by {{ latest_version_order(recency) }}
    ) = 1
{%- endmacro %}
