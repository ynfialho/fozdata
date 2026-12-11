{% macro latest_version(table, key, recency=none) -%}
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
                order by
                    {% if recency is not none -%}
    {{ recency }} desc nulls last,
                    {% endif -%}
                    bronze.partition_key desc,
                    bronze.loaded_at desc,
                    bronze.record_no desc
            ) as version_rank
        from {{ source('bronze', table) }} as bronze
    ) as ranked
    where ranked.version_rank = 1
{%- endmacro %}
