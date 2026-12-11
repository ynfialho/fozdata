{% macro gold_sequence() -%}
create sequence if not exists {{ this.schema }}.{{ this.identifier }}_row_id_seq
{%- endmacro %}

{% macro gold_rows(relation, primary_key) -%}
{%- set sequence = this.schema ~ '.' ~ this.identifier ~ '_row_id_seq' -%}
    hashed as (
        select
            candidate.*,
            md5(
                (to_jsonb(candidate) - 'run_id' - 'loaded_at')::text
            ) as row_hash
        from {{ relation }} as candidate
    )

    {% if is_incremental() -%}
        select
            hashed.*,
            coalesce(existing.row_id, nextval('{{ sequence }}')) as row_id,
            now() as updated_at
        from hashed
        left join {{ this }} as existing
            on {% for column in primary_key -%}
{%- if not loop.first %} and {% endif -%}
                existing.{{ column }} = hashed.{{ column }}
            {%- endfor %}
        where existing.row_id is null or existing.row_hash != hashed.row_hash
    {%- else -%}
        select
            hashed.*,
            nextval('{{ sequence }}') as row_id,
            now() as updated_at
        from hashed
{%- endif %}
{%- endmacro %}
