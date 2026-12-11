{% macro gold_sequence() -%}
create sequence if not exists {{ this.schema }}.{{ this.identifier }}_row_id_seq
{%- endmacro %}

{% macro gold_key_match(left, right, primary_key) -%}
{%- for column in primary_key -%}
{%- if not loop.first %} and {% endif -%}
{{ left }}.{{ column }} = {{ right }}.{{ column }}
{%- endfor -%}
{%- endmacro %}

{% macro gold_rows(relation, primary_key) -%}
{%- set sequence = this.schema ~ '.' ~ this.identifier ~ '_row_id_seq' -%}
{%- set sync_columns = ['row_id', 'updated_at', 'deleted_at'] -%}
    hashed as (
        select
            candidate.*,
            md5(
                (to_jsonb(candidate) - 'run_id' - 'loaded_at')::text
            ) as row_hash
        from {{ relation }} as candidate
    )

    {% if is_incremental() -%}
{%- set kept = [] -%}
{%- if adapter is defined -%}
{%- for column in adapter.get_columns_in_relation(this) -%}
{%- if column.name not in sync_columns -%}
                    {%- do kept.append('existing.' ~ adapter.quote(column.name)) -%}
                {%- endif -%}
            {%- endfor -%}
        {%- else -%}
            {%- do kept.append('existing.row_hash') -%}
        {%- endif -%}
        select
            hashed.*,
            coalesce(existing.row_id, nextval('{{ sequence }}')) as row_id,
            now() as updated_at,
            null::timestamptz as deleted_at
        from hashed
        left join {{ this }} as existing
            on {{ gold_key_match('existing', 'hashed', primary_key) }}
        where
            existing.row_id is null
            or existing.row_hash != hashed.row_hash
            or existing.deleted_at is not null

        union all

        select
            {{ kept | join(', ') }},
            existing.row_id,
            now() as updated_at,
            now() as deleted_at
        from {{ this }} as existing
        where
            existing.deleted_at is null
            and not exists (
                select 1
                from hashed
                where {{ gold_key_match('existing', 'hashed', primary_key) }}
            )
    {%- else -%}
        select
            hashed.*,
            nextval('{{ sequence }}') as row_id,
            now() as updated_at,
            null::timestamptz as deleted_at
        from hashed
{%- endif %}
{%- endmacro %}
