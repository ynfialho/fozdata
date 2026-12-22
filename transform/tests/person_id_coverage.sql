-- depends_on: {{ ref('pncp__procurements') }}
-- depends_on: {{ ref('pncp__procurement_items') }}
-- depends_on: {{ ref('pncp__awards') }}
-- depends_on: {{ ref('pncp__contracts') }}
-- depends_on: {{ ref('receita_cnpj__companies') }}
-- depends_on: {{ ref('receita_cnpj__establishments') }}
-- depends_on: {{ ref('cgu_sanctions__ceis') }}
-- depends_on: {{ ref('cgu_sanctions__cnep') }}
-- depends_on: {{ ref('company') }}
-- depends_on: {{ ref('procurements') }}
-- depends_on: {{ ref('procurement_items') }}
-- depends_on: {{ ref('awards') }}
-- depends_on: {{ ref('contracts') }}
-- depends_on: {{ ref('sanctions') }}
-- depends_on: {{ ref('supplier_totals') }}
-- depends_on: {{ ref('agency_totals') }}
{% set models = person_id_models() %}
{% set dependencies = person_id_test_dependencies() %}
{% set selected = person_id_selected_models() %}

with columns as (
    select
        table_schema::text as table_schema,
        table_name::text as table_name,
        column_name::text as column_name,
        data_type::text as data_type
    from information_schema.columns
),

expected as (
    select
        null::text as table_schema,
        null::text as table_name,
        false as is_dependency,
        false as is_selected
    {%- for node in models.values() %}
        union all
        select
            '{{ node.schema }}' as table_schema,
            '{{ node.alias }}' as table_name,
            {{ node.unique_id in dependencies }} as is_dependency,
            {{ node.unique_id in selected }} as is_selected
    {%- endfor %}
),

gaps as (
    {{ uncovered_text_columns('columns') }}
)

select
    gaps.table_schema,
    gaps.table_name,
    gaps.column_name,
    'text column without no_person_id or person_id_exempt' as problem
from gaps
union all
select
    expected.table_schema,
    expected.table_name,
    null as column_name,
    'model is selected but not built' as problem
from expected
where
    expected.is_selected
    and not exists (
        select 1
        from columns
        where
            columns.table_schema = expected.table_schema
            and columns.table_name = expected.table_name
    )
union all
select
    expected.table_schema,
    expected.table_name,
    null as column_name,
    'model is missing from the depends_on list of this test' as problem
from expected
where
    expected.table_schema is not null
    and not expected.is_dependency
