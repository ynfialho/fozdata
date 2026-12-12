with columns as (
    select
        'silver' as table_schema,
        'pncp__contracts' as table_name,
        'supplier_name' as column_name,
        'text' as data_type
    union all
    select
        'silver' as table_schema,
        'pncp__contracts' as table_name,
        'contract_id' as column_name,
        'text' as data_type
    union all
    select
        'silver' as table_schema,
        'pncp__contracts' as table_name,
        'unlisted_text' as column_name,
        'character varying' as data_type
    union all
    select
        'silver' as table_schema,
        'pncp__contracts' as table_name,
        'unlisted_json' as column_name,
        'jsonb' as data_type
    union all
    select
        'silver' as table_schema,
        'pncp__contracts' as table_name,
        'unlisted_number' as column_name,
        'numeric' as data_type
    union all
    select
        'public' as table_schema,
        'pncp__contracts' as table_name,
        'unlisted_elsewhere' as column_name,
        'text' as data_type
),

expected as (
    select 'unlisted_text' as column_name
    union all
    select 'unlisted_json' as column_name
),

found as (
    {{ uncovered_text_columns('columns') }}
)

select
    coalesce(found.column_name, expected.column_name) as column_name,
    case
        when found.column_name is null then 'gap not reported'
        else 'covered column reported'
    end as problem
from found
full outer join expected
    on found.column_name = expected.column_name
where found.column_name is null or expected.column_name is null
