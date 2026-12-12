{% macro cnpj(expression) -%}
    case
        when
            upper(regexp_replace({{ expression }}, '[^0-9A-Za-z]', '', 'g'))
            ~ '^[0-9A-Z]{12}[0-9]{2}$'
            then upper(regexp_replace({{ expression }}, '[^0-9A-Za-z]', '', 'g'))
    end
{%- endmacro %}

{% macro local_timestamp(expression) -%}
    (({{ expression }})::timestamp at time zone '{{ var("source_timezone") }}')
{%- endmacro %}

{% macro brazilian_number(expression) -%}
    (
        case
            when nullif(trim({{ expression }}), '') like '%,%'
                then replace(replace(trim({{ expression }}), '.', ''), ',', '.')
            else nullif(trim({{ expression }}), '')
        end
    )::numeric
{%- endmacro %}

{% macro person_id_digits() -%}
    [0-9]{11}|[0-9]{9}-[0-9]{2}|[0-9]{3}\.[0-9]{3}\.[0-9]{3}[-/][0-9]{2}
{%- endmacro %}

{% macro has_person_id(expression) -%}
    coalesce(
        {{ expression }}
        ~ '(^|[^0-9])({{ person_id_digits() }})([^0-9]|$)',
        false
    )
{%- endmacro %}

{% macro without_person_id(expression) -%}
    nullif(
        trim(
            regexp_replace(
                {{ expression }},
                '[\s/,;:-]*(?<![0-9])({{ person_id_digits() }})(?![0-9])[\s/,;:-]*',
                ' ',
                'g'
            )
        ),
        ''
    )
{%- endmacro %}

{% macro compact_date(expression) -%}
    case
        when
            {{ expression }}
            ~ '^(19|20)[0-9]{2}(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])$'
            then to_date({{ expression }}, 'YYYYMMDD')
    end
{%- endmacro %}

{% macro day_month_year(expression) -%}
    case
        when
            {{ expression }}
            ~ '^(0[1-9]|[12][0-9]|3[01])/(0[1-9]|1[0-2])/(19|20)[0-9]{2}$'
            then to_date({{ expression }}, 'DD/MM/YYYY')
    end
{%- endmacro %}

{% macro person_id_layers() -%}
    {{ return(['silver', 'gold']) }}
{%- endmacro %}

{% macro person_id_models() -%}
    {%- set models = {} -%}
    {%- if execute -%}
        {%- for node in (graph.nodes.values() if graph is defined else []) -%}
            {%- if node.resource_type == 'model'
                and node.fqn[1] in person_id_layers() -%}
                {%- do models.update({node.unique_id: node}) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}
    {{ return(models) }}
{%- endmacro %}

{% macro person_id_test_dependencies() -%}
    {%- if model is defined and model.depends_on is defined -%}
        {{ return(model.depends_on.nodes) }}
    {%- endif -%}
    {{ return([]) }}
{%- endmacro %}

{% macro person_id_covered_columns() -%}
    {%- set models = person_id_models() -%}
    {%- set covered = [] -%}
    {%- for node in models.values() -%}
        {%- for column in node.columns.values() -%}
            {%- if column.meta.get('person_id_exempt', '') | trim -%}
                {%- do covered.append(
                    node.schema ~ '.' ~ node.alias ~ '.' ~ column.name
                ) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endfor -%}
    {%- if execute -%}
        {%- for node in (graph.nodes.values() if graph is defined else []) -%}
            {%- if node.resource_type == 'test'
                and node.test_metadata
                and node.test_metadata.name == 'no_person_id'
                and node.attached_node in models -%}
                {%- set parent = models[node.attached_node] -%}
                {%- do covered.append(
                    parent.schema ~ '.' ~ parent.alias ~ '.' ~ node.column_name
                ) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}
    {{ return(covered) }}
{%- endmacro %}

{% macro quoted_list(values) -%}
    {%- set quoted = ["''"] -%}
    {%- for value in values -%}
        {%- do quoted.append("'" ~ value ~ "'") -%}
    {%- endfor -%}
    {{ quoted | join(', ') }}
{%- endmacro %}

{% macro uncovered_text_columns(columns_relation) -%}
    {%- set tables = [] -%}
    {%- for node in person_id_models().values() -%}
        {%- do tables.append(node.schema ~ '.' ~ node.alias) -%}
    {%- endfor -%}
    select
        columns.table_schema,
        columns.table_name,
        columns.column_name
    from {{ columns_relation }} as columns
    where
        columns.data_type in ('text', 'character varying', 'character')
        and concat_ws('.', columns.table_schema, columns.table_name)
        in ({{ quoted_list(tables) }})
        and concat_ws(
            '.', columns.table_schema, columns.table_name, columns.column_name
        )
        not in ({{ quoted_list(person_id_covered_columns()) }})
{%- endmacro %}
