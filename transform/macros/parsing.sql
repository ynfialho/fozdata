{% macro cnpj(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('cnpj')(expression)) }}
    {%- endif -%}
    {{ return(postgres__cnpj(expression)) }}
{%- endmacro %}

{% macro postgres__cnpj(expression) -%}
    case
        when
            upper(regexp_replace({{ expression }}, '[^0-9A-Za-z]', '', 'g'))
            ~ '^[0-9A-Z]{12}[0-9]{2}$'
            then upper(regexp_replace({{ expression }}, '[^0-9A-Za-z]', '', 'g'))
    end
{%- endmacro %}

{% macro duckdb__cnpj(expression) -%}
    case
        when
            regexp_matches(
                upper(regexp_replace({{ expression }}, '[^0-9A-Za-z]', '', 'g')),
                '^[0-9A-Z]{12}[0-9]{2}$'
            )
            then upper(regexp_replace({{ expression }}, '[^0-9A-Za-z]', '', 'g'))
    end
{%- endmacro %}

{% macro local_timestamp(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('local_timestamp')(expression)) }}
    {%- endif -%}
    {{ return(postgres__local_timestamp(expression)) }}
{%- endmacro %}

{% macro timestamp_blank_pattern() -%}
    [ \t\n\r\f\v]
{%- endmacro %}

{% macro timestamp_zone_pattern() -%}
    [zZ]|[uU][tT][cC]|[gG][mM][tT]|[+-][0-9]{2}(:[0-9]{2}(:[0-9]{2})?|[0-9]{2})?
{%- endmacro %}

{% macro timestamp_glued_zone_pattern() -%}
    [zZ]|[uU][tT][cC]|[gG][mM][tT]|[+][0-9]{2}(:[0-9]{2}(:[0-9]{2})?|[0-9]{2})?
{%- endmacro %}

{% macro timestamp_naive_pattern() -%}
    ^[0-9]{4}-[0-9]{2}-[0-9]{2}([T ][0-9]{2}:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)?)?$
{%- endmacro %}

{% macro timestamp_time_zone_pattern() -%}
    {%- set blank = timestamp_blank_pattern() -%}
    {%- set zone = timestamp_zone_pattern() -%}
    ^([0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)?){{ blank }}*({{ zone }})$
{%- endmacro %}

{% macro timestamp_date_zone_pattern() -%}
    {%- set blank = timestamp_blank_pattern() -%}
    {%- set zone = timestamp_zone_pattern() -%}
    {%- set glued = timestamp_glued_zone_pattern() -%}
    ^([0-9]{4}-[0-9]{2}-[0-9]{2})({{ blank }}+({{ zone }})|({{ glued }}))$
{%- endmacro %}

{% macro timestamp_edge_blanks_pattern() -%}
    ^{{ timestamp_blank_pattern() }}+|{{ timestamp_blank_pattern() }}+$
{%- endmacro %}

{% macro postgres__local_timestamp(expression) -%}
    {%- set value -%}
        regexp_replace(({{ expression }}), '{{ timestamp_edge_blanks_pattern() }}', '', 'g')
    {%- endset -%}
    case
        when
            {{ value }} ~ '{{ timestamp_naive_pattern() }}'
            then
                ({{ value }})::timestamp
                at time zone {{ sql_string(var("source_timezone")) }}
        when
            {{ value }} ~ '{{ timestamp_time_zone_pattern() }}'
            or {{ value }} ~ '{{ timestamp_date_zone_pattern() }}'
            then ({{ value }})::timestamptz
        else ('invalid timestamp zone: ' || ({{ value }}))::timestamptz
    end
{%- endmacro %}

{% macro duckdb__local_timestamp(expression) -%}
    {%- set zone -%}
        regexp_replace(
            substr(clean_text, length(naive_text) + 1),
            '^{{ timestamp_blank_pattern() }}+',
            ''
        )
    {%- endset -%}
    {%- set digits -%}
        replace(substr({{ zone }}, 2), ':', '')
    {%- endset -%}
    {%- set hours -%}
        try_cast(substr({{ digits }}, 1, 2) as integer)
    {%- endset -%}
    {%- set minutes -%}
        coalesce(try_cast(nullif(substr({{ digits }}, 3, 2), '') as integer), 0)
    {%- endset -%}
    {%- set seconds -%}
        coalesce(try_cast(nullif(substr({{ digits }}, 5, 2), '') as integer), 0)
    {%- endset -%}
    {%- set total -%}
        ({{ hours }} * 3600 + {{ minutes }} * 60 + {{ seconds }})
    {%- endset -%}
    {%- set sign -%}
        (case when substr({{ zone }}, 1, 1) = '-' then -1 else 1 end)
    {%- endset -%}
    {%- set utc -%}
        [zZ]|[uU][tT][cC]|[gG][mM][tT]
    {%- endset -%}
    list_transform(
        [{{ expression }}],
        lambda raw_text: list_transform(
            [regexp_replace(raw_text, '{{ timestamp_edge_blanks_pattern() }}', '', 'g')],
            lambda clean_text: list_transform(
                [
                    regexp_replace(
                        regexp_replace(
                            clean_text,
                            '{{ timestamp_time_zone_pattern() }}',
                            '\1'
                        ),
                        '{{ timestamp_date_zone_pattern() }}',
                        '\1'
                    )
                ],
                lambda naive_text: case
                    when
                        regexp_full_match(
                            clean_text, '{{ timestamp_naive_pattern() }}'
                        )
                        then
                            clean_text::timestamp
                            at time zone {{ sql_string(var("source_timezone")) }}
                    when
                        naive_text <> clean_text
                        and regexp_full_match({{ zone }}, '{{ utc }}')
                        then naive_text::timestamp at time zone 'UTC'
                    when
                        naive_text <> clean_text
                        and regexp_full_match(
                            {{ zone }}, '{{ timestamp_zone_pattern() }}'
                        )
                        and {{ minutes }} < 60
                        and {{ seconds }} < 60
                        and {{ total }} < 57600
                        then
                            naive_text::timestamp at time zone 'UTC'
                            - to_seconds({{ sign }} * {{ total }})
                    else ('invalid timestamp zone: ' || clean_text)::timestamptz
                end
            )[1]
        )[1]
    )[1]
{%- endmacro %}

{% macro brazilian_number(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('brazilian_number')(expression)) }}
    {%- endif -%}
    {{ return(postgres__brazilian_number(expression)) }}
{%- endmacro %}

{% macro postgres__brazilian_number(expression) -%}
    (
        case
            when nullif(trim({{ expression }}), '') like '%,%'
                then replace(replace(trim({{ expression }}), '.', ''), ',', '.')
            else nullif(trim({{ expression }}), '')
        end
    )::numeric
{%- endmacro %}

{% macro duckdb__brazilian_number(expression) -%}
    (
        case
            when nullif(trim({{ expression }}), '') like '%,%'
                then replace(replace(trim({{ expression }}), '.', ''), ',', '.')
            else nullif(trim({{ expression }}), '')
        end
    )::decimal(38, 10)
{%- endmacro %}

{% macro compact_date(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('compact_date')(expression)) }}
    {%- endif -%}
    {{ return(postgres__compact_date(expression)) }}
{%- endmacro %}

{% macro postgres__compact_date(expression) -%}
    case
        when
            {{ expression }}
            ~ '^(19|20)[0-9]{2}(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])$'
            then to_date({{ expression }}, 'YYYYMMDD')
    end
{%- endmacro %}

{% macro duckdb__compact_date(expression) -%}
    case
        when
            regexp_matches(
                {{ expression }},
                '^(19|20)[0-9]{2}(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])$'
            )
            then strptime({{ expression }}, '%Y%m%d')::date
    end
{%- endmacro %}

{% macro day_month_year(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('day_month_year')(expression)) }}
    {%- endif -%}
    {{ return(postgres__day_month_year(expression)) }}
{%- endmacro %}

{% macro postgres__day_month_year(expression) -%}
    case
        when
            {{ expression }}
            ~ '^(0[1-9]|[12][0-9]|3[01])/(0[1-9]|1[0-2])/(19|20)[0-9]{2}$'
            then to_date({{ expression }}, 'DD/MM/YYYY')
    end
{%- endmacro %}

{% macro duckdb__day_month_year(expression) -%}
    case
        when
            regexp_matches(
                {{ expression }},
                '^(0[1-9]|[12][0-9]|3[01])/(0[1-9]|1[0-2])/(19|20)[0-9]{2}$'
            )
            then strptime({{ expression }}, '%d/%m/%Y')::date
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

{% macro person_id_selected_models() -%}
    {%- if selected_resources is defined -%}
        {{ return(selected_resources) }}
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
                and node.config.enabled
                and (node.config.severity | lower) == 'error'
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
    {%- set quoted = [sql_string('')] -%}
    {%- for value in values -%}
        {%- do quoted.append(sql_string(value)) -%}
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
        lower(columns.data_type) not in (
            'smallint', 'integer', 'bigint', 'numeric', 'real', 'double precision',
            'double', 'float', 'boolean', 'date', 'timestamp without time zone',
            'timestamp with time zone', 'uuid'
        )
        and lower(columns.data_type) not like 'decimal(%'
        and concat_ws('.', columns.table_schema, columns.table_name)
        in ({{ quoted_list(tables) }})
        and concat_ws(
            '.', columns.table_schema, columns.table_name, columns.column_name
        )
        not in ({{ quoted_list(person_id_covered_columns()) }})
{%- endmacro %}
