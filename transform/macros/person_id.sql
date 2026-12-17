{% macro person_id_digits() -%}
    [0-9]{11}|[0-9]{9}-[0-9]{2}|[0-9]{3}\.[0-9]{3}\.[0-9]{3}[-/][0-9]{2}
{%- endmacro %}

{% macro has_person_id(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('has_person_id')(expression)) }}
    {%- endif -%}
    {{ return(default__has_person_id(expression)) }}
{%- endmacro %}

{% macro default__has_person_id(expression) -%}
    coalesce(
        {{ expression }}
        ~ '(^|[^0-9])({{ person_id_digits() }})([^0-9]|$)',
        false
    )
{%- endmacro %}

{% macro without_person_id(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('without_person_id')(expression)) }}
    {%- endif -%}
    {{ return(default__without_person_id(expression)) }}
{%- endmacro %}

{% macro default__without_person_id(expression) -%}
    case
        when {{ has_person_id(expression) }}
            then nullif(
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
        else {{ expression }}
    end
{%- endmacro %}

{% macro has_person_id_check_digits(digits) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('has_person_id_check_digits')(digits)) }}
    {%- endif -%}
    {{ return(default__has_person_id_check_digits(digits)) }}
{%- endmacro %}

{% macro default__has_person_id_check_digits(digits) -%}
    (
        {{ digits }} ~ '^[0-9]{11}$'
        and {{ digits }} !~ '^([0-9])\1{10}$'
        and (
            select sum(substr({{ digits }}, position, 1)::integer * (11 - position))
            * 10 % 11 % 10
            from generate_series(1, 9) as position
        ) = substr({{ digits }}, 10, 1)::integer
        and (
            select sum(substr({{ digits }}, position, 1)::integer * (12 - position))
            * 10 % 11 % 10
            from generate_series(1, 10) as position
        ) = substr({{ digits }}, 11, 1)::integer
    )
{%- endmacro %}

{% macro has_valid_person_id(expression) -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('has_valid_person_id')(expression)) }}
    {%- endif -%}
    {{ return(default__has_valid_person_id(expression)) }}
{%- endmacro %}

{% macro default__has_valid_person_id(expression) -%}
    coalesce(
        (
            select bool_or({{ has_person_id_check_digits('found.digits') }})
            from (
                select regexp_replace(found_match[1], '[^0-9]', '', 'g') as digits
                from regexp_matches(
                    {{ expression }},
                    '(?<![0-9])({{ person_id_digits() }})(?![0-9])',
                    'g'
                ) as found_match
            ) as found
        ),
        false
    )
{%- endmacro %}

{% macro without_valid_person_id(expression) -%}
    case
        when {{ has_valid_person_id(expression) }}
            then {{ without_person_id(expression) }}
        else {{ expression }}
    end
{%- endmacro %}

{% macro duckdb__person_id_marked(expression) -%}
    regexp_replace(
        {{ expression }}, '([0-9]+)', chr(57344) || '\1' || chr(57345), 'g'
    )
{%- endmacro %}

{% macro duckdb__person_id_unmarked(expression) -%}
    replace(replace({{ expression }}, chr(57344), ''), chr(57345), '')
{%- endmacro %}

{% macro duckdb__person_id_run(length) -%}
    \x{E000}[0-9]{{ '{' ~ length ~ '}' }}\x{E001}
{%- endmacro %}

{% macro duckdb__person_id_shapes() -%}
    {{ duckdb__person_id_run(11) -}}
    |{{ duckdb__person_id_run(9) }}-{{ duckdb__person_id_run(2) -}}
    |{{ duckdb__person_id_run(3) }}\.{{ duckdb__person_id_run(3) -}}
    \.{{ duckdb__person_id_run(3) }}[-/]{{ duckdb__person_id_run(2) }}
{%- endmacro %}

{% macro duckdb__person_id_separators() -%}
    [\t\n\v\f\r /,;:-]*
{%- endmacro %}

{% macro duckdb__has_person_id(expression) -%}
    coalesce(
        regexp_matches(
            {{ duckdb__person_id_marked(expression) }},
            '{{ duckdb__person_id_shapes() }}'
        ),
        false
    )
{%- endmacro %}

{% macro duckdb__without_person_id(expression) -%}
    case
        when {{ duckdb__has_person_id(expression) }}
            then nullif(
                trim(
                    {{ duckdb__person_id_unmarked(
                        "regexp_replace("
                        ~ duckdb__person_id_marked(expression)
                        ~ ", '" ~ duckdb__person_id_separators()
                        ~ "(?:" ~ duckdb__person_id_shapes() ~ ")"
                        ~ duckdb__person_id_separators() ~ "', ' ', 'g')"
                    ) }}
                ),
                ''
            )
        else {{ expression }}
    end
{%- endmacro %}

{% macro duckdb__person_id_check_digit(digits, length) -%}
    list_sum(
        list_transform(
            range(1, {{ length + 1 }}),
            lambda place: substr({{ digits }}, place, 1)::integer
            * ({{ length + 2 }} - place)
        )
    ) * 10 % 11 % 10 = substr({{ digits }}, {{ length + 1 }}, 1)::integer
{%- endmacro %}

{% macro duckdb__has_person_id_check_digits(digits) -%}
    (
        regexp_full_match({{ digits }}, '[0-9]{11}')
        and {{ digits }} <> repeat(substr({{ digits }}, 1, 1), 11)
        and {{ duckdb__person_id_check_digit(digits, 9) }}
        and {{ duckdb__person_id_check_digit(digits, 10) }}
    )
{%- endmacro %}

{% macro duckdb__has_valid_person_id(expression) -%}
    coalesce(
        list_bool_or(
            list_transform(
                list_transform(
                    regexp_extract_all(
                        {{ duckdb__person_id_marked(expression) }},
                        '{{ duckdb__person_id_shapes() }}'
                    ),
                    lambda found: regexp_replace(found, '[^0-9]', '', 'g')
                ),
                lambda digits: {{ has_person_id_check_digits('digits') }}
            )
        ),
        false
    )
{%- endmacro %}
