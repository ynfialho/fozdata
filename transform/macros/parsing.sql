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
    [0-9]{11}|[0-9]{3}\.[0-9]{3}\.[0-9]{3}-[0-9]{2}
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
