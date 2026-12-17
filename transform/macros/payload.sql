{#
    payload_text(field, relation) reads one scalar from a bronze payload as text.
    field is a key, an array index, or a list of keys and indexes for a nested path.
    Strings, booleans and JSON null match on every target. JSON numbers do not:
    DuckDB re-serializes them (1.50 becomes 1.5) and loses digits past a double,
    so cast numbers in the model and never hash the raw text. Objects and arrays
    are not compared across targets. Integer parts are non-negative array indexes
    only: negative integers raise a compile error and numeric object keys are
    unsupported.
#}

{% macro payload_column(relation) -%}
    {{ relation ~ '.payload' if relation else 'payload' }}
{%- endmacro %}

{% macro payload_text(field, relation=none) -%}
    {%- for part in ([field] if field is string or field is integer else field) -%}
        {%- if part is integer and part < 0 -%}
            {%- do exceptions.raise_compiler_error(
                'payload_text: negative array index ' ~ part ~ ' is not supported'
            ) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('payload_text')(field, relation)) }}
    {%- endif -%}
    {{ return(postgres__payload_text(field, relation)) }}
{%- endmacro %}

{% macro postgres__payload_text(field, relation=none) -%}
    {%- if field is string -%}
        (({{ payload_column(relation) }})::jsonb ->> '{{ field }}')
    {%- elif field is integer -%}
        (({{ payload_column(relation) }})::jsonb ->> {{ field }})
    {%- else -%}
        (({{ payload_column(relation) }})::jsonb #>> '{ {{- field | join(',') -}} }')
    {%- endif -%}
{%- endmacro %}

{% macro duckdb__payload_text(field, relation=none) -%}
    {%- set path = field if field is not string and field is iterable else [field] -%}
    json_extract_string(
        {{ payload_column(relation) }},
        '${% for key in path %}{% if key is integer %}[{{ key }}]{% else %}."{{ key }}"{% endif %}{% endfor %}'
    )
{%- endmacro %}
