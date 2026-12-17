{% macro payload_column(relation) -%}
    {{ relation ~ '.payload' if relation else 'payload' }}
{%- endmacro %}

{% macro payload_text(field, relation=none) -%}
    {{ adapter.dispatch('payload_text')(field, relation) }}
{%- endmacro %}

{% macro postgres__payload_text(field, relation=none) -%}
    {%- if field is string -%}
        (({{ payload_column(relation) }})::jsonb ->> '{{ field }}')
    {%- else -%}
        (({{ payload_column(relation) }})::jsonb #>> '{ {{- field | join(',') -}} }')
    {%- endif -%}
{%- endmacro %}

{% macro duckdb__payload_text(field, relation=none) -%}
    {%- set path = [field] if field is string else field -%}
    json_extract_string(
        {{ payload_column(relation) }},
        '${% for key in path %}."{{ key }}"{% endfor %}'
    )
{%- endmacro %}
