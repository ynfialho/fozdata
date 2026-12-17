{#
    payload_text(field, relation) reads one scalar from a bronze payload as text.
    field is a key, an array index, or a list of keys and indexes for a nested path.
    Strings, booleans and JSON null match on every target. JSON numbers do not:
    DuckDB re-serializes them (1.50 becomes 1.5) and loses digits past a double,
    so use payload_number for numbers and never hash the raw text. Objects and arrays
    are not compared across targets. Integer parts are non-negative array indexes
    only: negative integers raise a compile error and numeric object keys are
    unsupported. An object with a duplicate key reads as the last value on
    Postgres (jsonb keeps the last) and as the first on DuckDB; nothing
    normalizes it.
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


{#
    payload_number(field, relation) reads one JSON number as a decimal from its
    original token, so no digit is lost to a double. Postgres returns numeric.
    DuckDB returns decimal(38,10): a value with more than ten decimals is rounded
    and one with more than 28 integer digits raises an error. A string, an
    array, an object or a boolean that is not a number raises on DuckDB, as the
    cast does on Postgres.
#}

{% macro payload_number(field, relation=none) -%}
    {%- for part in ([field] if field is string or field is integer else field) -%}
        {%- if part is integer and part < 0 -%}
            {%- do exceptions.raise_compiler_error(
                'payload_number: negative array index ' ~ part ~ ' is not supported'
            ) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if adapter is defined -%}
        {{ return(adapter.dispatch('payload_number')(field, relation)) }}
    {%- endif -%}
    {{ return(postgres__payload_number(field, relation)) }}
{%- endmacro %}

{% macro postgres__payload_number(field, relation=none) -%}
    ({{ postgres__payload_text(field, relation) }})::numeric
{%- endmacro %}

{% macro duckdb__payload_number(field, relation=none) -%}
    {%- set path = field if field is not string and field is iterable else [field] -%}
    {%- set ns = namespace(shape='"DECIMAL(38,10)"', access='') -%}
    {%- for key in path | reverse -%}
        {%- set ns.shape = '[' ~ ns.shape ~ ']' if key is integer
            else '{"' ~ key ~ '":' ~ ns.shape ~ '}' -%}
    {%- endfor -%}
    {%- for key in path -%}
        {%- set ns.access = ns.access ~ ('[' ~ (key + 1) ~ ']' if key is integer
            else "['" ~ key ~ "']") -%}
    {%- endfor -%}
    {%- set parsed -%}
        json_transform({{ payload_column(relation) }}::json, '{{ ns.shape | safe }}'){{ ns.access | safe }}
    {%- endset -%}
    {%- set text = duckdb__payload_text(field, relation) -%}
    case
        when {{ text }} in ('true', 'false')
            or ({{ parsed }} is null and {{ text }} is not null)
            then error('payload_number: not a number within decimal(38,10) at {{ path | join('.') }}')
        else {{ parsed }}
    end
{%- endmacro %}
