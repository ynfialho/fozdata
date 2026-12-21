{% macro sql_string(value) -%}
    {%- if value is none -%}
        {%- do exceptions.raise_compiler_error('sql_string needs a value, got none') -%}
    {%- endif -%}
    {{ return("'" ~ (value | string | replace("'", "''")) ~ "'") }}
{%- endmacro %}
