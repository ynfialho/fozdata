{% test no_person_id(model, column_name, checksum=false) %}
    select {{ column_name }}
    from {{ model }}
    where
        {% if checksum -%}
            {{ has_valid_person_id(column_name) }}
        {%- else -%}
            {{ has_person_id(column_name) }}
        {%- endif %}
{% endtest %}
