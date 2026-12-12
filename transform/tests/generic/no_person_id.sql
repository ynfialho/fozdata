{% test no_person_id(model, column_name) %}
    select {{ column_name }}
    from {{ model }}
    where {{ has_person_id(column_name) }}
{% endtest %}
