{% test no_person_id(model, column_name) %}
    select {{ column_name }}
    from {{ model }}
    where
        {{ column_name }}
        ~ '(^|[^0-9])([0-9]{11}|[0-9]{3}\.[0-9]{3}\.[0-9]{3}-[0-9]{2})([^0-9]|$)'
{% endtest %}
