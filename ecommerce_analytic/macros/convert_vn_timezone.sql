
{% macro convert_to_vietnam_time(column_name) %}

    DATE_ADD(
        {{ column_name }},
        INTERVAL 7 HOUR
    )

{% endmacro %}
