{% test column_lte_column(model, column_name, other_column) %}
{# Fails when column_name > other_column (both non-null). #}
select {{ column_name }}, {{ other_column }}
from {{ model }}
where {{ column_name }} > {{ other_column }}
{% endtest %}
