{% macro cdebite_local_date(timestamp_expression) -%}
    {% if target.type == 'redshift' %}
        convert_timezone(
            'UTC',
            'Europe/Lisbon',
            {{ timestamp_expression }}
        )::date
    {% else %}
        timezone('Europe/Lisbon', {{ timestamp_expression }})::date
    {% endif %}
{%- endmacro %}

{% macro cdebite_date_diff(unit, start_expression, end_expression) -%}
    {% if target.type == 'redshift' %}
        datediff(
            {{ unit }},
            {{ start_expression }},
            {{ end_expression }}
        )
    {% else %}
        date_diff(
            '{{ unit }}',
            {{ start_expression }},
            {{ end_expression }}
        )
    {% endif %}
{%- endmacro %}

{% macro cdebite_count_if(condition) -%}
    {% if target.type == 'redshift' %}
        sum(case when {{ condition }} then 1 else 0 end)
    {% else %}
        count(*) filter (where {{ condition }})
    {% endif %}
{%- endmacro %}

{% macro cdebite_null_safe_equals(left_expression, right_expression) -%}
    {% if target.type == 'redshift' %}
        (
            {{ left_expression }} = {{ right_expression }}
            or (
                {{ left_expression }} is null
                and {{ right_expression }} is null
            )
        )
    {% else %}
        {{ left_expression }} is not distinct from {{ right_expression }}
    {% endif %}
{%- endmacro %}

{% macro cdebite_percentile_cont(expression, percentile, condition='true') -%}
    {% if target.type == 'redshift' %}
        percentile_cont({{ percentile }}) within group (
            order by case when {{ condition }} then {{ expression }} end
        )
    {% else %}
        quantile_cont({{ expression }}, {{ percentile }})
            filter (where {{ condition }})
    {% endif %}
{%- endmacro %}
