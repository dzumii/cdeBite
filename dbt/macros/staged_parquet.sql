{% macro staged_parquet(table_name) -%}
    {% if target.type == 'redshift' %}
        {{ source('warehouse_staging', table_name) }}
    {% elif target.type == 'duckdb' %}
        {% set default_staging_dir = env_var('HOME') ~ '/.local/share/cdebite/staged' %}
        {% set staging_dir = env_var('CDEBITE_STAGING_DIR', default_staging_dir) %}
        read_parquet(
            '{{ staging_dir }}/{{ table_name }}/data.parquet',
            hive_partitioning = false
        )
    {% else %}
        {{ exceptions.raise_compiler_error(
            'staged_parquet does not support adapter ' ~ target.type
        ) }}
    {% endif %}
{%- endmacro %}
