{% macro staged_parquet(table_name) -%}
    {% set default_staging_dir = env_var('HOME') ~ '/.local/share/cdebite/staged' %}
    {% set staging_dir = env_var('CDEBITE_STAGING_DIR', default_staging_dir) %}
    read_parquet(
        '{{ staging_dir }}/{{ table_name }}/data.parquet',
        hive_partitioning = false
    )
{%- endmacro %}
