from pathlib import Path
from types import SimpleNamespace

from jinja2 import Environment


MACRO_PATH = (
    Path(__file__).resolve().parents[2] / "dbt" / "macros" / "sql_compatibility.sql"
)


def _render_macro(macro_call, *, adapter_type):
    macros = MACRO_PATH.read_text(encoding="utf-8")
    template = Environment().from_string(f"{macros}\n{macro_call}")
    return template.render(target=SimpleNamespace(type=adapter_type)).strip()


def test_redshift_compatibility_macros_render_redshift_sql():
    count_sql = _render_macro(
        "{{ cdebite_count_if(\"status = 'delivered'\") }}",
        adapter_type="redshift",
    )
    date_sql = _render_macro(
        "{{ cdebite_local_date('orders.placed_at') }}",
        adapter_type="redshift",
    )
    null_safe_sql = _render_macro(
        "{{ cdebite_null_safe_equals('left_code', 'right_code') }}",
        adapter_type="redshift",
    )
    percentile_sql = _render_macro(
        "{{ cdebite_percentile_cont('duration', 0.9, 'status = 1') }}",
        adapter_type="redshift",
    )

    assert "sum(case when status = 'delivered' then 1 else 0 end)" in count_sql
    assert " ".join(date_sql.split()) == (
        "convert_timezone( 'UTC', 'Europe/Lisbon', orders.placed_at )::date"
    )
    assert "left_code = right_code" in null_safe_sql
    assert "left_code is null" in null_safe_sql
    assert "percentile_cont(0.9) within group" in percentile_sql
    assert "order by case when status = 1 then duration end" in percentile_sql


def test_duckdb_compatibility_macros_keep_local_sql():
    count_sql = _render_macro(
        "{{ cdebite_count_if('status = 1') }}",
        adapter_type="duckdb",
    )
    date_sql = _render_macro(
        "{{ cdebite_local_date('orders.placed_at') }}",
        adapter_type="duckdb",
    )

    assert count_sql == "count(*) filter (where status = 1)"
    assert date_sql == "timezone('Europe/Lisbon', orders.placed_at)::date"
