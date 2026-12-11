import json
import stat
import tempfile
from decimal import Decimal
from pathlib import Path

import duckdb

from cdebite.transform.local_finance import (
    FINANCE_QUERIES,
    _evaluate_quality,
    _quality_summary,
    _write_private_parquet,
)


ORDER_1 = "00000000-0000-0000-0000-000000000001"
ORDER_2 = "00000000-0000-0000-0000-000000000002"
RESTAURANT_ID = "00000000-0000-0000-0000-000000000010"
COURIER_ID = "00000000-0000-0000-0000-000000000020"


def _finance_connection(*, duplicate_contract=False):
    connection = duckdb.connect(":memory:")
    connection.execute("SET TimeZone='UTC'")
    connection.execute(
        """
        CREATE TEMP TABLE stg_orders (
            order_id VARCHAR,
            order_id_normalized VARCHAR,
            restaurant_id_normalized VARCHAR,
            courier_id_normalized VARCHAR,
            order_status_normalized VARCHAR,
            placed_at TIMESTAMPTZ,
            delivered_at TIMESTAMPTZ,
            subtotal_amount DECIMAL(10, 2),
            total_amount DECIMAL(10, 2),
            delivery_fee DECIMAL(10, 2),
            discount_amount DECIMAL(10, 2)
        )
        """
    )
    connection.execute(
        """
        INSERT INTO stg_orders VALUES
        (
            ?, ?, ?, ?, 'delivered',
            TIMESTAMPTZ '2026-10-20 12:00:00+00',
            TIMESTAMPTZ '2026-10-20 13:00:00+00',
            100.00, 105.00, 4.00, 5.00
        ),
        (
            ?, ?, ?, ?,
            'delivered',
            TIMESTAMPTZ '2026-10-21 12:00:00+00',
            TIMESTAMPTZ '2026-10-21 13:00:00+00',
            60.00, 60.00, 3.00, 0.00
        ),
        (
            ?, ?, ?, ?,
            'cancelled',
            TIMESTAMPTZ '2026-10-22 12:00:00+00',
            NULL,
            60.00, 60.00, 3.00, 0.00
        )
        """,
        [
            ORDER_1,
            ORDER_1,
            RESTAURANT_ID,
            COURIER_ID,
            ORDER_2,
            ORDER_2,
            RESTAURANT_ID,
            COURIER_ID,
            "00000000-0000-0000-0000-000000000003",
            "00000000-0000-0000-0000-000000000003",
            RESTAURANT_ID,
            COURIER_ID,
        ],
    )
    connection.execute(
        """
        CREATE TEMP TABLE stg_restaurant_contracts (
            contract_id VARCHAR,
            restaurant_id_normalized VARCHAR,
            commission_pct DOUBLE,
            effective_from_date DATE,
            effective_to_date DATE
        )
        """
    )
    connection.execute(
        """
        INSERT INTO stg_restaurant_contracts VALUES
        ('contract-1', ?, 20, DATE '2026-01-01', DATE '2026-12-31')
        """,
        [RESTAURANT_ID],
    )
    if duplicate_contract:
        connection.execute(
            """
            INSERT INTO stg_restaurant_contracts VALUES
            ('contract-2', ?, 25, DATE '2026-10-20', DATE '2026-10-20')
            """,
            [RESTAURANT_ID],
        )
    connection.execute(
        """
        CREATE TEMP TABLE stg_support_refunds (
            order_id_normalized VARCHAR,
            status_normalized VARCHAR,
            refund_amount_eur_assumed DECIMAL(18, 2)
        )
        """
    )
    connection.execute(
        """
        INSERT INTO stg_support_refunds VALUES
        (?, 'approved', 3.00),
        (?, 'pending', 7.00)
        """,
        [ORDER_1, ORDER_1],
    )
    connection.execute(
        """
        CREATE TEMP TABLE stg_courier_shifts (
            shift_id VARCHAR,
            courier_id_normalized VARCHAR,
            shift_start_utc TIMESTAMPTZ,
            shift_end_utc TIMESTAMPTZ,
            peak_bonus_per_order_eur_assumed DECIMAL(18, 2)
        )
        """
    )
    connection.execute(
        """
        INSERT INTO stg_courier_shifts VALUES
        (
            'shift-1',
            ?,
            TIMESTAMPTZ '2026-10-20 12:30:00+00',
            TIMESTAMPTZ '2026-10-20 13:30:00+00',
            2.00
        )
        """,
        [COURIER_ID],
    )
    connection.execute(
        """
        CREATE TEMP TABLE stg_payments (
            payment_id VARCHAR,
            payment_id_normalized VARCHAR,
            order_id VARCHAR,
            order_id_normalized VARCHAR,
            attempt_number INTEGER,
            payment_method_normalized VARCHAR,
            payment_status_normalized VARCHAR,
            amount DECIMAL(10, 2),
            currency_normalized VARCHAR,
            created_at TIMESTAMPTZ
        )
        """
    )
    connection.execute(
        """
        INSERT INTO stg_payments VALUES
        ('payment-1', 'payment-1', ?, ?, 1, 'card', 'failed', 105, 'EUR',
         TIMESTAMPTZ '2026-10-20 12:01:00+00'),
        ('payment-2', 'payment-2', ?, ?, 2, 'card', 'succeeded', 105, 'EUR',
         TIMESTAMPTZ '2026-10-20 12:02:00+00'),
        ('payment-3', 'payment-3', ?, ?, 1, 'card', 'succeeded', 60, 'EUR',
         TIMESTAMPTZ '2026-10-21 12:01:00+00'),
        ('payment-4', 'payment-4', ?, ?, 1, 'card', 'succeeded', 60, 'EUR',
         TIMESTAMPTZ '2026-10-22 12:01:00+00')
        """,
        [
            ORDER_1,
            ORDER_1,
            ORDER_1,
            ORDER_1,
            ORDER_2,
            ORDER_2,
            "00000000-0000-0000-0000-000000000003",
            "00000000-0000-0000-0000-000000000003",
        ],
    )
    for table, query in FINANCE_QUERIES.items():
        connection.execute(f"CREATE TEMP VIEW {table} AS {query}")
    return connection


def test_order_contribution_keeps_attempts_separate_and_refund_states_distinct():
    connection = _finance_connection()
    try:
        row = connection.execute(
            """
            SELECT
                contract_match_count,
                commission_revenue_eur_assumed,
                approved_refund_amount_eur_assumed,
                pending_refund_exposure_eur_assumed,
                matched_shift_count,
                matched_courier_bonus_eur_assumed,
                payment_attempt_count,
                successful_payment_attempt_count,
                failed_payment_attempt_count,
                contribution_before_courier_bonus_eur_assumed,
                contribution_after_matched_bonus_eur_assumed
            FROM fct_order_contribution
            WHERE order_id_normalized = ?
            """,
            [ORDER_1],
        ).fetchone()

        assert row == (
            1,
            Decimal("20.00"),
            Decimal("3.00"),
            Decimal("7.00"),
            1,
            Decimal("2.00"),
            2,
            1,
            1,
            Decimal("12.00"),
            Decimal("10.00"),
        )

        cancelled = connection.execute(
            """
            SELECT contribution_before_courier_bonus_eur_assumed
            FROM fct_order_contribution
            WHERE order_id_normalized = ?
            """,
            ["00000000-0000-0000-0000-000000000003"],
        ).fetchone()[0]
        assert cancelled is None

        attempts = connection.execute(
            "SELECT count(*) FROM fct_payment_attempts"
        ).fetchall()[0][0]
        assert attempts == 4
        assert "payment_amount_source_currency" not in {
            row[0] for row in connection.execute(
                "DESCRIBE fct_order_contribution"
            ).fetchall()
        }
    finally:
        connection.close()


def test_unmatched_shift_leaves_after_bonus_contribution_unknown():
    connection = _finance_connection()
    try:
        row = connection.execute(
            """
            SELECT
                matched_shift_count,
                contribution_before_courier_bonus_eur_assumed,
                contribution_after_matched_bonus_eur_assumed
            FROM fct_order_contribution
            WHERE order_id_normalized = ?
            """,
            [ORDER_2],
        ).fetchone()

        assert row == (0, Decimal("12.00"), None)
    finally:
        connection.close()


def test_multiple_effective_contracts_are_not_fanned_out_or_used():
    connection = _finance_connection(duplicate_contract=True)
    try:
        rows = connection.execute(
            """
            SELECT
                count(*),
                max(contract_match_count),
                max(commission_revenue_eur_assumed)
            FROM fct_order_contribution
            WHERE order_id_normalized = ?
            """,
            [ORDER_1],
        ).fetchone()

        assert rows == (1, 2, None)
        quality = _quality_summary(_evaluate_quality(connection))
        assert quality["error_count"] == 1
        contract_check = next(
            check
            for check in quality["checks"]
            if check["name"]
            == "fct_order_contribution.each_order_has_one_effective_contract"
        )
        assert contract_check["failure_count"] == 1
    finally:
        connection.close()


def test_finance_parquet_manifest_records_real_schema_and_private_permissions():
    connection = duckdb.connect(":memory:")
    try:
        connection.execute(
            "CREATE TABLE finance_output (order_id VARCHAR, amount DECIMAL(10, 2))"
        )
        connection.execute("INSERT INTO finance_output VALUES ('order-1', 12.50)")
        with tempfile.TemporaryDirectory() as temporary_directory:
            table_dir = Path(temporary_directory) / "finance_output"
            result = _write_private_parquet(
                connection,
                connection.sql("SELECT * FROM finance_output"),
                table_dir=table_dir,
                table_name="finance_output",
                lineage={},
                built_at="2026-12-11T00:00:00+00:00",
            )
            manifest = json.loads((table_dir / "manifest.json").read_text())

            assert result["column_count"] == 2
            assert manifest["column_count"] == 2
            assert [column["name"] for column in manifest["columns"]] == [
                "order_id",
                "amount",
            ]
            assert stat.S_IMODE((table_dir / "data.parquet").stat().st_mode) == 0o600
            assert stat.S_IMODE((table_dir / "manifest.json").stat().st_mode) == 0o600
            assert stat.S_IMODE(table_dir.stat().st_mode) == 0o700
    finally:
        connection.close()
