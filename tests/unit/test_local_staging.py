import duckdb

from cdebite.transform.local_staging import (
    TRANSFORM_QUERIES,
    _key_checks,
    _quality_summary,
)


def _create_view(connection, raw_table, stage_table):
    connection.execute(
        f"CREATE TEMP VIEW {stage_table} AS {TRANSFORM_QUERIES[stage_table]}"
    )


def test_support_staging_normalizes_prefixed_order_uuid_and_retains_source_value():
    connection = duckdb.connect(":memory:")
    try:
        connection.execute(
            """
            CREATE TEMP TABLE raw_support_refunds (
                ticket_id VARCHAR,
                order_id VARCHAR,
                reason VARCHAR,
                refund_amount DOUBLE,
                status VARCHAR,
                created_at VARCHAR
            )
            """
        )
        connection.execute(
            """
            INSERT INTO raw_support_refunds VALUES
            (
                'ticket-1',
                '#A0B1C2D3-E4F5-4678-9012-ABCDEF012345',
                'Late delivery',
                17.25,
                'APPROVED',
                '2026-10-31 13:15:00+00'
            )
            """
        )
        _create_view(connection, "raw_support_refunds", "stg_support_refunds")
        row = connection.execute(
            """
            SELECT order_id, order_id_normalized, status_normalized,
                   refund_amount_eur_assumed, created_at_utc
            FROM stg_support_refunds
            """
        ).fetchone()

        assert row[0] == "#A0B1C2D3-E4F5-4678-9012-ABCDEF012345"
        assert row[1] == "a0b1c2d3-e4f5-4678-9012-abcdef012345"
        assert row[2] == "approved"
        assert str(row[3]) == "17.25"
        assert row[4] is not None
    finally:
        connection.close()


def test_shift_staging_flags_ambiguous_local_end_without_guessing_utc():
    connection = duckdb.connect(":memory:")
    connection.execute("SET TimeZone='UTC'")
    try:
        connection.execute(
            """
            CREATE TEMP TABLE raw_courier_shifts (
                shift_id VARCHAR,
                courier_id VARCHAR,
                city VARCHAR,
                vehicle_type VARCHAR,
                shift_start_ts VARCHAR,
                shift_end_ts VARCHAR,
                base_hourly_rate BIGINT,
                peak_bonus_per_order DOUBLE
            )
            """
        )
        connection.execute(
            """
            INSERT INTO raw_courier_shifts VALUES
            (
                'shift-1',
                '00000000-0000-0000-0000-000000000001',
                'Lisbon',
                'bike',
                '2026-10-25 00:30:00',
                '2026-10-25 01:30:00',
                14,
                2.5
            )
            """
        )
        _create_view(connection, "raw_courier_shifts", "stg_courier_shifts")
        row = connection.execute(
            """
            SELECT shift_start_utc, shift_end_utc,
                   shift_start_ambiguous, shift_end_ambiguous,
                   shift_end_nonexistent
            FROM stg_courier_shifts
            """
        ).fetchone()

        assert row[0] is not None
        assert row[1] is None
        assert row[2] is False
        assert row[3] is True
        assert row[4] is False
    finally:
        connection.close()


def test_user_staging_excludes_direct_contact_fields():
    connection = duckdb.connect(":memory:")
    try:
        connection.execute(
            """
            CREATE TEMP TABLE raw_users (
                user_id VARCHAR,
                full_name VARCHAR,
                email VARCHAR,
                phone_number VARCHAR,
                city VARCHAR,
                signup_at TIMESTAMPTZ,
                account_status VARCHAR,
                updated_at TIMESTAMPTZ
            )
            """
        )
        _create_view(connection, "raw_users", "stg_users")
        columns = {
            row[0] for row in connection.execute("DESCRIBE stg_users").fetchall()
        }

        assert {"full_name", "email", "phone_number"}.isdisjoint(columns)
        assert {"user_id", "user_id_normalized", "city", "signup_at"} <= columns
    finally:
        connection.close()


def test_quality_summary_counts_only_nonzero_errors_and_warnings():
    summary = _quality_summary(
        [
            {
                "severity": "error",
                "failure_count": 1,
                "status": "fail",
            },
            {
                "severity": "warning",
                "failure_count": 3,
                "status": "warning",
            },
            {
                "severity": "warning",
                "failure_count": 0,
                "status": "pass",
            },
        ]
    )

    assert summary["check_count"] == 3
    assert summary["error_count"] == 1
    assert summary["warning_count"] == 1


def test_key_checks_allow_repeated_non_unique_telemetry_ids():
    connection = duckdb.connect(":memory:")
    try:
        connection.execute(
            """
            CREATE TEMP TABLE stg_driver_gps_pings (
                ping_id_normalized VARCHAR
            )
            """
        )
        connection.execute(
            """
            INSERT INTO stg_driver_gps_pings VALUES
                ('00000000-0000-0000-0000-000000000001'),
                ('00000000-0000-0000-0000-000000000001')
            """
        )
        checks = []
        _key_checks(
            connection,
            checks,
            table="stg_driver_gps_pings",
            key="ping_id",
            uuid_key=True,
            require_unique=False,
        )

        assert len(checks) == 1
        assert checks[0]["name"] == "stg_driver_gps_pings.ping_id_normalized_is_uuid"
        assert checks[0]["failure_count"] == 0
    finally:
        connection.close()


def test_key_checks_do_not_require_non_uuid_contract_identifiers_to_be_uuids():
    connection = duckdb.connect(":memory:")
    try:
        connection.execute(
            """
            CREATE TEMP TABLE stg_restaurant_contracts (
                contract_id_normalized VARCHAR
            )
            """
        )
        connection.execute(
            "INSERT INTO stg_restaurant_contracts VALUES ('contract-001')"
        )
        checks = []
        _key_checks(
            connection,
            checks,
            table="stg_restaurant_contracts",
            key="contract_id",
            uuid_key=False,
        )

        assert len(checks) == 1
        assert checks[0]["failure_count"] == 0
    finally:
        connection.close()
