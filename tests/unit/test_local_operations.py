import duckdb

from cdebite.transform.local_operations import (
    OPERATIONS_QUERIES,
    _evaluate_quality,
    _quality_summary,
)


ORDER_1 = "00000000-0000-0000-0000-000000000001"
ORDER_2 = "00000000-0000-0000-0000-000000000002"
ORDER_3 = "00000000-0000-0000-0000-000000000003"
ORDER_4 = "00000000-0000-0000-0000-000000000004"
RESTAURANT_ID = "00000000-0000-0000-0000-000000000010"
COURIER_ID = "00000000-0000-0000-0000-000000000020"


def _operations_connection(*, duplicate_restaurant=False):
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
            preparing_at TIMESTAMPTZ,
            picked_up_at TIMESTAMPTZ,
            delivered_at TIMESTAMPTZ,
            cancelled_at TIMESTAMPTZ
        )
        """
    )
    connection.execute(
        """
        INSERT INTO stg_orders VALUES
        (
            ?, ?, ?, ?, 'delivered',
            TIMESTAMPTZ '2026-10-20 10:00:00+00',
            TIMESTAMPTZ '2026-10-20 10:05:00+00',
            TIMESTAMPTZ '2026-10-20 10:20:00+00',
            TIMESTAMPTZ '2026-10-20 10:45:00+00',
            NULL
        ),
        (
            ?, ?, ?, ?, 'delivered',
            TIMESTAMPTZ '2026-10-21 10:00:00+00',
            TIMESTAMPTZ '2026-10-21 10:10:00+00',
            TIMESTAMPTZ '2026-10-21 10:40:00+00',
            TIMESTAMPTZ '2026-10-21 11:10:00+00',
            NULL
        ),
        (
            ?, ?, ?, ?, 'cancelled',
            TIMESTAMPTZ '2026-10-20 09:00:00+00',
            TIMESTAMPTZ '2026-10-20 09:10:00+00',
            NULL, NULL,
            TIMESTAMPTZ '2026-10-20 09:20:00+00'
        ),
        (
            ?, ?, ?, ?, 'preparing',
            TIMESTAMPTZ '2026-10-20 08:00:00+00',
            TIMESTAMPTZ '2026-10-20 08:07:00+00',
            NULL, NULL, NULL
        )
        """,
        [
            ORDER_1, ORDER_1, RESTAURANT_ID, COURIER_ID,
            ORDER_2, ORDER_2, RESTAURANT_ID, COURIER_ID,
            ORDER_3, ORDER_3, RESTAURANT_ID, COURIER_ID,
            ORDER_4, ORDER_4, RESTAURANT_ID, COURIER_ID,
        ],
    )
    connection.execute(
        """
        CREATE TEMP TABLE stg_restaurants (
            restaurant_id_normalized VARCHAR,
            city VARCHAR,
            cuisine_type VARCHAR
        )
        """
    )
    connection.execute(
        "INSERT INTO stg_restaurants VALUES (?, 'Lisbon', 'Portuguese')",
        [RESTAURANT_ID],
    )
    if duplicate_restaurant:
        connection.execute(
            "INSERT INTO stg_restaurants VALUES (?, 'Lisbon', 'Portuguese')",
            [RESTAURANT_ID],
        )
    connection.execute(
        """
        CREATE TEMP TABLE stg_driver_gps_pings (
            ping_id_normalized VARCHAR,
            order_id_normalized VARCHAR,
            courier_id_normalized VARCHAR,
            ping_timestamp TIMESTAMPTZ
        )
        """
    )
    connection.execute(
        """
        INSERT INTO stg_driver_gps_pings VALUES
        (
            'ping-1', ?, ?,
            TIMESTAMPTZ '2026-10-20 10:45:00+00'
        ),
        (
            'ping-1', ?, ?,
            TIMESTAMPTZ '2026-10-20 10:45:00+00'
        ),
        (
            'ping-2', ?, ?,
            TIMESTAMPTZ '2026-10-20 10:35:00+00'
        )
        """,
        [ORDER_1, COURIER_ID, ORDER_1, COURIER_ID, ORDER_1, COURIER_ID],
    )
    for table_name, query in OPERATIONS_QUERIES.items():
        connection.execute(f"CREATE TEMP VIEW {table_name} AS {query}")
    return connection


def test_delivery_fact_preserves_order_grain_and_reports_lifecycle_intervals():
    connection = _operations_connection()
    try:
        rows = connection.execute(
            "SELECT count(*) FROM fct_delivery_lifecycle"
        ).fetchall()[0][0]
        assert rows == 4

        delivered = connection.execute(
            """
            SELECT
                restaurant_city,
                restaurant_cuisine_type,
                order_to_preparing_minutes,
                preparing_to_pickup_minutes,
                pickup_to_delivery_minutes,
                order_to_delivery_minutes,
                gps_ping_rows_same_order_courier,
                gps_distinct_ping_ids_same_order_courier,
                gps_ping_rows_during_pickup_to_delivery,
                gps_distinct_ping_ids_during_pickup_to_delivery,
                nearest_gps_ping_to_delivery_seconds
            FROM fct_delivery_lifecycle
            WHERE order_id_normalized = ?
            """,
            [ORDER_1],
        ).fetchone()

        assert delivered == (
            "Lisbon",
            "Portuguese",
            5.0,
            15.0,
            25.0,
            45.0,
            3,
            2,
            3,
            2,
            0,
        )
    finally:
        connection.close()


def test_daily_aggregate_counts_cancellations_and_reports_duration_percentiles():
    connection = _operations_connection()
    try:
        day = connection.execute(
            """
            SELECT
                order_count,
                delivered_order_count,
                cancelled_order_count,
                preparing_order_count,
                median_order_to_delivery_minutes,
                p90_order_to_delivery_minutes,
                median_preparing_to_pickup_minutes,
                p90_pickup_to_delivery_minutes
            FROM agg_delivery_performance_daily
            WHERE order_date_lisbon = DATE '2026-10-20'
            """
        ).fetchone()

        assert day == (3, 1, 1, 1, 45.0, 45.0, 15.0, 25.0)
        quality = _quality_summary(_evaluate_quality(connection))
        assert quality["error_count"] == 0
        assert quality["warning_count"] == 1
    finally:
        connection.close()


def test_invalid_timestamp_ordering_is_reported_as_quality_error():
    connection = _operations_connection()
    try:
        connection.execute(
            """
            UPDATE stg_orders
            SET delivered_at = TIMESTAMPTZ '2026-10-20 10:10:00+00'
            WHERE order_id_normalized = ?
            """,
            [ORDER_1],
        )
        quality = _quality_summary(_evaluate_quality(connection))
        check = next(
            check
            for check in quality["checks"]
            if check["name"]
            == "fct_delivery_lifecycle.lifecycle_timestamps_are_ordered"
        )

        assert check["failure_count"] == 1
        assert quality["error_count"] == 1
    finally:
        connection.close()


def test_duplicate_restaurant_join_is_detected_before_mart_is_accepted():
    connection = _operations_connection(duplicate_restaurant=True)
    try:
        quality = _quality_summary(_evaluate_quality(connection))
        names = {
            check["name"]: check["failure_count"]
            for check in quality["checks"]
        }

        assert names["fct_delivery_lifecycle.restaurant_dimensions_are_unique"] == 1
        assert names["fct_delivery_lifecycle.row_count_matches_orders"] == 4
        assert quality["error_count"] == 3
    finally:
        connection.close()


def test_new_source_status_is_reported_without_breaking_daily_reconciliation():
    connection = _operations_connection()
    try:
        connection.execute(
            """
            UPDATE stg_orders
            SET order_status_normalized = 'awaiting_acceptance'
            WHERE order_id_normalized = ?
            """,
            [ORDER_4],
        )
        quality = _quality_summary(_evaluate_quality(connection))
        unknown_status = next(
            check
            for check in quality["checks"]
            if check["name"] == "fct_delivery_lifecycle.order_status_is_classified"
        )
        other_status_count = connection.execute(
            """
            SELECT other_status_order_count
            FROM agg_delivery_performance_daily
            WHERE order_date_lisbon = DATE '2026-10-20'
            """
        ).fetchone()[0]

        assert unknown_status["severity"] == "warning"
        assert unknown_status["failure_count"] == 1
        assert other_status_count == 1
        assert quality["error_count"] == 0
    finally:
        connection.close()
