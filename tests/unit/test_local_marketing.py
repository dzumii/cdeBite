from datetime import date

import duckdb

from cdebite.transform.local_marketing import (
    MARKETING_QUERIES,
    _coverage_summary,
    _evaluate_quality,
    _quality_summary,
)


ORDER_1 = "00000000-0000-0000-0000-000000000001"
ORDER_2 = "00000000-0000-0000-0000-000000000002"
RESTAURANT_ID = "00000000-0000-0000-0000-000000000010"


def _marketing_connection():
    connection = duckdb.connect(":memory:")
    connection.execute("SET TimeZone='UTC'")
    connection.execute(
        """
        CREATE TEMP TABLE stg_app_events (
            event_id_normalized VARCHAR,
            session_id_normalized VARCHAR,
            user_id_normalized VARCHAR,
            event_name_normalized VARCHAR,
            event_timestamp TIMESTAMPTZ,
            order_id_normalized VARCHAR,
            restaurant_id_normalized VARCHAR,
            promo_code_normalized VARCHAR
        )
        """
    )
    events = [
        ("e1", "s1", "u1", "app_opened", "2026-10-20 12:00:00+00", None, None, None),
        ("e2", "s1", "u1", "restaurant_viewed", "2026-10-20 12:01:00+00", None, RESTAURANT_ID, None),
        ("e3", "s1", "u1", "item_added", "2026-10-20 12:02:00+00", None, RESTAURANT_ID, None),
        ("e4", "s1", "u1", "checkout_started", "2026-10-20 12:03:00+00", None, RESTAURANT_ID, "SAVE10"),
        ("e5", "s1", "u1", "order_placed", "2026-10-20 12:04:00+00", ORDER_1, RESTAURANT_ID, "SAVE10"),
        ("e6", "s2", "u2", "restaurant_viewed", "2026-10-21 10:00:00+00", None, RESTAURANT_ID, None),
        ("e7", "s2", "u2", "item_added", "2026-10-21 10:01:00+00", None, RESTAURANT_ID, None),
        ("e8", "s2", "u2", "order_placed", "2026-10-21 10:02:00+00", ORDER_2, RESTAURANT_ID, None),
        ("e9", "s3", "u3", "app_opened", "2026-10-20 14:00:00+00", None, None, None),
        ("e10", "s3", "u3", "restaurant_viewed", "2026-10-20 14:01:00+00", None, RESTAURANT_ID, None),
    ]
    connection.executemany(
        """
        INSERT INTO stg_app_events VALUES (
            ?, ?, ?, ?, ?::TIMESTAMPTZ, ?, ?, ?
        )
        """,
        events,
    )
    connection.execute(
        """
        CREATE TEMP TABLE stg_orders (
            order_id_normalized VARCHAR,
            user_id_normalized VARCHAR,
            restaurant_id_normalized VARCHAR,
            promo_code_normalized VARCHAR,
            placed_at TIMESTAMPTZ
        )
        """
    )
    connection.execute(
        """
        INSERT INTO stg_orders VALUES
        (?, 'u1', ?, 'SAVE10', TIMESTAMPTZ '2026-10-20 12:04:00+00'),
        (?, 'u2', ?, NULL, TIMESTAMPTZ '2026-10-21 10:02:00+00')
        """,
        [ORDER_1, RESTAURANT_ID, ORDER_2, RESTAURANT_ID],
    )
    connection.execute(
        """
        CREATE TEMP TABLE stg_marketing_campaigns (
            campaign_promo_id VARCHAR,
            promo_code_normalized VARCHAR,
            campaign_name VARCHAR
        )
        """
    )
    connection.execute(
        "INSERT INTO stg_marketing_campaigns VALUES ('campaign-1', 'SAVE10', 'Test campaign')"
    )
    for table_name, query in MARKETING_QUERIES.items():
        connection.execute(f"CREATE TEMP VIEW {table_name} AS {query}")
    return connection


def test_stage_coverage_uses_order_sessions_and_does_not_call_them_conversion():
    connection = _marketing_connection()
    try:
        rows = connection.execute(
            """
            SELECT
                order_placed_date_lisbon,
                ordered_session_count,
                sessions_with_app_opened,
                sessions_with_restaurant_viewed,
                sessions_with_item_added,
                sessions_with_checkout_started,
                sessions_with_order_placed,
                sessions_with_all_observed_stages,
                sessions_with_all_stages_in_order
            FROM agg_marketing_session_stage_coverage_daily
            ORDER BY order_placed_date_lisbon
            """
        ).fetchall()
        coverage = _coverage_summary(connection)

        assert rows == [
            (date(2026, 10, 20), 1, 1, 1, 1, 1, 1, 1, 1),
            (date(2026, 10, 21), 1, 0, 1, 1, 0, 1, 0, 0),
        ]
        assert coverage["source_session_count"] == 3
        assert coverage["ordered_session_count"] == 2
        assert coverage["source_sessions_without_order_placed"] == 1
        assert coverage["sessions_with_all_stages_in_order"] == 1
    finally:
        connection.close()


def test_descriptive_promo_usage_links_code_to_campaign_and_order():
    connection = _marketing_connection()
    try:
        row = connection.execute(
            """
            SELECT
                order_placed_event_count,
                order_session_count,
                linked_order_count,
                event_code_matches_order_source_count,
                sessions_with_checkout_event,
                checkout_code_matches_order_source_count,
                events_linked_to_campaign_code
            FROM agg_marketing_promo_code_usage_daily
            WHERE promo_code_normalized = 'SAVE10'
            """
        ).fetchone()
        quality = _quality_summary(_evaluate_quality(connection))

        assert row == (1, 1, 1, 1, 1, 1, 1)
        assert quality["error_count"] == 0
        assert quality["warning_count"] == 1
    finally:
        connection.close()


def test_unrecognized_promo_code_is_retained_and_warned_not_dropped():
    connection = _marketing_connection()
    try:
        connection.execute(
            """
            UPDATE stg_app_events
            SET promo_code_normalized = 'FUTURE'
            WHERE order_id_normalized = ?
            """,
            [ORDER_2],
        )
        connection.execute(
            """
            UPDATE stg_orders
            SET promo_code_normalized = 'FUTURE'
            WHERE order_id_normalized = ?
            """,
            [ORDER_2],
        )
        quality = _quality_summary(_evaluate_quality(connection))
        unknown_code = next(
            check for check in quality["checks"]
            if check["name"] == "order_promo_codes_resolve_to_campaigns"
        )
        row = connection.execute(
            """
            SELECT linked_order_count, events_linked_to_campaign_code
            FROM agg_marketing_promo_code_usage_daily
            WHERE promo_code_normalized = 'FUTURE'
            """
        ).fetchone()

        assert unknown_code["severity"] == "warning"
        assert unknown_code["failure_count"] == 1
        assert row == (1, 0)
        assert quality["error_count"] == 0
    finally:
        connection.close()


def test_incomplete_or_out_of_order_event_paths_are_warning_only():
    connection = _marketing_connection()
    try:
        connection.execute(
            """
            UPDATE stg_app_events
            SET event_timestamp = TIMESTAMPTZ '2026-10-20 12:03:30+00'
            WHERE event_id_normalized = 'e3'
            """
        )
        quality = _quality_summary(_evaluate_quality(connection))
        path_check = next(
            check for check in quality["checks"]
            if check["name"] == "ordered_sessions.have_complete_observed_sequence"
        )

        assert path_check["failure_count"] == 2
        assert path_check["severity"] == "warning"
        assert quality["error_count"] == 0
    finally:
        connection.close()
