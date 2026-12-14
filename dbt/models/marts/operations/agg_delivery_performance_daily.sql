select
    order_date_lisbon,
    restaurant_city,
    restaurant_cuisine_type,
    count(*) as order_count,
    {{ cdebite_count_if("order_status_normalized = 'delivered'") }}
        as delivered_order_count,
    {{ cdebite_count_if("order_status_normalized = 'cancelled'") }}
        as cancelled_order_count,
    {{ cdebite_count_if("order_status_normalized = 'picked_up'") }}
        as picked_up_order_count,
    {{ cdebite_count_if("order_status_normalized = 'preparing'") }}
        as preparing_order_count,
    {{ cdebite_count_if("order_status_normalized = 'placed'") }}
        as placed_order_count,
    {{ cdebite_count_if("order_status_normalized not in (
            'delivered', 'cancelled', 'picked_up', 'preparing', 'placed'
        ) or order_status_normalized is null") }}
        as other_status_order_count,
    {{ cdebite_percentile_cont(
        'order_to_preparing_minutes',
        0.5,
        'order_to_preparing_minutes is not null'
    ) }} as median_order_to_preparing_minutes,
    {{ cdebite_percentile_cont(
        'order_to_preparing_minutes',
        0.9,
        'order_to_preparing_minutes is not null'
    ) }} as p90_order_to_preparing_minutes,
    {{ cdebite_percentile_cont(
        'order_to_delivery_minutes',
        0.5,
        "order_status_normalized = 'delivered'"
    ) }} as median_order_to_delivery_minutes,
    {{ cdebite_percentile_cont(
        'order_to_delivery_minutes',
        0.9,
        "order_status_normalized = 'delivered'"
    ) }} as p90_order_to_delivery_minutes,
    {{ cdebite_percentile_cont(
        'order_to_cancellation_minutes',
        0.5,
        "order_status_normalized = 'cancelled'"
    ) }} as median_order_to_cancellation_minutes,
    {{ cdebite_percentile_cont(
        'order_to_cancellation_minutes',
        0.9,
        "order_status_normalized = 'cancelled'"
    ) }} as p90_order_to_cancellation_minutes,
    {{ cdebite_percentile_cont(
        'preparing_to_pickup_minutes',
        0.5,
        'preparing_to_pickup_minutes is not null'
    ) }} as median_preparing_to_pickup_minutes,
    {{ cdebite_percentile_cont(
        'preparing_to_pickup_minutes',
        0.9,
        'preparing_to_pickup_minutes is not null'
    ) }} as p90_preparing_to_pickup_minutes,
    {{ cdebite_percentile_cont(
        'pickup_to_delivery_minutes',
        0.5,
        "order_status_normalized = 'delivered'"
    ) }} as median_pickup_to_delivery_minutes,
    {{ cdebite_percentile_cont(
        'pickup_to_delivery_minutes',
        0.9,
        "order_status_normalized = 'delivered'"
    ) }} as p90_pickup_to_delivery_minutes,
    {{ cdebite_count_if(
        "order_status_normalized = 'delivered'
            and gps_ping_rows_same_order_courier > 0"
    ) }} as delivered_orders_with_same_order_courier_gps
from {{ ref('fct_delivery_lifecycle') }}
group by order_date_lisbon, restaurant_city, restaurant_cuisine_type
