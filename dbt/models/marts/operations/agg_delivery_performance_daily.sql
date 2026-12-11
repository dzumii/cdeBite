select
    order_date_lisbon,
    restaurant_city,
    restaurant_cuisine_type,
    count(*) as order_count,
    count(*) filter (where order_status_normalized = 'delivered')
        as delivered_order_count,
    count(*) filter (where order_status_normalized = 'cancelled')
        as cancelled_order_count,
    count(*) filter (where order_status_normalized = 'picked_up')
        as picked_up_order_count,
    count(*) filter (where order_status_normalized = 'preparing')
        as preparing_order_count,
    count(*) filter (where order_status_normalized = 'placed')
        as placed_order_count,
    count(*) filter (
        where order_status_normalized not in (
            'delivered', 'cancelled', 'picked_up', 'preparing', 'placed'
        ) or order_status_normalized is null
    ) as other_status_order_count,
    median(order_to_preparing_minutes)
        filter (where order_to_preparing_minutes is not null)
        as median_order_to_preparing_minutes,
    quantile_cont(order_to_preparing_minutes, 0.9)
        filter (where order_to_preparing_minutes is not null)
        as p90_order_to_preparing_minutes,
    median(order_to_delivery_minutes)
        filter (where order_status_normalized = 'delivered')
        as median_order_to_delivery_minutes,
    quantile_cont(order_to_delivery_minutes, 0.9)
        filter (where order_status_normalized = 'delivered')
        as p90_order_to_delivery_minutes,
    median(order_to_cancellation_minutes)
        filter (where order_status_normalized = 'cancelled')
        as median_order_to_cancellation_minutes,
    quantile_cont(order_to_cancellation_minutes, 0.9)
        filter (where order_status_normalized = 'cancelled')
        as p90_order_to_cancellation_minutes,
    median(preparing_to_pickup_minutes)
        filter (where preparing_to_pickup_minutes is not null)
        as median_preparing_to_pickup_minutes,
    quantile_cont(preparing_to_pickup_minutes, 0.9)
        filter (where preparing_to_pickup_minutes is not null)
        as p90_preparing_to_pickup_minutes,
    median(pickup_to_delivery_minutes)
        filter (where order_status_normalized = 'delivered')
        as median_pickup_to_delivery_minutes,
    quantile_cont(pickup_to_delivery_minutes, 0.9)
        filter (where order_status_normalized = 'delivered')
        as p90_pickup_to_delivery_minutes,
    count(*) filter (
        where order_status_normalized = 'delivered'
          and gps_ping_rows_same_order_courier > 0
    ) as delivered_orders_with_same_order_courier_gps
from {{ ref('fct_delivery_lifecycle') }}
group by order_date_lisbon, restaurant_city, restaurant_cuisine_type
