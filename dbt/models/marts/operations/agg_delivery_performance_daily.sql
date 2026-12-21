with delivery_lifecycle as (
    select * from {{ ref('fct_delivery_lifecycle') }}
),
daily_counts as (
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
        {{ cdebite_count_if(
            "order_status_normalized = 'delivered'
                and gps_ping_rows_same_order_courier > 0"
        ) }} as delivered_orders_with_same_order_courier_gps
    from delivery_lifecycle
    group by order_date_lisbon, restaurant_city, restaurant_cuisine_type
),
order_to_preparing_percentiles as (
    select
        order_date_lisbon,
        restaurant_city,
        restaurant_cuisine_type,
        {{ cdebite_percentile_cont(
            'order_to_preparing_minutes', 0.5,
            'order_to_preparing_minutes is not null'
        ) }} as median_order_to_preparing_minutes,
        {{ cdebite_percentile_cont(
            'order_to_preparing_minutes', 0.9,
            'order_to_preparing_minutes is not null'
        ) }} as p90_order_to_preparing_minutes
    from delivery_lifecycle
    group by order_date_lisbon, restaurant_city, restaurant_cuisine_type
),
order_to_delivery_percentiles as (
    select
        order_date_lisbon,
        restaurant_city,
        restaurant_cuisine_type,
        {{ cdebite_percentile_cont(
            'order_to_delivery_minutes', 0.5,
            "order_status_normalized = 'delivered'"
        ) }} as median_order_to_delivery_minutes,
        {{ cdebite_percentile_cont(
            'order_to_delivery_minutes', 0.9,
            "order_status_normalized = 'delivered'"
        ) }} as p90_order_to_delivery_minutes
    from delivery_lifecycle
    group by order_date_lisbon, restaurant_city, restaurant_cuisine_type
),
order_to_cancellation_percentiles as (
    select
        order_date_lisbon,
        restaurant_city,
        restaurant_cuisine_type,
        {{ cdebite_percentile_cont(
            'order_to_cancellation_minutes', 0.5,
            "order_status_normalized = 'cancelled'"
        ) }} as median_order_to_cancellation_minutes,
        {{ cdebite_percentile_cont(
            'order_to_cancellation_minutes', 0.9,
            "order_status_normalized = 'cancelled'"
        ) }} as p90_order_to_cancellation_minutes
    from delivery_lifecycle
    group by order_date_lisbon, restaurant_city, restaurant_cuisine_type
),
preparing_to_pickup_percentiles as (
    select
        order_date_lisbon,
        restaurant_city,
        restaurant_cuisine_type,
        {{ cdebite_percentile_cont(
            'preparing_to_pickup_minutes', 0.5,
            'preparing_to_pickup_minutes is not null'
        ) }} as median_preparing_to_pickup_minutes,
        {{ cdebite_percentile_cont(
            'preparing_to_pickup_minutes', 0.9,
            'preparing_to_pickup_minutes is not null'
        ) }} as p90_preparing_to_pickup_minutes
    from delivery_lifecycle
    group by order_date_lisbon, restaurant_city, restaurant_cuisine_type
),
pickup_to_delivery_percentiles as (
    select
        order_date_lisbon,
        restaurant_city,
        restaurant_cuisine_type,
        {{ cdebite_percentile_cont(
            'pickup_to_delivery_minutes', 0.5,
            "order_status_normalized = 'delivered'"
        ) }} as median_pickup_to_delivery_minutes,
        {{ cdebite_percentile_cont(
            'pickup_to_delivery_minutes', 0.9,
            "order_status_normalized = 'delivered'"
        ) }} as p90_pickup_to_delivery_minutes
    from delivery_lifecycle
    group by order_date_lisbon, restaurant_city, restaurant_cuisine_type
)
select
    daily_counts.order_date_lisbon,
    daily_counts.restaurant_city,
    daily_counts.restaurant_cuisine_type,
    daily_counts.order_count,
    daily_counts.delivered_order_count,
    daily_counts.cancelled_order_count,
    daily_counts.picked_up_order_count,
    daily_counts.preparing_order_count,
    daily_counts.placed_order_count,
    daily_counts.other_status_order_count,
    order_to_preparing_percentiles.median_order_to_preparing_minutes,
    order_to_preparing_percentiles.p90_order_to_preparing_minutes,
    order_to_delivery_percentiles.median_order_to_delivery_minutes,
    order_to_delivery_percentiles.p90_order_to_delivery_minutes,
    order_to_cancellation_percentiles.median_order_to_cancellation_minutes,
    order_to_cancellation_percentiles.p90_order_to_cancellation_minutes,
    preparing_to_pickup_percentiles.median_preparing_to_pickup_minutes,
    preparing_to_pickup_percentiles.p90_preparing_to_pickup_minutes,
    pickup_to_delivery_percentiles.median_pickup_to_delivery_minutes,
    pickup_to_delivery_percentiles.p90_pickup_to_delivery_minutes,
    daily_counts.delivered_orders_with_same_order_courier_gps
from daily_counts
left join order_to_preparing_percentiles
  on {{ cdebite_null_safe_equals(
      'daily_counts.order_date_lisbon',
      'order_to_preparing_percentiles.order_date_lisbon'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_city',
      'order_to_preparing_percentiles.restaurant_city'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_cuisine_type',
      'order_to_preparing_percentiles.restaurant_cuisine_type'
  ) }}
left join order_to_delivery_percentiles
  on {{ cdebite_null_safe_equals(
      'daily_counts.order_date_lisbon',
      'order_to_delivery_percentiles.order_date_lisbon'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_city',
      'order_to_delivery_percentiles.restaurant_city'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_cuisine_type',
      'order_to_delivery_percentiles.restaurant_cuisine_type'
  ) }}
left join order_to_cancellation_percentiles
  on {{ cdebite_null_safe_equals(
      'daily_counts.order_date_lisbon',
      'order_to_cancellation_percentiles.order_date_lisbon'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_city',
      'order_to_cancellation_percentiles.restaurant_city'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_cuisine_type',
      'order_to_cancellation_percentiles.restaurant_cuisine_type'
  ) }}
left join preparing_to_pickup_percentiles
  on {{ cdebite_null_safe_equals(
      'daily_counts.order_date_lisbon',
      'preparing_to_pickup_percentiles.order_date_lisbon'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_city',
      'preparing_to_pickup_percentiles.restaurant_city'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_cuisine_type',
      'preparing_to_pickup_percentiles.restaurant_cuisine_type'
  ) }}
left join pickup_to_delivery_percentiles
  on {{ cdebite_null_safe_equals(
      'daily_counts.order_date_lisbon',
      'pickup_to_delivery_percentiles.order_date_lisbon'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_city',
      'pickup_to_delivery_percentiles.restaurant_city'
  ) }}
 and {{ cdebite_null_safe_equals(
      'daily_counts.restaurant_cuisine_type',
      'pickup_to_delivery_percentiles.restaurant_cuisine_type'
  ) }}
