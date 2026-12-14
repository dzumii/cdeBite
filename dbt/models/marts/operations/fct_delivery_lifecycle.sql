with gps_by_order as (
    select
        orders.order_id_normalized,
        count(gps.ping_id_normalized) as gps_ping_rows_same_order_courier,
        count(distinct gps.ping_id_normalized)
            as gps_distinct_ping_ids_same_order_courier,
        count(
            case
                when orders.picked_up_at is not null
                 and orders.delivered_at is not null
                 and gps.ping_timestamp >= orders.picked_up_at
                 and gps.ping_timestamp <= orders.delivered_at
                then gps.ping_id_normalized
            end
        ) as gps_ping_rows_during_pickup_to_delivery,
        count(distinct case
            when orders.picked_up_at is not null
             and orders.delivered_at is not null
             and gps.ping_timestamp >= orders.picked_up_at
             and gps.ping_timestamp <= orders.delivered_at
            then gps.ping_id_normalized
        end) as gps_distinct_ping_ids_during_pickup_to_delivery,
        min(case
            when orders.delivered_at is not null
            then abs({{ cdebite_date_diff(
                'second',
                'orders.delivered_at',
                'gps.ping_timestamp'
            ) }})
        end) as nearest_gps_ping_to_delivery_seconds
    from {{ ref('stg_orders') }} as orders
    left join {{ ref('stg_driver_gps_pings') }} as gps
      on orders.order_id_normalized = gps.order_id_normalized
     and orders.courier_id_normalized = gps.courier_id_normalized
    group by orders.order_id_normalized
)
select
    orders.order_id,
    orders.order_id_normalized,
    orders.restaurant_id_normalized,
    restaurants.city as restaurant_city,
    restaurants.cuisine_type as restaurant_cuisine_type,
    orders.courier_id_normalized,
    orders.order_status_normalized,
    orders.placed_at,
    orders.preparing_at,
    orders.picked_up_at,
    orders.delivered_at,
    orders.cancelled_at,
    {{ cdebite_local_date('orders.placed_at') }}
        as order_date_lisbon,
    case
        when orders.placed_at is not null
         and orders.preparing_at is not null
        then round(
            {{ cdebite_date_diff(
                'microsecond',
                'orders.placed_at',
                'orders.preparing_at'
            ) }}
            / 60000000.0,
            2
        )
    end as order_to_preparing_minutes,
    case
        when orders.preparing_at is not null
         and orders.picked_up_at is not null
        then round(
            {{ cdebite_date_diff(
                'microsecond',
                'orders.preparing_at',
                'orders.picked_up_at'
            ) }}
            / 60000000.0,
            2
        )
    end as preparing_to_pickup_minutes,
    case
        when orders.picked_up_at is not null
         and orders.delivered_at is not null
        then round(
            {{ cdebite_date_diff(
                'microsecond',
                'orders.picked_up_at',
                'orders.delivered_at'
            ) }}
            / 60000000.0,
            2
        )
    end as pickup_to_delivery_minutes,
    case
        when orders.placed_at is not null
         and orders.delivered_at is not null
        then round(
            {{ cdebite_date_diff(
                'microsecond',
                'orders.placed_at',
                'orders.delivered_at'
            ) }}
            / 60000000.0,
            2
        )
    end as order_to_delivery_minutes,
    case
        when orders.placed_at is not null
         and orders.cancelled_at is not null
        then round(
            {{ cdebite_date_diff(
                'microsecond',
                'orders.placed_at',
                'orders.cancelled_at'
            ) }}
            / 60000000.0,
            2
        )
    end as order_to_cancellation_minutes,
    coalesce(gps.gps_ping_rows_same_order_courier, 0)
        as gps_ping_rows_same_order_courier,
    coalesce(gps.gps_distinct_ping_ids_same_order_courier, 0)
        as gps_distinct_ping_ids_same_order_courier,
    coalesce(gps.gps_ping_rows_during_pickup_to_delivery, 0)
        as gps_ping_rows_during_pickup_to_delivery,
    coalesce(gps.gps_distinct_ping_ids_during_pickup_to_delivery, 0)
        as gps_distinct_ping_ids_during_pickup_to_delivery,
    gps.nearest_gps_ping_to_delivery_seconds
from {{ ref('stg_orders') }} as orders
left join {{ ref('stg_restaurants') }} as restaurants
  on orders.restaurant_id_normalized = restaurants.restaurant_id_normalized
left join gps_by_order as gps
  on orders.order_id_normalized = gps.order_id_normalized
