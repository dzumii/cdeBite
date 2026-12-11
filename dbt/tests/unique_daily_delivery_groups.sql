select
    order_date_lisbon,
    restaurant_city,
    restaurant_cuisine_type
from {{ ref('agg_delivery_performance_daily') }}
group by 1, 2, 3
having count(*) > 1
