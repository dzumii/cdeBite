select
    order_placed_date_lisbon,
    promo_code_normalized,
    campaign_promo_id,
    campaign_name
from {{ ref('agg_marketing_promo_code_usage_daily') }}
group by 1, 2, 3, 4
having count(*) > 1
