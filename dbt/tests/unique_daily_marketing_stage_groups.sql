select order_placed_date_lisbon
from {{ ref('agg_marketing_session_stage_coverage_daily') }}
group by 1
having count(*) > 1
