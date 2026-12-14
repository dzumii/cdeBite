with checkout_by_session as (
    select
        session_id_normalized,
        count(*) as checkout_event_count,
        max(promo_code_normalized) as checkout_promo_code_normalized
    from {{ ref('stg_app_events') }}
    where event_name_normalized = 'checkout_started'
    group by session_id_normalized
),
order_placed as (
    select
        events.event_id_normalized,
        events.session_id_normalized,
        events.user_id_normalized,
        events.order_id_normalized,
        events.promo_code_normalized as event_promo_code_normalized,
        events.event_timestamp,
        orders.promo_code_normalized as order_promo_code_normalized,
        checkout.checkout_event_count,
        checkout.checkout_promo_code_normalized,
        campaigns.campaign_promo_id,
        campaigns.campaign_name
    from {{ ref('stg_app_events') }} as events
    left join {{ ref('stg_orders') }} as orders
      on events.order_id_normalized = orders.order_id_normalized
    left join checkout_by_session as checkout
      on events.session_id_normalized = checkout.session_id_normalized
    left join {{ ref('stg_marketing_campaigns') }} as campaigns
      on events.promo_code_normalized = campaigns.promo_code_normalized
    where events.event_name_normalized = 'order_placed'
)
select
    {{ cdebite_local_date('event_timestamp') }}
        as order_placed_date_lisbon,
    event_promo_code_normalized as promo_code_normalized,
    campaign_promo_id,
    campaign_name,
    count(*) as order_placed_event_count,
    count(distinct session_id_normalized) as order_session_count,
    count(distinct order_id_normalized) as linked_order_count,
    count(distinct user_id_normalized) as distinct_user_count,
    {{ cdebite_count_if(cdebite_null_safe_equals(
        'event_promo_code_normalized',
        'order_promo_code_normalized'
    )) }} as event_code_matches_order_source_count,
    {{ cdebite_count_if('checkout_event_count is not null') }}
        as sessions_with_checkout_event,
    {{ cdebite_count_if(
        'checkout_event_count is not null and ' ~ cdebite_null_safe_equals(
            'checkout_promo_code_normalized',
            'order_promo_code_normalized'
        )
    ) }} as checkout_code_matches_order_source_count,
    {{ cdebite_count_if(
        'event_promo_code_normalized is not null and campaign_promo_id is not null'
    ) }} as events_linked_to_campaign_code
from order_placed
group by
    order_placed_date_lisbon,
    promo_code_normalized,
    campaign_promo_id,
    campaign_name
