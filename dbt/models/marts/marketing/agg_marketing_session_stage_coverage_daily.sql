with ordered_sessions as (
    select
        session_id_normalized,
        min(event_timestamp) as first_order_placed_at,
        count(*) as order_placed_event_count
    from {{ ref('stg_app_events') }}
    where event_name_normalized = 'order_placed'
    group by session_id_normalized
),
session_stage_times as (
    select
        session_id_normalized,
        min(case
            when event_name_normalized = 'app_opened' then event_timestamp
        end)
            as app_opened_at,
        min(case
            when event_name_normalized = 'restaurant_viewed' then event_timestamp
        end)
            as restaurant_viewed_at,
        min(case
            when event_name_normalized = 'item_added' then event_timestamp
        end)
            as item_added_at,
        min(case
            when event_name_normalized = 'checkout_started' then event_timestamp
        end)
            as checkout_started_at,
        min(case
            when event_name_normalized = 'order_placed' then event_timestamp
        end)
            as order_placed_at
    from {{ ref('stg_app_events') }}
    group by session_id_normalized
),
session_progress as (
    select
        ordered_sessions.session_id_normalized,
        ordered_sessions.first_order_placed_at,
        ordered_sessions.order_placed_event_count,
        session_stage_times.app_opened_at,
        session_stage_times.restaurant_viewed_at,
        session_stage_times.item_added_at,
        session_stage_times.checkout_started_at,
        session_stage_times.order_placed_at,
        session_stage_times.app_opened_at is not null
            and session_stage_times.restaurant_viewed_at is not null
            and session_stage_times.item_added_at is not null
            and session_stage_times.checkout_started_at is not null
            and session_stage_times.order_placed_at is not null
            as has_all_observed_stages
    from ordered_sessions
    join session_stage_times using (session_id_normalized)
)
select
    {{ cdebite_local_date('first_order_placed_at') }}
        as order_placed_date_lisbon,
    count(*) as ordered_session_count,
    sum(order_placed_event_count) as order_placed_event_count,
    {{ cdebite_count_if('app_opened_at is not null') }}
        as sessions_with_app_opened,
    {{ cdebite_count_if('restaurant_viewed_at is not null') }}
        as sessions_with_restaurant_viewed,
    {{ cdebite_count_if('item_added_at is not null') }}
        as sessions_with_item_added,
    {{ cdebite_count_if('checkout_started_at is not null') }}
        as sessions_with_checkout_started,
    {{ cdebite_count_if('order_placed_at is not null') }}
        as sessions_with_order_placed,
    {{ cdebite_count_if('has_all_observed_stages') }}
        as sessions_with_all_observed_stages,
    {{ cdebite_count_if("has_all_observed_stages
          and app_opened_at <= restaurant_viewed_at
          and restaurant_viewed_at <= item_added_at
          and item_added_at <= checkout_started_at
          and checkout_started_at <= order_placed_at") }}
        as sessions_with_all_stages_in_order,
    {{ cdebite_count_if("has_all_observed_stages
          and not (
              app_opened_at <= restaurant_viewed_at
              and restaurant_viewed_at <= item_added_at
              and item_added_at <= checkout_started_at
              and checkout_started_at <= order_placed_at
          )") }} as sessions_with_all_stages_out_of_order,
    {{ cdebite_count_if('order_placed_event_count > 1') }}
        as sessions_with_multiple_order_placed_events
from session_progress
group by 1
