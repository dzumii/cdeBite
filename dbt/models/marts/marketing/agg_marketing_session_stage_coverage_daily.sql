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
        min(event_timestamp)
            filter (where event_name_normalized = 'app_opened')
            as app_opened_at,
        min(event_timestamp)
            filter (where event_name_normalized = 'restaurant_viewed')
            as restaurant_viewed_at,
        min(event_timestamp)
            filter (where event_name_normalized = 'item_added')
            as item_added_at,
        min(event_timestamp)
            filter (where event_name_normalized = 'checkout_started')
            as checkout_started_at,
        min(event_timestamp)
            filter (where event_name_normalized = 'order_placed')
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
    timezone('Europe/Lisbon', first_order_placed_at)::date
        as order_placed_date_lisbon,
    count(*) as ordered_session_count,
    sum(order_placed_event_count) as order_placed_event_count,
    count(*) filter (where app_opened_at is not null)
        as sessions_with_app_opened,
    count(*) filter (where restaurant_viewed_at is not null)
        as sessions_with_restaurant_viewed,
    count(*) filter (where item_added_at is not null)
        as sessions_with_item_added,
    count(*) filter (where checkout_started_at is not null)
        as sessions_with_checkout_started,
    count(*) filter (where order_placed_at is not null)
        as sessions_with_order_placed,
    count(*) filter (where has_all_observed_stages)
        as sessions_with_all_observed_stages,
    count(*) filter (
        where has_all_observed_stages
          and app_opened_at <= restaurant_viewed_at
          and restaurant_viewed_at <= item_added_at
          and item_added_at <= checkout_started_at
          and checkout_started_at <= order_placed_at
    ) as sessions_with_all_stages_in_order,
    count(*) filter (
        where has_all_observed_stages
          and not (
              app_opened_at <= restaurant_viewed_at
              and restaurant_viewed_at <= item_added_at
              and item_added_at <= checkout_started_at
              and checkout_started_at <= order_placed_at
          )
    ) as sessions_with_all_stages_out_of_order,
    count(*) filter (where order_placed_event_count > 1)
        as sessions_with_multiple_order_placed_events
from session_progress
group by 1
