with contract_matches as (
    select
        orders.order_id_normalized,
        count(contracts.contract_id) as contract_match_count,
        max(contracts.contract_id) as matched_contract_id,
        max(contracts.commission_pct) as commission_pct
    from {{ ref('stg_orders') }} as orders
    left join {{ ref('stg_restaurant_contracts') }} as contracts
      on orders.restaurant_id_normalized = contracts.restaurant_id_normalized
     and {{ cdebite_local_date('orders.placed_at') }}
            >= contracts.effective_from_date
     and (
            contracts.effective_to_date is null
            or {{ cdebite_local_date('orders.placed_at') }}
                <= contracts.effective_to_date
     )
    group by orders.order_id_normalized
),
refunds_by_order as (
    select
        order_id_normalized,
        {{ cdebite_count_if("status_normalized = 'approved'") }}
            as approved_refund_count,
        coalesce(
            sum(case
                when status_normalized = 'approved'
                then refund_amount_eur_assumed
            end),
            0
        ) as approved_refund_amount_eur_assumed,
        {{ cdebite_count_if("status_normalized = 'pending'") }}
            as pending_refund_count,
        coalesce(
            sum(case
                when status_normalized = 'pending'
                then refund_amount_eur_assumed
            end),
            0
        ) as pending_refund_exposure_eur_assumed,
        {{ cdebite_count_if("status_normalized not in ('approved', 'pending')
               or status_normalized is null") }} as unclassified_refund_count
    from {{ ref('stg_support_refunds') }}
    group by order_id_normalized
),
shifts_by_order as (
    select
        orders.order_id_normalized,
        count(shifts.shift_id) as matched_shift_count,
        max(shifts.shift_id) as matched_shift_id,
        max(shifts.peak_bonus_per_order_eur_assumed)
            as per_order_bonus_eur_assumed
    from {{ ref('stg_orders') }} as orders
    left join {{ ref('stg_courier_shifts') }} as shifts
      on orders.courier_id_normalized = shifts.courier_id_normalized
     and orders.delivered_at >= shifts.shift_start_utc
     and orders.delivered_at <= shifts.shift_end_utc
    where orders.order_status_normalized = 'delivered'
    group by orders.order_id_normalized
),
payments_by_order as (
    select
        order_id_normalized,
        count(*) as payment_attempt_count,
        {{ cdebite_count_if("payment_status_normalized = 'succeeded'") }}
            as successful_payment_attempt_count,
        {{ cdebite_count_if("payment_status_normalized = 'failed'") }}
            as failed_payment_attempt_count,
        {{ cdebite_count_if(
            "payment_status_normalized not in ('succeeded', 'failed')
               or payment_status_normalized is null"
        ) }} as unclassified_payment_attempt_count
    from {{ ref('stg_payments') }}
    group by order_id_normalized
),
order_components as (
    select
        orders.order_id,
        orders.order_id_normalized,
        orders.restaurant_id_normalized,
        orders.courier_id_normalized,
        orders.order_status_normalized,
        orders.placed_at,
        orders.delivered_at,
        orders.subtotal_amount,
        orders.total_amount,
        orders.delivery_fee,
        orders.discount_amount,
        contracts.contract_match_count,
        case
            when contracts.contract_match_count = 1
            then contracts.matched_contract_id
        end as matched_contract_id,
        case
            when contracts.contract_match_count = 1
            then contracts.commission_pct
        end as commission_pct_assumed,
        case
            when orders.order_status_normalized = 'delivered'
             and contracts.contract_match_count = 1
             and orders.subtotal_amount is not null
            then cast(
                orders.subtotal_amount * contracts.commission_pct / 100.0
                as decimal(18, 2)
            )
        end as commission_revenue_eur_assumed,
        coalesce(refunds.approved_refund_count, 0)
            as approved_refund_count,
        coalesce(refunds.approved_refund_amount_eur_assumed, 0)
            as approved_refund_amount_eur_assumed,
        coalesce(refunds.pending_refund_count, 0)
            as pending_refund_count,
        coalesce(refunds.pending_refund_exposure_eur_assumed, 0)
            as pending_refund_exposure_eur_assumed,
        coalesce(refunds.unclassified_refund_count, 0)
            as unclassified_refund_count,
        coalesce(shifts.matched_shift_count, 0) as matched_shift_count,
        case
            when shifts.matched_shift_count = 1 then shifts.matched_shift_id
        end as matched_shift_id,
        case
            when shifts.matched_shift_count = 1
            then shifts.per_order_bonus_eur_assumed
        end as matched_courier_bonus_eur_assumed,
        coalesce(payments.payment_attempt_count, 0) as payment_attempt_count,
        coalesce(payments.successful_payment_attempt_count, 0)
            as successful_payment_attempt_count,
        coalesce(payments.failed_payment_attempt_count, 0)
            as failed_payment_attempt_count,
        coalesce(payments.unclassified_payment_attempt_count, 0)
            as unclassified_payment_attempt_count
    from {{ ref('stg_orders') }} as orders
    left join contract_matches as contracts
      on orders.order_id_normalized = contracts.order_id_normalized
    left join refunds_by_order as refunds
      on orders.order_id_normalized = refunds.order_id_normalized
    left join shifts_by_order as shifts
      on orders.order_id_normalized = shifts.order_id_normalized
    left join payments_by_order as payments
      on orders.order_id_normalized = payments.order_id_normalized
)
select
    order_id,
    order_id_normalized,
    restaurant_id_normalized,
    courier_id_normalized,
    order_status_normalized,
    placed_at,
    delivered_at,
    subtotal_amount as order_subtotal_source_amount,
    total_amount as order_total_source_amount,
    delivery_fee as delivery_fee_not_assumed_platform_revenue,
    discount_amount as observed_discount_eur_assumed,
    contract_match_count,
    matched_contract_id,
    commission_pct_assumed,
    commission_revenue_eur_assumed,
    approved_refund_count,
    approved_refund_amount_eur_assumed,
    pending_refund_count,
    pending_refund_exposure_eur_assumed,
    unclassified_refund_count,
    matched_shift_count,
    matched_shift_id,
    matched_courier_bonus_eur_assumed,
    payment_attempt_count,
    successful_payment_attempt_count,
    failed_payment_attempt_count,
    unclassified_payment_attempt_count,
    case
        when order_status_normalized = 'delivered'
         and contract_match_count = 1
         and commission_revenue_eur_assumed is not null
         and discount_amount is not null
        then cast(
            commission_revenue_eur_assumed
            - discount_amount
            - approved_refund_amount_eur_assumed
            as decimal(18, 2)
        )
    end as contribution_before_courier_bonus_eur_assumed,
    case
        when order_status_normalized = 'delivered'
         and contract_match_count = 1
         and matched_shift_count = 1
         and commission_revenue_eur_assumed is not null
         and discount_amount is not null
         and matched_courier_bonus_eur_assumed is not null
        then cast(
            commission_revenue_eur_assumed
            - discount_amount
            - approved_refund_amount_eur_assumed
            - matched_courier_bonus_eur_assumed
            as decimal(18, 2)
        )
    end as contribution_after_matched_bonus_eur_assumed,
    'EUR (provisional)' as currency_assumption,
    'Excludes allocated shift base pay and payment-processing fees'
        as contribution_scope
from order_components
