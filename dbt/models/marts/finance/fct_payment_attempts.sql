select
    payment_id,
    payment_id_normalized,
    order_id,
    order_id_normalized,
    attempt_number,
    payment_method_normalized,
    payment_status_normalized,
    amount as payment_amount_source_currency,
    currency_normalized as payment_currency,
    created_at
from {{ ref('stg_payments') }}
