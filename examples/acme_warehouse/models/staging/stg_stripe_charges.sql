{{ config(materialized='view', schema='staging', grain='charge_id') }}

SELECT
    charge_id,
    booking_id,
    dim_customer_id,
    CAST(created_at AS DATE) AS transaction_date,
    CAST(recognized_at AS DATE) AS recognition_date,
    UPPER(booking_status) AS booking_status,
    UPPER(currency) AS currency_code,
    amount_cents / 100.0 AS gross_amount_local,
    processing_fee_cents / 100.0 AS fee_amount_local,
    captured AS charge_Captured
FROM {{ source('raw_stripe', 'charges') }}
WHERE is_deleted = FALSE
