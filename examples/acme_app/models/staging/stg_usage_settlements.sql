{{ config(materialized='view', schema='staging', grain='settlement_id') }}

SELECT
    settlement_id,
    booking_id,
    dim_customer_id,
    CAST(settled_at AS DATE) AS transaction_date,
    CAST(recognized_at AS DATE) AS recognition_date,
    UPPER(settlement_status) AS settlement_status,
    UPPER(currency_code) AS currency_code,
    interchange_gross_local,
    network_fee_local
FROM {{ source('raw_usage', 'settlements') }}
WHERE settlement_type = 'CLEARED'
