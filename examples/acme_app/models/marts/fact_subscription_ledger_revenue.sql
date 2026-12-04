{{ config(materialized='incremental', schema='marts', unique_key='ledger_entry_id', grain='ledger_entry_id') }}

WITH stripe_settled AS (
    SELECT
        charge_id AS ledger_entry_id,
        booking_id,
        dim_customer_id,
        transaction_date,
        recognition_date,
        booking_status,
        currency_code,
        gross_amount_local,
        fee_amount_local,
        'SUBSCRIPTION_CORE' AS revenue_stream
    FROM {{ ref('stg_stripe_charges') }}
    WHERE charge_Captured = TRUE
),

card_settled AS (
    SELECT
        settlement_id AS ledger_entry_id,
        booking_id,
        dim_customer_id,
        transaction_date,
        recognition_date,
        settlement_status AS booking_status,
        currency_code,
        interchange_gross_local AS gross_amount_local,
        network_fee_local AS fee_amount_local,
        'USAGE_METERING' AS revenue_stream
    FROM {{ ref('stg_usage_settlements') }}
),

unioned_ledger AS (
    SELECT * FROM stripe_settled
    UNION ALL
    SELECT * FROM card_settled
),

fx_converted AS (
    SELECT
        u.ledger_entry_id,
        u.booking_id,
        u.dim_customer_id,
        u.transaction_date,
        u.recognition_date,
        u.booking_status,
        u.revenue_stream,
        u.currency_code,
        fx.fx_rate_to_usd,
        ROUND(u.gross_amount_local * fx.fx_rate_to_usd, 2) AS gross_revenue_usd,
        ROUND((u.gross_amount_local - u.fee_amount_local) * fx.fx_rate_to_usd, 2) AS net_ledger_revenue_usd
    FROM unioned_ledger u
    LEFT JOIN {{ ref('stg_fx_rates') }} fx
        ON u.currency_code = fx.from_currency
       AND u.transaction_date = fx.rate_date
)

SELECT
    ledger_entry_id,
    booking_id,
    dim_customer_id,
    transaction_date,
    recognition_date,
    booking_status,
    revenue_stream,
    currency_code,
    fx_rate_to_usd,
    gross_revenue_usd,
    net_ledger_revenue_usd AS revenue_usd
FROM fx_converted
