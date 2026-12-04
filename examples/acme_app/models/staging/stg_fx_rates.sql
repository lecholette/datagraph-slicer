{{ config(materialized='table', schema='staging', grain='from_currency, rate_date') }}

SELECT
    UPPER(from_currency) AS from_currency,
    CAST(rate_date AS DATE) AS rate_date,
    fx_rate_to_usd
FROM {{ source('raw_treasury', 'daily_fx_rates') }}
WHERE to_currency = 'USD'
