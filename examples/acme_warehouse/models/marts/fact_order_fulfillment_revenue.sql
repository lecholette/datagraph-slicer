{{ config(materialized='table', schema='marts', unique_key='booking_id', grain='booking_id, recognition_month') }}

WITH recognized_ledger AS (
    SELECT
        ledger_entry_id,
        booking_id,
        dim_customer_id,
        DATE_TRUNC('month', recognition_date) AS recognition_month,
        booking_status,
        revenue_stream,
        gross_revenue_usd,
        revenue_usd
    FROM {{ ref('fact_subscription_ledger_revenue') }}
    WHERE booking_status != 'VOIDED'
      AND recognition_date IS NOT NULL
),

booking_aggregated AS (
    SELECT
        r.booking_id,
        r.dim_customer_id,
        r.recognition_month,
        r.revenue_stream,
        c.customer_segment,
        SUM(r.gross_revenue_usd) AS gross_booking_revenue_usd,
        SUM(r.revenue_usd) AS revenue_usd
    FROM recognized_ledger r
    INNER JOIN {{ source('core_warehouse', 'dim_customer') }} c
        ON r.dim_customer_id = c.dim_customer_id
    GROUP BY
        r.booking_id,
        r.dim_customer_id,
        r.recognition_month,
        r.revenue_stream,
        c.customer_segment
)

SELECT
    booking_id,
    dim_customer_id,
    recognition_month,
    revenue_stream,
    customer_segment,
    gross_booking_revenue_usd,
    revenue_usd
FROM booking_aggregated
