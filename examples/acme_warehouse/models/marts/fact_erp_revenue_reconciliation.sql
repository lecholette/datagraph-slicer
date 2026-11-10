{{ config(materialized='table', schema='marts', unique_key='gl_journal_id', grain='posting_month, gl_account_id') }}

WITH netsuite_raw_gl AS (
    SELECT
        gl_journal_id,
        booking_id,
        dim_customer_id,
        posting_date,
        DATE_TRUNC('month', posting_date) AS posting_month,
        recognition_date,
        booking_status,
        gl_account_id,
        gl_account_type,
        currency_code,
        credit_amount_local - debit_amount_local AS net_gl_local
    FROM {{ ref('stg_erp_gl_entries') }}
    WHERE gl_account_type = 'REVENUE'
      AND is_posting_line = TRUE
),

netsuite_usd AS (
    SELECT
        g.gl_journal_id,
        g.booking_id,
        g.dim_customer_id,
        g.posting_month,
        g.recognition_date,
        g.booking_status,
        g.gl_account_id,
        ROUND(g.net_gl_local * fx.fx_rate_to_usd, 2) AS netsuite_revenue_usd
    FROM netsuite_raw_gl g
    LEFT JOIN {{ ref('stg_fx_rates') }} fx
        ON g.currency_code = fx.from_currency
       AND g.posting_date = fx.rate_date
),

ledger_comparison AS (
    SELECT
        n.gl_journal_id,
        n.booking_id,
        n.dim_customer_id,
        n.posting_month,
        n.gl_account_id,
        n.booking_status,
        n.recognition_date,
        n.netsuite_revenue_usd AS revenue_usd,
        COALESCE(l.revenue_usd, 0.0) AS commerce_ledger_revenue_usd,
        n.netsuite_revenue_usd - COALESCE(l.revenue_usd, 0.0) AS variance_usd
    FROM netsuite_usd n
    LEFT JOIN {{ ref('fact_subscription_ledger_revenue') }} l
        ON n.booking_id = l.booking_id
)

SELECT
    gl_journal_id,
    booking_id,
    dim_customer_id,
    posting_month,
    gl_account_id,
    booking_status,
    recognition_date,
    revenue_usd,
    commerce_ledger_revenue_usd,
    variance_usd
FROM ledger_comparison
