{{ config(materialized='view', schema='staging', grain='gl_journal_id') }}

SELECT
    gl_journal_id,
    booking_id,
    dim_customer_id,
    CAST(posting_date AS DATE) AS posting_date,
    CAST(recognition_date AS DATE) AS recognition_date,
    UPPER(booking_status) AS booking_status,
    gl_account_id,
    UPPER(gl_account_type) AS gl_account_type,
    UPPER(currency_code) AS currency_code,
    credit_amount_local,
    debit_amount_local,
    is_posting_line
FROM {{ source('raw_erp', 'gl_journal_lines') }}
