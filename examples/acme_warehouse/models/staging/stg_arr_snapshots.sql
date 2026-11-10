{{ config(materialized='view', schema='staging', grain='dim_customer_id, month_end_date, business_unit_hierarchy') }}

SELECT
    dim_customer_id,
    CAST(month_end_date AS DATE) AS month_end_date,
    business_unit_hierarchy,
    customer_status,
    is_test_account,
    prior_year_arr_usd,
    current_period_arr_usd,
    expansion_arr_usd,
    contraction_arr_usd,
    churn_arr_usd
FROM {{ source('core_warehouse', 'arr_monthly_snapshots') }}
