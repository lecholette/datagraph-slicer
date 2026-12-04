{{ config(materialized='table', schema='marts', grain='dim_customer_id, month_end_date') }}

WITH arr_cohorts AS (
    SELECT
        dim_customer_id,
        month_end_date,
        business_unit_hierarchy AS hierarchy,
        prior_year_arr_usd AS p1_arr_usd,
        current_period_arr_usd AS p2_arr_usd,
        expansion_arr_usd,
        contraction_arr_usd,
        churn_arr_usd
    FROM {{ ref('stg_arr_snapshots') }}
    WHERE customer_status IN ('ACTIVE', 'CHURNED_IN_PERIOD')
      AND is_test_account = FALSE
),

customer_enriched AS (
    SELECT
        a.dim_customer_id,
        a.month_end_date,
        a.hierarchy,
        c.customer_segment,
        c.billing_region,
        a.p1_arr_usd,
        a.p2_arr_usd,
        a.expansion_arr_usd,
        a.contraction_arr_usd,
        a.churn_arr_usd
    FROM arr_cohorts a
    INNER JOIN {{ source('core_warehouse', 'dim_customer') }} c
        ON a.dim_customer_id = c.dim_customer_id
)

SELECT
    dim_customer_id,
    month_end_date,
    hierarchy,
    customer_segment,
    billing_region,
    SUM(p1_arr_usd) AS p1_arr_usd,
    SUM(p2_arr_usd) AS p2_arr_usd,
    SUM(expansion_arr_usd) AS expansion_arr_usd,
    SUM(contraction_arr_usd) AS contraction_arr_usd,
    SUM(churn_arr_usd) AS churn_arr_usd
FROM customer_enriched
GROUP BY
    dim_customer_id,
    month_end_date,
    hierarchy,
    customer_segment,
    billing_region
