-- Snowflake Semantic View: SV_FINANCE_IR (Investor Relations & ARR Cohort Metrics)
-- @domain: investor_relations
-- @grain: month_end_date, hierarchy
-- @upstream_table: BASE_NRR_COHORTS (key: dim_customer_id)

CREATE OR REPLACE SEMANTIC VIEW SV_FINANCE_IR
  TABLES (
    nrr_base AS dbt_warehouse.BASE_NRR_COHORTS
      PRIMARY KEY (dim_customer_id, month_end_date, hierarchy)
      COMMENT = 'Stitched customer cohort ARR table for NRR and GRR reporting'
  )
  DIMENSIONS (
    nrr_base.report_month AS month_end_date
      WITH SYNONYMS = ('month', 'period', 'month_end_date')
      COMMENT = 'Month-end reporting date',
    nrr_base.hierarchy AS hierarchy
      WITH SYNONYMS = ('business_unit', 'product_line', 'standalone_hierarchy')
      COMMENT = 'Product hierarchy (Core_Platform, Add_On, Consolidated)',
    nrr_base.customer_segment AS customer_segment
      COMMENT = 'Enterprise, Mid-Market, or SMB segment',
    nrr_base.billing_region AS billing_region
      COMMENT = 'Geographic billing region'
  )
  METRICS (
    nrr_base.nrr AS SUM(p2_arr_usd) / SUM(p1_arr_usd)
      WITH SYNONYMS = ('net_revenue_retention', 'net_dollar_retention', 'ndr')
      COMMENT = 'Net Revenue Retention ratio across cohort. CRITICAL INVARIANT: Never sum Core Platform NRR + Add-On NRR for Consolidated; ratio of sums only.',
    nrr_base.grr AS (SUM(p1_arr_usd) - SUM(contraction_arr_usd) - SUM(churn_arr_usd)) / NULLIF(SUM(p1_arr_usd), 0)
      WITH SYNONYMS = ('gross_revenue_retention')
      COMMENT = 'Gross Revenue Retention ratio across cohort. CRITICAL INVARIANT: Ratio of sums only; never average customer-level GRR.',
    nrr_base.net_expansion_arr_usd AS SUM(expansion_arr_usd) - SUM(contraction_arr_usd) - SUM(churn_arr_usd)
      COMMENT = 'Net expansion ARR in USD'
  )
  COMMENT = 'Governed Investor Relations semantic view for NRR, GRR, and ARR cohorts';

-- @verified_query question="May 2026 Consolidated NRR" metric="nrr"
-- SELECT SUM(p2_arr_usd) / SUM(p1_arr_usd) AS nrr FROM SV_FINANCE_IR WHERE month_end_date = '2026-05-31' AND hierarchy = 'Standalone';
