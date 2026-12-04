-- Snowflake Semantic View: SV_ERP_GL (NetSuite General Ledger Revenue & Reconciliation)
-- @domain: accounting_gl
-- @grain: posting_month, gl_account_id
-- @upstream_table: fact_erp_revenue_reconciliation (key: gl_journal_id)

CREATE OR REPLACE SEMANTIC VIEW SV_ERP_GL
  TABLES (
    ns_rev AS dbt_warehouse.fact_erp_revenue_reconciliation
      PRIMARY KEY (gl_journal_id)
      COMMENT = 'NetSuite GL posted revenue lines reconciled against commerce ledger'
  )
  DIMENSIONS (
    ns_rev.posting_month AS posting_month
      COMMENT = 'NetSuite GL posting month',
    ns_rev.gl_account_id AS gl_account_id
      COMMENT = 'General Ledger account identifier',
    ns_rev.booking_status AS booking_status
      COMMENT = 'Source booking status at time of GL posting'
  )
  METRICS (
    ns_rev.revenue_usd AS SUM(revenue_usd)
      WITH SYNONYMS = ('netsuite_revenue_usd', 'gl_revenue_usd')
      COMMENT = 'NetSuite GL posted revenue in USD. CRITICAL INVARIANT: Includes all gl_account_type = REVENUE posting lines regardless of VOIDED booking_status or NULL recognition_date until reversal journal posts.',
    ns_rev.reconciliation_variance_usd AS SUM(variance_usd)
      COMMENT = 'Dollar variance between NetSuite GL revenue and commerce ledger revenue'
  )
  COMMENT = 'Governed NetSuite GL revenue and reconciliation semantic view';

-- @verified_query question="June 2026 NetSuite GL revenue vs commerce ledger variance" metric="revenue_usd"
-- SELECT SUM(revenue_usd) AS netsuite_revenue_usd, SUM(variance_usd) AS variance_usd FROM SV_ERP_GL WHERE posting_month = '2026-06-01';
