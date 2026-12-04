-- Snowflake Semantic View: SV_LEDGER_REVENUE (Consolidated Commerce Ledger Revenue)
-- @domain: commerce_revenue
-- @grain: transaction_date, ledger_entry_id
-- @upstream_table: fact_subscription_ledger_revenue (key: ledger_entry_id)

CREATE OR REPLACE SEMANTIC VIEW SV_LEDGER_REVENUE
  TABLES (
    ledger_rev AS dbt_warehouse.fact_subscription_ledger_revenue
      PRIMARY KEY (ledger_entry_id)
      COMMENT = 'Unified commerce ledger revenue across order fulfillments and card interchange'
  )
  DIMENSIONS (
    ledger_rev.transaction_date AS transaction_date
      COMMENT = 'Transaction settlement date',
    ledger_rev.recognition_date AS recognition_date
      COMMENT = 'GAAP revenue recognition date',
    ledger_rev.booking_status AS booking_status
      COMMENT = 'Booking or settlement lifecycle status',
    ledger_rev.revenue_stream AS revenue_stream
      COMMENT = 'SUBSCRIPTION_CORE or USAGE_METERING'
  )
  METRICS (
    ledger_rev.ledger_revenue_usd AS SUM(revenue_usd)
      COMMENT = 'Total commerce ledger revenue in USD across settled charges and card settlements',
    ledger_rev.gross_revenue_usd AS SUM(gross_revenue_usd)
      COMMENT = 'Total gross commerce revenue in USD'
  )
  COMMENT = 'Consolidated commerce ledger semantic view';
