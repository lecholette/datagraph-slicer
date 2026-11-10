-- Snowflake Semantic View: SV_ORDER_REVENUE (Order Fulfillment Revenue Mart)
-- @domain: travel_revenue
-- @grain: recognition_month, booking_id
-- @upstream_table: fact_order_fulfillment_revenue (key: booking_id)
-- @upstream_table: fact_subscription_ledger_revenue (key: ledger_entry_id)

CREATE OR REPLACE SEMANTIC VIEW SV_ORDER_REVENUE
  TABLES (
    booking_rev AS dbt_warehouse.fact_order_fulfillment_revenue
      PRIMARY KEY (booking_id, recognition_month)
      COMMENT = 'Recognized order fulfillment revenue excluding VOIDED bookings and un-recognized transactions'
  )
  DIMENSIONS (
    booking_rev.recognition_month AS recognition_month
      WITH SYNONYMS = ('booking_month', 'revenue_month')
      COMMENT = 'Month when booking revenue was recognized',
    booking_rev.revenue_stream AS revenue_stream
      COMMENT = 'Revenue stream classification',
    booking_rev.customer_segment AS customer_segment
      COMMENT = 'Customer segment'
  )
  METRICS (
    booking_rev.revenue_usd AS SUM(revenue_usd)
      WITH SYNONYMS = ('booking_revenue_usd', 'recognized_booking_revenue')
      COMMENT = 'Recognized net booking revenue in USD. CRITICAL INVARIANT: Excludes booking_status = VOIDED and requires recognition_date IS NOT NULL.',
    booking_rev.gross_booking_revenue_usd AS SUM(gross_booking_revenue_usd)
      COMMENT = 'Gross booking revenue in USD prior to processing fees'
  )
  COMMENT = 'Governed Order Fulfillment Revenue semantic view';

-- @verified_query question="June 2026 recognized order fulfillment revenue" metric="revenue_usd"
-- SELECT SUM(revenue_usd) AS booking_revenue_usd FROM SV_ORDER_REVENUE WHERE recognition_month = '2026-06-01';
