# datagraph-slicer

Static data warehouse, `dbt`, and Snowflake Semantic View graph slicer: bounded `<semantic_slice>` LLM context extraction, column-level CTE lineage & root-cause analysis (`flow`), downstream BI/Agent blast-radius (`impact`), `<25ms` semantic prompt routing (`route`), PageRank warehouse maps (`map`), and pre-commit/CI metric-drift & PII governance (`delta`).

## Architectural Docs

- **Reflections & Ecosystem Gap Analysis**: [`docs/datagraph_slicer_reflections_2026.md`](docs/datagraph_slicer_reflections_2026.md)
- **Claude Fable 5.2 System Design Specification**: [`docs/fable_5_2_datagraph_slicer_design.md`](docs/fable_5_2_datagraph_slicer_design.md)

## Quick Start (`examples/acme_warehouse`)

### 1. Index a dbt Project + Snowflake Semantic Views (`sync`)
```bash
datagraph-slicer sync examples/acme_warehouse --db /tmp/warehouse.sqlite
```

### 2. Bounded Semantic Context Slice (`slice`)
```bash
datagraph-slicer slice --db /tmp/warehouse.sqlite --metric nrr --format xml --max-tokens 800
```
Output (`< 400` tokens):
```xml
<semantic_slice metric="nrr" domain="investor_relations">
  <target_measure name="nrr" grain="report_month, hierarchy">
    <formula>SUM(p2_arr_usd) / SUM(p1_arr_usd)</formula>
    <critical_invariant>Never sum Core Platform NRR + Add-On NRR for Consolidated; ratio of sums only.</critical_invariant>
  </target_measure>
  <upstream_dependencies>
    <view name="SV_FINANCE_IR" grain="month_end_date" />
    <table name="BASE_NRR_COHORTS" key="dim_customer_id" />
  </upstream_dependencies>
  <verified_queries>
    <query question="May 2026 Consolidated NRR">SELECT SUM(p2_arr_usd) / SUM(p1_arr_usd) AS nrr FROM SV_FINANCE_IR WHERE month_end_date = '2026-05-31' AND hierarchy = 'Standalone';</query>
  </verified_queries>
</semantic_slice>
```

### 3. Comparative Column-Lineage & Filter RCA (`flow`)
```bash
datagraph-slicer flow --db /tmp/warehouse.sqlite --metric revenue_usd --from mart --to netsuite
```
Highlights shared upstream models (`fact_subscription_ledger_revenue`, `stg_fx_rates`), grain transitions, CTE projection expressions, and exact `WHERE` filter divergences (`WHERE booking_status <> 'VOIDED'` and `WHERE NOT recognition_date IS NULL` in `fact_order_fulfillment_revenue.recognized_ledger` vs. `WHERE gl_account_type = 'REVENUE'` in `fact_erp_revenue_reconciliation.netsuite_raw_gl`).

### 4. Warehouse-to-Agent/BI Blast Radius (`impact`)
```bash
datagraph-slicer impact --db /tmp/warehouse.sqlite --table dbt_warehouse.fact_subscription_ledger_revenue
```
Reports:
- **3 upstream dbt staging models** (`stg_usage_settlements`, `stg_fx_rates`, `stg_stripe_charges`)
- **3 downstream semantic views** (`SV_ORDER_REVENUE`, `SV_ERP_GL`, `SV_LEDGER_REVENUE`)
- **1 Cortex Agent** (`FINANCE_ANALYST_AGENT`)
- **14 ThoughtSpot/Streamlit liveboards**

### 5. CI Metric Drift, Filter, Cycle & PII Audit (`delta`)
```bash
datagraph-slicer delta --base origin/main --head HEAD --workspace examples/acme_warehouse --fail-on breaking
```
Detects metric formula/denominator drift, grain changes, dropped `WHERE` filters, newly introduced unmasked PII columns, circular dbt `ref()` cycles, and forbidden layer dependencies (`staging` referencing `marts`).
