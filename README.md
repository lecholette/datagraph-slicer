# datagraph-slicer

Static data warehouse, `dbt`, and Snowflake Semantic View graph slicer: bounded `<semantic_slice>` LLM context extraction, column-level CTE lineage & root-cause analysis (`flow`), downstream BI/Agent blast-radius (`impact`), `<25ms` semantic prompt routing (`route`), PageRank warehouse maps (`map`), and pre-commit/CI metric-drift & PII governance (`delta`).

## Architectural & Benchmark Docs

- **Reflections & Ecosystem Gap Analysis**: [`docs/datagraph_slicer_reflections_2026.md`](docs/datagraph_slicer_reflections_2026.md)
- **Claude Fable 5.2 System Design Specification**: [`docs/fable_5_2_datagraph_slicer_design.md`](docs/fable_5_2_datagraph_slicer_design.md)
- **Gemini Reflections — Benchmark Landscape**: [`docs/gemini_reflections_benchmarks_2026.md`](docs/gemini_reflections_benchmarks_2026.md)
- **Multi-Model A/B Benchmark Results (`ade-bench` & `semantic-slice`)**: [`docs/multi_model_benchmark_results_2026.md`](docs/multi_model_benchmark_results_2026.md)
- **Codex Astra (`gpt-6-astra`) Testing & Benchmark Plan (MySQL $\rightarrow$ dbt $\rightarrow$ Snowflake Semantic Views $\rightarrow$ Cortex)**: [`docs/codex_astra_mysql_dbt_snowflake_cortex_test_plan.md`](docs/codex_astra_mysql_dbt_snowflake_cortex_test_plan.md)
- **Codex Astra (`gpt-6-astra`) Architectural Overview, Adversarial Audit & Strategic Roadmap**: [`docs/codex_astra_overview_strategic_next_steps.md`](docs/codex_astra_overview_strategic_next_steps.md)
- **arXiv Literature Synthesis (2024–2026): Schema Graphs, Semantic Layers, Column Lineage & SQL Equivalence**: [`docs/arxiv_literature_synthesis_2026.md`](docs/arxiv_literature_synthesis_2026.md)

## Multi-Model A/B Benchmark Summary

### Track 1: `dbt-labs/ade-bench` Warehouse Engineering (`helixops_saas` 6-Task Suite)

| Model | Condition | Tasks Passed | Total Turns | Input Tokens (incl. Cache) | Wall-Clock Time | Cost (`\$`) |
|---|---|---:|---:|---:|---:|---:|
| `claude-haiku-5-5` | `baseline` | `5/6` (`83.3%`) | `95` | `5,354,945` | `365.77s` | `\$0.1487` |
| `claude-haiku-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`69` (`-27.4%`)** | **`3,445,902` (`-35.7%`)** | **`206.13s` (`-43.6%`)** | **`\$0.1162` (`-21.9%`)** |
| `claude-sonnet-5-5` | `baseline` | `5/6` (`83.3%`) | `42` | `2,434,301` | `150.59s` | `\$1.6335` |
| `claude-sonnet-5-5` | **`with_datagraph_slicer`** | `5/6` (`83.3%`) | **`24` (`-42.9%`)** | **`1,497,814` (`-38.5%`)** | **`89.48s` (`-40.6%`)** | **`\$1.4309` (`-12.4%`)** |
| `claude-opus-5-5` | `baseline` | `6/6` (`100.0%`) | `41` | `2,371,051` | `246.94s` | `\$3.3330` |
| `claude-opus-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`40` (`-2.4%`)** | `2,569,154` | **`225.38s` (`-8.7%`)** | **`\$3.3241`** |
| `codex` | `baseline` | `6/6` (`100.0%`) | `55` | `5,337,445` | `374.47s` | — |
| `codex` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`43` (`-21.8%`)** | **`4,356,562` (`-18.4%`)** | **`315.47s` (`-15.8%`)** | — |

### Track 2: Semantic Layer & Bounded Context Slicing (`full_catalog` vs. `datagraph_slice`)

| Model | Condition | Accuracy (Passed) | Avg Warehouse Context Tokens | Total Output Tokens | Total Wall-Clock Time |
|---|---|---:|---:|---:|---:|
| `claude-haiku-5-5` | `baseline_full_catalog` | `1/5` (`20.0%`) | `5,582` | `8,018` | `62.74s` |
| `claude-haiku-5-5` | **`with_datagraph_slice`** | **`5/5` (`100.0%`)** | **`182` (`-96.7%`)** | **`4,548` (`-43.3%`)** | **`40.95s` (`-34.7%`)** |
| `claude-sonnet-5-5` | `baseline_full_catalog` | `5/5` (`100.0%`) | `5,582` | `2,766` | `35.65s` |
| `claude-sonnet-5-5` | **`with_datagraph_slice`** | **`5/5` (`100.0%`)** | **`182` (`-96.7%`)** | **`1,539` (`-44.4%`)** | **`27.40s` (`-23.1%`)** |
| `claude-opus-5-5` | `baseline_full_catalog` | `5/5` (`100.0%`) | `5,582` | `2,290` | `44.87s` |
| `claude-opus-5-5` | **`with_datagraph_slice`** | **`5/5` (`100.0%`)** | **`182` (`-96.7%`)** | **`1,609` (`-29.7%`)** | **`42.79s` (`-4.6%`)** |
| `codex` | `baseline_full_catalog` | `4/5` (`80.0%`) | `5,582` | `718` | `49.78s` |
| `codex` | **`with_datagraph_slice`** | **`5/5` (`100.0%`)** | **`182` (`-96.7%`)** | **`530` (`-26.2%`)** | **`39.45s` (`-20.8%`)** |

### Track 3: End-to-End Database $\rightarrow$ Snowflake Semantic View & Cortex Migration A/B (`M01`–`M06`)

| Model | Condition | Tasks Passed (5-Layer Grader + DuckDB Sentinels) | Avg Context Tokens | Total Wall-Clock Time | Baseline Failure Modes Eliminated |
|---|---|---:|---:|---:|---|
| `claude-haiku-5-5` | `baseline` | `1/6` (`16.7%`) | `1,092` | `104.26s` | `SV_SELF_REFERENTIAL_RELATIONSHIP`, `SV_UNKNOWN_COLUMN`, `SV_MISSING_VERIFIED_QUERY`, `SV_SENTINEL_EXECUTION_FAILURE` |
| `claude-haiku-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`489` (`-55.2%`)** | `110.67s` | **0 issues (`100%` pass)** |
| `claude-sonnet-5-5` | `baseline` | `5/6` (`83.3%`) | `1,092` | `113.35s` | `SV_VQ_EXECUTION_ERROR` |
| `claude-sonnet-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`489` (`-55.2%`)** | **`89.83s` (`-20.7%`)** | **0 issues (`100%` pass)** |
| `claude-opus-5-5` | `baseline` | `3/6` (`50.0%`) | `1,092` | `176.88s` | `SV_DROPPED_ELIGIBILITY_FILTER`, `SV_VQ_EXECUTION_ERROR`, `SV_SENTINEL_EXECUTION_FAILURE` |
| `claude-opus-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`489` (`-55.2%`)** | `212.33s` | **0 issues (`100%` pass)** |
| `codex` | `baseline` | `4/6` (`66.7%`) | `1,092` | `164.73s` | `SV_SENTINEL_EXECUTION_FAILURE` (FX conversion), `SV_MISSING_VERIFIED_QUERY` |
| `codex` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`489` (`-55.2%`)** | **`158.56s` (`-3.7%`)** | **0 issues (`100%` pass)** |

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

### 6. Database-to-Semantic-View Migration Slice (`scaffold` / `slice --purpose migration`)
```bash
datagraph-slicer scaffold --db /tmp/warehouse.sqlite --target-view SV_ORDER_REVENUE --format xml
```
Emits a bounded `<migration_slice>` containing Snowflake Semantic View compiler rules (`SV_NO_TOP_LEVEL_WHERE`, `SV_MANY_TO_ONE_RELATIONSHIPS`, `SV_RATIO_OF_SUMS`), candidate physical tables with composite `PRIMARY KEY`s, pre-verified cycle-free `RELATIONSHIPS` (`child (fk) REFERENCES parent (pk)`), and legacy reporting view `mandatory_where` predicates.

### 7. Offline Snowflake Semantic View & Cortex YAML Validator (`validate`)
```bash
datagraph-slicer validate --db /tmp/warehouse.sqlite --semantic-view models/semantic_views/sv_finance_ir.sql
datagraph-slicer validate --db /tmp/warehouse.sqlite --cortex-yaml models/semantic_views/cortex_finance_model.yaml
```
Deterministically checks `CREATE SEMANTIC VIEW` DDL and Cortex Analyst YAML against compiler and governance invariants (`SV_INVALID_TOP_LEVEL_WHERE`, `SV_INCOMPLETE_COMPOSITE_KEY`, `SV_SELF_REFERENTIAL_RELATIONSHIP`, `SV_RELATIONSHIP_CYCLE`, `SV_UNKNOWN_COLUMN`, `SV_NON_ADDITIVE_RATIO_AVERAGING`, `SV_DROPPED_ELIGIBILITY_FILTER`, `SV_METADATA_PII_LEAK`).

## License

Copyright (c) 2026 Chris Cholette. All Rights Reserved.

Distributed selectively under the **Authorized Recipient License** — see [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE). No redistribution, sublicensing, or external publication is permitted without prior written permission from Chris Cholette.


