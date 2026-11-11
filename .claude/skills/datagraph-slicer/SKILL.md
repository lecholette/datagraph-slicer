---
name: datagraph-slicer
description: >-
  Static data warehouse, dbt, and Snowflake Semantic View graph slicer: sync, map, route, slice, flow, impact,
  validate, scaffold, and delta. Use for structural, lineage, and semantic questions about SQL (.sql), dbt models,
  DDL schemas (DDL.csv), Snowflake CREATE SEMANTIC VIEW definitions, and Cortex Analyst YAML (.yaml/.yml):
  which tables/views answer a metric query, how a column or WHERE filter flows through CTEs, multi-fact fan-out
  (chasm) risks, non-additive ratio formulas, downstream BI/Agent blast radius, Semantic View / Cortex YAML compiler
  validation, or PR metric-drift and PII checks.
---

# datagraph-slicer

Requires `datagraph-slicer` on `PATH` and Python 3.12+. Do not run `pip install` to reinstall `datagraph-slicer`.
Indexes `dbt` SQL/Jinja models (`.sql`), `schema.yml` / `sources.yml`, raw Snowflake `DDL.csv` & `.sql` schemas, Snowflake `CREATE SEMANTIC VIEW` definitions, and Cortex Analyst `.yaml` semantic models.
Full CLI reference: `datagraph-slicer --help` and `datagraph-slicer <command> --help`.

## Quick Start

```bash
# 1. Index the local warehouse / dbt project into a temp SQLite DB (or .datagraph/graph.sqlite)
GRAPH="${DATAGRAPH_DB:-$(mktemp -d)/graph.sqlite}"
datagraph-slicer sync . --db "$GRAPH"

# 2. Route a natural-language task or analytics question to top candidate anchors + bounded XML slice (<25ms)
datagraph-slicer route "Calculate uninsured bank asset percentage for institutions over 10B" \
  --db "$GRAPH" --project-root .

# 3. Slice specific tables, dbt models, or Semantic View measures within a token budget
datagraph-slicer slice --db "$GRAPH" SV_FINANCE_IR.nrr fact_order_fulfillment_revenue \
  --format xml --max-tokens 2000
```

## Routing Precedence (When to Slice vs. Read SQL Directly)

1. **Always Index & Route First (`sync` + `route` or `map`)**:
   - Before running `find`, `grep`, or reading raw `.sql` / `DDL.csv` files in a warehouse or `dbt` repository (`>= 10` models/tables or any `DDL.csv` / Semantic View directory), run `datagraph-slicer sync . --db "$GRAPH"` followed by `datagraph-slicer route "<task prompt>" --db "$GRAPH" --project-root .`.
   - `route` returns both `<routing_plan>` (ranked candidate tables/views/measures) and `<semantic_slices>` (complete with primary keys, join bridges, sample rows, and semantic invariants).
2. **Use `<semantic_slice>` Instead of Dumping Full Schemas**:
   - Never dump an entire `DDL.csv` or read 20+ staging/intermediate `dbt` `.sql` files into context.
   - `<semantic_slice>` automatically computes foreign-key Steiner join bridges between target tables, extracts `<critical_invariant>` guards (such as `non_additive_ratio` and `NONDETERMINISTIC_LIMIT_TIE`), and includes `<sql_definition>` for target views/models.
3. **Use `slice --purpose migration` + `validate` for Snowflake Semantic Views & Cortex YAML**:
   - Before writing `CREATE OR REPLACE SEMANTIC VIEW` DDL or Cortex Analyst YAML from legacy views or `dbt` marts, run:
     ```bash
     datagraph-slicer slice <legacy_view_or_mart> --db "$GRAPH" --purpose migration
     ```
   - After writing the candidate `.sql` or `.yaml`, always run deterministic offline validation before finishing:
     ```bash
     datagraph-slicer validate path/to/semantic_view.sql --db "$GRAPH" --legacy-view path/to/legacy_view.sql
     datagraph-slicer validate path/to/cortex_model.yaml --db "$GRAPH"
     ```

## Commands

- **Index workspace**:
  ```bash
  datagraph-slicer sync /path/to/warehouse --db "$GRAPH"
  ```
- **PageRank warehouse overview**:
  ```bash
  datagraph-slicer map --db "$GRAPH" --max-tokens 1500
  ```
- **Prompt-to-anchor routing + bounded XML slice**:
  ```bash
  datagraph-slicer route "<question or dbt ticket>" --db "$GRAPH" --project-root /path/to/warehouse
  ```
- **Bounded `<semantic_slice>` for 1 or more anchors**:
  ```bash
  datagraph-slicer slice --db "$GRAPH" <anchor1> [<anchor2> ...] --format xml --max-tokens 2000
  ```
- **Migration context slice (`<migration_slice>` with compiler rules, PK/FK relationships, and mandatory filters)**:
  ```bash
  datagraph-slicer slice --db "$GRAPH" <legacy_view_anchor> --purpose migration
  ```
- **Column-level CTE lineage & comparative filter RCA (`flow`)**:
  ```bash
  # Trace backward or forward column lineage through CTEs and staging tables:
  datagraph-slicer flow <model_or_measure_anchor> --column <col_name> --direction backward --db "$GRAPH"

  # Compare two pipelines to pinpoint exact WHERE filter or formula divergences:
  datagraph-slicer flow --metric <metric_name> --from <pipeline_a> --to <pipeline_b> --db "$GRAPH"
  ```
- **Downstream BI / Cortex Agent / Semantic View blast radius (`impact`)**:
  ```bash
  datagraph-slicer impact <table_or_column_anchor> --db "$GRAPH"
  ```
- **Offline Snowflake Semantic View & Cortex YAML compiler + governance check (`validate`)**:
  ```bash
  datagraph-slicer validate path/to/view.sql --db "$GRAPH" [--legacy-view path/to/legacy.sql]
  datagraph-slicer validate path/to/cortex_model.yaml --db "$GRAPH"
  ```
- **Scaffold a governed Snowflake Semantic View (`scaffold`)**:
  ```bash
  datagraph-slicer scaffold <mart_or_view_anchor> --view-name SV_TARGET --db "$GRAPH"
  ```
- **Pre-commit / CI metric drift, dropped filter, cycle & PII gate (`delta`)**:
  ```bash
  datagraph-slicer delta --base origin/main --head HEAD --workspace . --fail-on breaking
  ```

## Critical Semantic Governance Rules (Enforced by `slice` & `validate`)

1. **Multi-Fact Chasm / Fan-Out Prevention (`SV_MULTI_FACT_FANOUT_RISK`)**:
   - Never join two 1:N child fact tables (`FACT_ORDERS` + `FACT_PAYMENT_ATTEMPTS`) directly in a single `SELECT` before aggregating, and never combine columns from two distinct fact grains inside `SUM(a.col + b.col)`. Pre-aggregate each fact table to the shared parent key in separate CTEs first.
2. **Non-Additive Ratios (`SV_NON_ADDITIVE_RATIO_AVERAGING`)**:
   - Ratio metrics (NRR, GRR, margin, conversion rate, uninsured asset share) must be computed as `SUM(numerator) / NULLIF(SUM(denominator), 0)`—never `AVG(ratio)` or `SUM(cohort_ratio)`.
3. **Snowflake Semantic View Clauses & Filter Survival (`SV_INVALID_TOP_LEVEL_WHERE`, `SV_DROPPED_ELIGIBILITY_FILTER`)**:
   - Snowflake `CREATE SEMANTIC VIEW` DDL orders clauses strictly: `TABLES (...) [RELATIONSHIPS (...)] [FACTS (...)] [DIMENSIONS (...)] [METRICS (...)]` and **forbids top-level `WHERE` clauses**. Encode legacy `WHERE` eligibility filters inside `CASE WHEN <filter> THEN <val> END` facts/metrics or governed `dbt` marts.
4. **Relationship Cardinality (`SV_MANY_TO_ONE_RELATIONSHIPS`)**:
   - Every `RELATIONSHIPS` entry must point from `child_alias (fk_cols) REFERENCES parent_alias (pk_cols)` where `parent_alias` declares `PRIMARY KEY (pk_cols)` in `TABLES`, with no self-references or cycles.
5. **PII Governance (`SV_METADATA_PII_LEAK`)**:
   - Never expose unmasked PII (`email`, `ssn`, `tax_id`, `phone`, `ipv4`) in `DIMENSIONS`, `FACTS`, `sample_values`, or `verified_queries`.
