---
name: datagraph-slicer
description: >-
  Static data warehouse, dbt, and Snowflake Semantic View graph slicer: sync, map, route, slice, flow, impact,
  validate, scaffold, and delta. Use for structural, lineage, and semantic questions about SQL (.sql), dbt models,
  DDL schemas (DDL.csv), Snowflake CREATE SEMANTIC VIEW definitions, and Cortex Analyst YAML (.yaml/.yml):
  which tables/views answer a metric query, how a column or WHERE filter flows through CTEs, multi-fact fan-out
  (chasm) risks, non-additive ratio formulas, downstream BI/Agent blast radius, Semantic View / Cortex YAML compiler
  validation, or PR metric-drift and PII checks.
  Pairs with `codegraph-slicer` to find the application code that queries a table or model (link by table name).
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

# 2. Route a natural-language task or analytics question to top candidate anchors + recommended command (<25ms)
datagraph-slicer route --prompt "Calculate uninsured bank asset percentage for institutions over 10B" \
  --db "$GRAPH"

# 3. Slice specific tables, dbt models, or Semantic View measures within a token budget
datagraph-slicer slice --db "$GRAPH" SV_FINANCE_IR.nrr fact_order_fulfillment_revenue \
  --format hybrid --max-tokens 2000
```

## Routing Precedence (When to Slice vs. Read SQL Directly)

1. **Always Index & Route First (`sync` + `route` or `map`)**:
   - Before running `find`, `grep`, or reading raw `.sql` / `DDL.csv` files in a warehouse or `dbt` repository (`>= 10` models/tables or any `DDL.csv` / Semantic View directory), run `datagraph-slicer sync . --db "$GRAPH"` followed by `datagraph-slicer route --prompt "<task prompt>" --db "$GRAPH"`.
   - `route` returns resolved candidate anchors and the recommended `slice`/`flow`/`impact` command.
2. **Use `<semantic_slice>` Instead of Dumping Full Schemas**:
   - Never dump an entire `DDL.csv` or read 20+ staging/intermediate `dbt` `.sql` files into context.
   - `<semantic_slice>` automatically computes foreign-key Steiner join bridges between target tables, extracts `<critical_invariant>` guards (such as `non_additive_ratio` and `NONDETERMINISTIC_LIMIT_TIE`), and includes `<sql_definition>` for target views/models.
   - Read the slice's `<coverage>` block before trusting it as complete. `frontier` names models just past the slice (2 upstream hops, no downstream), `unresolved` lists `ref()`s, tables, undeclared sources, unrendered macros, and unbound columns with name-matched candidates (hints, not facts), `incomplete` flags Jinja placeholder columns (shown as `1`), `SELECT *` from upstream, and SQL too long to embed, `anchor_fallbacks` says when an anchor resolved to something other than what you asked, and `next` gives ready-to-run anchors. `--no-coverage` omits it.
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
  datagraph-slicer route --prompt "<question or dbt ticket>" --db "$GRAPH"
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
  datagraph-slicer flow <model_or_measure_anchor>.<col_name> --direction backward --db "$GRAPH"

  # Compare two pipelines to pinpoint exact WHERE filter or formula divergences:
  datagraph-slicer flow --metric <metric_name> --from <pipeline_a> --to <pipeline_b> --db "$GRAPH"
  ```
- **Downstream BI / Cortex Agent / Semantic View blast radius (`impact`)**:
  ```bash
  datagraph-slicer impact <table_or_column_anchor> --db "$GRAPH"
  ```
- **Offline Snowflake Semantic View & Cortex YAML compiler + governance check (`validate`)**:
  ```bash
  datagraph-slicer validate path/to/view.sql --db "$GRAPH"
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

## Working with codegraph-slicer (data ↔ code links)

`codegraph-slicer` is the sister tool for application code (Python, Java, TypeScript, JavaScript, C#, Go, Rust). Use both when a task crosses the boundary between warehouse objects and the code that queries them, such as renaming or retyping a column, changing a model's grain, deprecating a table, or tracing a wrong number back through the service that serves it.

**The link is the table or model name, and neither tool follows it.** `impact` here stops at dbt models, Semantic Views, Cortex Agents, and liveboards; it doesn't see application code that queries the table. `codegraph-slicer` doesn't parse SQL inside string literals, so it can't find those callers from the table name either. You bridge the two by hand:

- **Data → code** (a table, model, or column is changing): run `datagraph-slicer impact <model> --db "$DATAGRAPH_DB"` for the warehouse side, then `grep -rnw '<model_name>' --include='*.py' --include='*.java' --include='*.ts' --include='*.js' --include='*.cs' --include='*.go' --include='*.rs' .` for the model and every downstream model `impact` lists (also the schema-qualified name and any ORM model/class mapped to the table). Run `codegraph-slicer impact <anchor> --db "$CODEGRAPH_DB" --max-depth 3` on each enclosing function for transitive callers; one `slice` only shows direct callers. For ORM models, `codegraph-slicer slice <ModelClass>` prints `<data_contracts>` with the mapped table name (JPA, SQLAlchemy; EF Core, gorm, diesel/sqlx from v0.3.19).
- **Code → data** (a function issues SQL or calls an ORM model): take the table names from the code slice, then `datagraph-slicer slice <table> --db "$DATAGRAPH_DB" --format xml` for grain, keys, and invariants, or `datagraph-slicer flow <model>.<col> --direction backward --db "$DATAGRAPH_DB"` for column lineage.
- **Keep two databases.** Each tool has its own schema; never point both at one SQLite file. Use `CODEGRAPH_DB` and `DATAGRAPH_DB`, and run both `sync`s from the same repo root so paths line up.
- **PRs that touch both sides:** run this tool's `delta --fail-on breaking` for metric drift, dropped filters, and PII, and `codegraph-slicer delta` for code structure. Neither one covers the other's side.
- **State the gap when you cite results.** A grep for a table name misses dynamically built SQL, ORMs that derive table names, and views with other names. An empty grep doesn't prove nothing in the code depends on the table.
