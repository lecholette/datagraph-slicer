# From `codegraph-slicer` to `datagraph-slicer`: Architectural Reflections, Ecosystem Gap Analysis, and Design Brief for Claude Fable 5.2

**Date**: November 10, 2026  
**Repository**: `/Users/chrischolette/interface/originals/datagraph-slicer` (branched off `codegraph-slicer` `main`)  
**Target Design Reviewer**: Claude Fable 5.2 (`claude-fable-5-2`, `--effort high`)

---

## 1. Executive Summary & Core Thesis

Modern enterprise data warehouses (Snowflake, BigQuery, Databricks), transformation layers (`dbt`), and semantic AI agents (Snowflake Cortex Analyst, Cortex Agents, Claude/Codex Text-to-SQL copilots) suffer from the exact same context-bloat and structural-blindness bottleneck that plagued software engineering agents prior to [`codegraph-slicer`](file:///Users/chrischolette/interface/originals/codegraph-slicer):

1. **The Semantic Context Tax (`20,000+` Tokens per Turn)**:
   Enterprise data teams maintain dozens of wide dbt marts and massive Snowflake Semantic Views (`SV_FINANCE_*.sql` or Cortex Analyst `.yaml` models). Passing 7 monolithic Semantic Views (`20,000+` tokens of DDL, dimensions, measures, synonyms, and sample values) into an LLM or Cortex Analyst causes cross-view column bleed, join-path hallucinations, and latency spikes—forcing teams onto slow, expensive frontier tiers for routine analytical queries.
2. **Silent Wrong Numbers (The Data Equivalent of Uncaught Runtime Exceptions)**:
   In software engineering, if an LLM hallucinates a method name or wrong parameter type, the compiler or test suite fails loudly (`AttributeError`, `TypeError`). In SQL and enterprise analytics, **failures are silent**:
   - Summing a non-additive ratio (`SUM(nrr)` instead of `SUM(p2_arr_usd) / SUM(p1_arr_usd)`),
   - Joining two tables across mismatched grains (e.g., `month_end_date` vs. `booking_transaction_id`, causing a 4x row fan-out), or
   - Omitting a canonical recognition filter (`WHERE booking_status != 'VOIDED' AND recognition_date IS NOT NULL`)
   all produce **syntactically valid SQL that executes cleanly in Snowflake** and returns a plausible-looking wrong number (e.g., a \$1.2M variance between the booking mart and NetSuite).
3. **Manual Root-Cause Analysis (RCA) & Blind PR Merges**:
   When a finance or investor-relations metric diverges between two marts, engineers spend hours manually tracing column transformations, CTE join keys, and `WHERE` predicates across 5+ dbt models. And when an engineer modifies a ledger column in a PR, they cannot deterministically see in `< 2` seconds locally which downstream Semantic Views, Cortex Agents, and ThoughtSpot/Streamlit liveboards will break, or whether a metric denominator silently drifted.

**Core Thesis**: By translating the battle-tested static graph engine of `codegraph-slicer` (SQLite transactional snapshot store, personalized PageRank `map`, `<25ms` structural `route`, token-budgeted XML `slice`, intraprocedural/inter-CTE `flow`, transitive `impact`, and base-vs-head `delta`) from code ASTs (`Python`/`Java`/`TS`) to **Data & Semantic ASTs (`dbt manifest.json` + `sqlglot` SQL AST + Snowflake Semantic Views / Cortex YAML)**, we create **`datagraph-slicer`**—turning RRSI (Repository-Relative Structural Intelligence) into a deterministic, sub-second data infrastructure pipeline.

---

## 2. Why Hasn't This Happened Yet? The 4-Silo Ecosystem Fragmentation

Every primitive required for `datagraph-slicer` already exists in open source, making it surprising that no unified tool exists. A survey of the 2026 data ecosystem reveals why: capabilities have been fragmented across four non-overlapping product categories, each stopping one step short of deterministic LLM context slicing and pre-commit static metric governance.

| Ecosystem Silo | Representative Tools | What They Do Well | Why They Miss `datagraph-slicer` |
| :--- | :--- | :--- | :--- |
| **1. SQL AST & Column Lineage Libraries** | [SQLGlot](https://github.com/tobymao/sqlglot), [SQLLineage](https://github.com/reata/sqllineage), [dbt-colibri](https://github.com/b-ned/dbt-colibri) | Parse dialect-specific SQL ASTs (`dialect="snowflake"`) and compute column-level lineage (`sqlglot.lineage`) across CTEs and joins. | Stop at in-memory Python DAG objects or static HTML human visualizers. Zero PageRank centrality, zero token-budgeted `<xml>` prompt slicing, and no semantic invariant or Verified Query Repository (VQR) awareness. |
| **2. dbt PR & Transformation Frameworks** | [Recce](https://github.com/DataRecce/recce), [SQLMesh](https://github.com/SQLMesh/sqlmesh), [dbt-osmosis](https://github.com/z3z1ma/dbt-osmosis) | Compare dbt `manifest.json` states, run virtual data diffs, and render interactive lineage UIs (`recce server`, `sqlmesh ui`). | Built for interactive browser review or full warehouse execution—not a stateless, `< 2s` CLI (`slice`, `flow`, `delta`) that emits a 400-token `<semantic_slice>` for an agent or gates GitHub Actions CI on metric formula drift without warehouse credentials. |
| **3. Enterprise Data Catalogs & Observability** | [Select Star](https://www.selectstar.com/), [Atlan](https://atlan.com/), [DataHub](https://datahubproject.io/), [Monte Carlo](https://www.montecarlodata.com/) | Track warehouse-to-BI blast radius (ThoughtSpot, Tableau, Looker, Streamlit) by polling Snowflake `ACCOUNT_USAGE`. | Heavyweight cloud SaaS platforms that reflect *yesterday's production query logs*. Cannot run offline in `< 2s` against an uncommitted git working tree before a PR is pushed. |
| **4. Semantic Layers & Text-to-SQL Routers** | [Snowflake Cortex Analyst](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-analyst), [dbt MetricFlow](https://docs.getdbt.com/docs/build/about-metricflow), [WrenAI](https://github.com/Canner/WrenAI) | Define governed measures, dimensions, relationships, and verified queries in YAML or `CREATE SEMANTIC VIEW` DDL. | **Coarse view-level routing, not subgraph slicing.** Snowflake's official scaling pattern is manually splitting schemas into domain views (`< 10` tables each) and hoping an LLM router picks the right view, rather than slicing a single metric's exact subgraph (`<target_measure>` + `<upstream_dependencies>` + `<verified_queries>`). |

---

## 3. Why `datagraph-slicer` Is Statically Richer Than `codegraph-slicer`

In `codegraph-slicer`, general-purpose programming languages introduce fundamental static-analysis boundaries: `flow.py` must conservatively refuse dynamic dispatch, `await`, `yield`, higher-order lambdas, runtime reflection, and complex aliasing.

By contrast, **compiled dbt SQL + `manifest.json` + Snowflake Semantic View DDL (`CREATE SEMANTIC VIEW`) is a pure, declarative, statically resolvable dataflow DAG**:
1. **Zero Dynamic Dispatch or Reflection**: Every `FROM`, `JOIN`, CTE (`WITH cte AS (...)`), `WHERE` filter, `GROUP BY` grain, and `SUM(...) / SUM(...)` aggregation is explicitly declared in the SQL AST once Jinja `{{ ref('...') }}` and `{{ source('...', '...') }}` macros are resolved.
2. **Exact Column-Level Def-Use Chains**: In SQL, a CTE or SELECT projection is a pure assignment (`target_col = f(source_col_1, source_col_2)`), a `JOIN ... ON` clause is a structural coupling edge with explicit cardinality/grain semantics, and a `WHERE` or `HAVING` predicate is a deterministic row-survival guard (the data analog of a `CONTROL_DEP` branch in `flow.py`).
3. **Explicit Semantic Invariants**: Semantic views and dbt `schema.yml` metadata explicitly declare metric formulas, table grains (`primary_key` / `unique` tests / `grain`), PII policy tags (`meta.pii`, Snowflake masking policies), and Verified Queries (`verified_queries`).

---

## 4. The 1:1 Architectural Mapping: `codegraph-slicer` $\longrightarrow$ `datagraph-slicer`

| Component | `codegraph-slicer` (Code) | `datagraph-slicer` (Warehouse, dbt & Semantic Layer) |
| :--- | :--- | :--- |
| **Graph Nodes (`symbols` / `nodes`)** | `module`, `class`, `function`, `method`, `type` | `source`, `model` (table/view), `cte`, `column`, `semantic_view`, `measure` (metric), `dimension`, `verified_query`, `exposure` (BI/Agent) |
| **Graph Edges (`edges`)** | `CALLS`, `IMPORTS`, `INHERITS`, `USES_TYPE`, `DEFINES`, `TESTS` | `REFS`, `SOURCES`, `JOINS_TO`, `PROJECTS_COLUMN`, `AGGREGATES_COLUMN`, `FILTERS_COLUMN`, `EXPOSES`, `VERIFIES_METRIC`, `TESTS_DATA` |
| **Index Engine (`sync`)** | Python `ast` + Tree-sitter (`Java`/`TS`/`JS`) $\to$ SQLite | dbt `manifest.json` + uncompiled/compiled `.sql` (`sqlglot` AST) + `schema.yml` + Snowflake `SV_*.sql` / Cortex `.yaml` $\to$ SQLite |
| **Repo Orientation (`map` & `route`)** | PageRank over symbol call/import graph + 4-axis task router | PageRank over mart/semantic centrality + `<25ms` metric/domain anchor localization & token budget recommendation |
| **Bounded Context (`slice`)** | `<types_and_schemas>`, `<target_implementations>`, `<callers>` | `<semantic_slice>`: `<target_measure>` (formula, grain, `<critical_invariant>`), `<dimensions>`, `<upstream_dependencies>`, `<verified_queries>` |
| **Flow Tracing (`flow`)** | Intraprocedural CFG + `DATA_DEP` / `CONTROL_DEP` def-use chains | Inter-model & intra-model CTE column lineage + row-filtering predicates (`WHERE` / `JOIN` conditions where rows drop out between marts) |
| **Blast Radius (`impact`)** | Transitive backward caller reachability (`--max-depth`, `--max-nodes`) | Transitive upstream/downstream reachability across dbt staging/marts, Semantic Views (`SV_FINANCE_*`), Cortex Agents, and ThoughtSpot/Streamlit liveboards |
| **Delta Audit (`delta`)** | Base-vs-head symbol diff, import cycles, layer violations, test gaps | Metric formula/denominator drift, grain changes, dropped `WHERE` filters, circular `ref()` cycles, layer violations (`staging` $\leftarrow$ `mart`), and unmasked PII columns |

---

## 5. Target Reference Workload: the enterprise data warehouse (`dbt_warehouse` + `SV_FINANCE_*`)

Our implementation and test suite must support both arbitrary dbt/SQL workspaces and a rich, realistic reference workload (`examples/acme_warehouse`) modeling the analytics engineer's Global Data Warehouse (`dbt_warehouse`) and Snowflake Cortex Semantic Views (`sv_finance_*.sql`):

### Command 1: `datagraph-slicer sync`
```bash
datagraph-slicer sync examples/acme_warehouse --db /tmp/warehouse.sqlite
```
Indexes the dbt project (`manifest.json` and/or `models/**/*.sql` + `schema.yml`), Snowflake semantic views (`semantic_views/sv_finance_*.sql` and Cortex YAML), and BI/Agent exposures (`exposures.yml`) into a local SQLite database in `< 2` seconds, with SHA-256 incremental caching and `StaleSnapshotError` protection.

### Command 2: `datagraph-slicer slice --metric nrr --format xml --max-tokens 800`
Instead of passing all 7 Semantic Views (`20,000+` tokens) to Snowflake Cortex or an LLM agent, slices only the bounded semantic subgraph for `nrr`:
```xml
<semantic_slice metric="nrr" domain="investor_relations" tokens="...">
  <target_measure name="nrr" grain="report_month, hierarchy">
    <formula>SUM(p2_arr_usd) / SUM(p1_arr_usd)</formula>
    <critical_invariant>Never sum Core Platform NRR + Add-On NRR for Consolidated; ratio of sums only.</critical_invariant>
  </target_measure>
  <dimensions>
    <dimension name="report_month" type="DATE" expr="SV_FINANCE_IR.month_end_date" />
    <dimension name="hierarchy" type="VARCHAR" expr="SV_FINANCE_IR.business_unit_hierarchy" />
  </dimensions>
  <upstream_dependencies>
    <view name="SV_FINANCE_IR" grain="month_end_date, hierarchy" />
    <table name="BASE_NRR_COHORTS" key="dim_customer_id, month_end_date" />
  </upstream_dependencies>
  <verified_queries>
    <query question="May 2026 Consolidated NRR">SELECT SUM(p2_arr_usd) / NULLIF(SUM(p1_arr_usd), 0) AS standalone_nrr FROM SV_FINANCE_IR WHERE month_end_date = '2026-05-31' AND hierarchy = 'Standalone';</query>
  </verified_queries>
</semantic_slice>
```

### Command 3: `datagraph-slicer flow --metric revenue_usd --from mart --to netsuite` (RCA Engine)
Answers *"Why is June revenue \$1.2M lower in the booking mart than in NetSuite?"* in milliseconds by tracing column-level transformations and row-filtering predicates across CTEs and models from `fact_order_fulfillment_revenue` (or `SV_ORDER_REVENUE`) to `SV_ERP_GL`, pinpointing:
- Exact column projection/aggregation transformations (`gross_booking_fee_usd * fx_rate`),
- Exact `JOIN` keys and join types (`INNER JOIN dim_customer` vs `LEFT JOIN`), and
- Exact `WHERE` / filter divergences (e.g., `WHERE booking_status != 'VOIDED' AND recognition_date IS NOT NULL` present in the booking mart vs. `gl_account_type = 'REVENUE'` including unvoided pending accruals in NetSuite).

### Command 4: `datagraph-slicer impact --table dbt_warehouse.fact_subscription_ledger_revenue`
Before merging a PR altering a ledger column or model, deterministically reports:
- **Upstream dependencies**: 3 upstream dbt staging models (`stg_stripe_charges`, `stg_usage_settlements`, `stg_fx_rates`)
- **Downstream dbt models & Semantic Views**: 2 downstream semantic views (`SV_ORDER_REVENUE`, `SV_LEDGER_REVENUE`)
- **Downstream AI Agents**: 1 Cortex Agent (`FINANCE_ANALYST_AGENT`)
- **Downstream BI Liveboards**: 14 ThoughtSpot/Streamlit liveboards

### Command 5: `datagraph-slicer delta --base-db /tmp/base.sqlite --head-db /tmp/head.sqlite`
Runs in GitHub Actions CI (`acme-corp/data-warehouse`) to detect breaking semantic and schema changes between revisions:
- **Metric formula / denominator drift**: e.g., altering `nrr` denominator from `SUM(p1_arr_usd)` to `SUM(total_arr_usd)` or dropping `NULLIF`,
- **Grain & filter drift**: changing a table's grain key or dropping a required `WHERE booking_status != 'VOIDED'` filter,
- **Structural DAG violations**: introducing a circular dbt `ref()` cycle or forbidden layer dependency (e.g., `staging` referencing `mart`),
- **Governance / PII drift**: introducing or exposing an unmasked PII column (`customer_ssn`, `cardholder_email`, `raw_pan`) into a semantic view or mart without a masking policy.

---

## 6. Design Questions for Claude Fable 5.2 (`claude-fable-5-2`)

Please review this reflections packet and the existing `codegraph-slicer` architecture in this repository (`codegraph_slicer/store.py`, `slicer.py`, `pagerank.py`, `router.py`, `flow.py`, `delta.py`, `cli.py`) and produce a comprehensive, implementation-ready architectural specification (`docs/fable_5_2_datagraph_slicer_design.md`) addressing:

1. **Unified DataGraph SQLite Schema & Anchor Grammar**:
   - How should `files`, `symbols` (or `nodes`), `edges`, and data-specific metadata (formulas, grains, invariants, predicates, PII tags, verified queries) be stored in SQLite so we preserve `codegraph-slicer`'s sub-second incremental `sync`, `StaleSnapshotError` guarantees, and PageRank/slicer speed?
   - Define the canonical anchor resolution grammar supporting `--metric <name>`, `--table <name>`, `--view <name>`, and positional anchors (`metric:nrr`, `view:SV_FINANCE_IR`, `model:dbt_warehouse.fact_subscription_ledger_revenue`, `col:fact_order_fulfillment_revenue.revenue_usd`).
2. **Multi-Format Static Ingestion Pipeline (`dbt` + `sqlglot` + Snowflake Semantic Views / YAML)**:
   - How should the parser cleanly unify (a) compiled `target/manifest.json` when available, (b) raw uncompiled dbt `.sql` files containing Jinja `{{ ref('...') }}`, `{{ source('...', '...') }}`, and `{{ config(...) }}` plus `schema.yml` / `exposures.yml`, and (c) Snowflake `CREATE [OR REPLACE] SEMANTIC VIEW` DDL (`.sql`) and Cortex Analyst Semantic Model `.yaml` files?
   - How should CTE-level and column-level lineage be extracted deterministically so both `slice` and `flow` work without requiring a live Snowflake connection?
3. **Token-Budgeted `<semantic_slice>` Packaging & `route` / `map` Mechanics**:
   - Specify the exact XML, JSON, and Markdown schemas for `slice` (including `<semantic_slice>`, `<target_measure>`, `<critical_invariant>`, `<dimensions>`, `<upstream_dependencies>`, `<verified_queries>`), `map`, and `route`, including exact token estimation and deterministic truncation when `--max-tokens` is tight.
4. **Cross-Model & Cross-CTE `flow` RCA Algorithm**:
   - Specify the exact algorithm for `datagraph-slicer flow --metric <m> --from <src> --to <dst>` (as well as single-anchor backward/forward column lineage): how it traverses upstream/downstream models and CTEs, extracts column transformation expressions (`SELECT ... AS col`), identifies `JOIN` keys/types, and diffs or highlights `WHERE` / `HAVING` filters where rows drop out between two marts or semantic views.
5. **Semantic & Schema `delta` Audit Rules**:
   - Specify the exact detection rules and output contract for `datagraph-slicer delta` (`metric_drift`, `grain_changes`, `dropped_filters`, `pii_exposures`, `new_cycles`, `boundary_violations`, `untested_modified_models`).
