# datagraph-slicer

**Static data warehouse, `dbt`, and Snowflake Semantic View graph slicer for AI agents, data engineers, and CI pipelines.**

`datagraph-slicer` builds a fast (`<50ms`), deterministic SQLite graph of your data warehouse (`dbt` SQL/Jinja models, DDL schemas, Snowflake `CREATE SEMANTIC VIEW` definitions, Cortex Analyst YAML models, and BI exposures) and exposes bounded XML context slices (`slice`), task routing (`route`), column-level CTE lineage (`flow`), downstream blast-radius (`impact`), semantic view validation (`validate`), and pre-commit metric-drift checks (`delta`).

---

## 1. Why Use `datagraph-slicer`?

When AI coding agents or analysts work against real enterprise data warehouses (50–500+ tables, multi-hop `dbt` staging/intermediate/mart layers, and Snowflake Semantic Views), dumping full schemas or letting agents `grep` raw SQL fails in two ways:
1. **Context Overload & Token Burn**: Agents burn thousands of tokens reading irrelevant tables, hallucinate join paths across 100+ DDL files, and time out on multi-step lineage tasks.
2. **Silent Semantic Bugs**: Even when a query *parses* and *executes*, it frequently returns subtly wrong numbers due to **1:N fan-out (chasm) traps**, **averaging non-additive ratios**, **dropping staging/CDC eligibility filters** (`_fivetran_deleted = FALSE`, `status = 'SETTLED'`), or **non-deterministic `LIMIT 1` tie-breaking**.

### Proven Impact Across 4 Enterprise Benchmarks (2026)

| Benchmark Suite | Baseline (`pass@1`) | With `datagraph-slicer` (`pass@1`) | With 2-Shot Validator Repair (`pass@2`) | Context Token Reduction |
| :--- | :---: | :---: | :---: | :---: |
| **Hardest Enterprise Data Suite** (`Spider 2.0-Snow` + `ade-bench` + `SpotIt` Chasm Trap across Haiku 5.5, Sonnet 5.5, `gpt-6-astra`) | `12 / 18` (`66.7%`) | **`17 / 18` (`94.4%`)** | **`18 / 18` (`100.0%`)** | **`-63.6%`** (`4,933` $\rightarrow$ `1,795` tok) |
| **DB $\rightarrow$ Snowflake Semantic View & Cortex Migration** (`M01`–`M06` across 4 models) | `13 / 24` (`54.2%`) | **`24 / 24` (`100.0%`)** | **`24 / 24` (`100.0%`)** | **`-55.2%`** (`1,092` $\rightarrow$ `489` tok) |
| **Semantic Layer Metric SQL Synthesis** (`full_catalog` vs. `datagraph_slice` across 4 models) | `15 / 20` (`75.0%`) | **`20 / 20` (`100.0%`)** | — | **`-96.7%`** (`5,582` $\rightarrow$ `182` tok) |
| **`dbt-labs/ade-bench` Warehouse Engineering** (`helixops_saas` across 4 models) | `22 / 24` (`91.7%`) | **`23 / 24` (`95.8%`)** | — | **`-25%` to `-43%` fewer turns & tokens** |

---

## 2. What Problems Does It Solve?

| Failure Mode | What Goes Wrong Without `datagraph-slicer` | How `datagraph-slicer` Solves It |
| :--- | :--- | :--- |
| **1. Multi-Fact Chasm & Fan-Out Traps** | Joining two 1:N child fact tables (`FACT_ORDERS` + `FACT_PAYMENT_ATTEMPTS`) in one `SELECT` multiplies `SUM(order_amount)` by the number of payment retries per order. | `slice` and `flow` compute foreign-key cardinality and Steiner join bridges; `validate` blocks cross-table additive expressions (`SV_MULTI_FACT_FANOUT_RISK`) before execution. |
| **2. Non-Additive Ratio Averaging** | Models compute `AVG(customer_nrr)` or sum cohort percentages instead of `SUM(retained_arr) / NULLIF(SUM(starting_arr), 0)`. | `ingestor` AST-classifies every formula as `additive`, `semi_additive`, or `non_additive_ratio` and injects `<critical_invariant>` guards into `<semantic_slice>`. |
| **3. Dropped Staging / CDC Eligibility Filters** | When migrating legacy views to `dbt` or Snowflake Semantic Views, agents drop `WHERE _fivetran_deleted = FALSE`, `is_voided = 0`, or `status = 'CAPTURED'`—or put an illegal top-level `WHERE` on `CREATE SEMANTIC VIEW`. | Extracts `mandatory_where` predicates from legacy SQL and verifies via AST conjunctive coverage (`validate`) that every eligibility predicate survives inside governed `CASE WHEN` facts/metrics. |
| **4. Undocumented `LIMIT 1` Tie-Breaking Drift** | Leaderboard/cohort `dbt` models using `ORDER BY score DESC LIMIT 1` return arbitrary rows on ties or miss sibling columns when refactored to `RANK() = 1`. | Automatically detects non-deterministic `ORDER BY ... LIMIT N` patterns (`NONDETERMINISTIC_LIMIT_TIE`) and includes the full `<sql_definition>` for affected models. |
| **5. Warehouse Schema Overload (100+ Tables)** | Passing an entire Snowflake schema (`DDL.csv` + JSON samples) exceeds prompt budgets and causes models to pick wrong tables or invent columns. | `route` + `slice` use Personalized PageRank, FK-Steiner trees, and column-stem matching to prune 9,000+ token schemas down to a `1,000–2,000` token `<semantic_slice>` containing only the exact target tables, join keys, and sample rows. |
| **6. Unmasked PII & Breaking Metric Drift in PRs** | A staging change silently alters a downstream CFO metric denominator or exposes raw `email` / `ssn` / `tax_id` in Cortex Analyst `verified_queries`. | `delta` and `validate` audit PR diffs offline in `<50ms` for formula/grain drift, circular `ref()` cycles, forbidden layer imports, and unmasked PII (`SV_METADATA_PII_LEAK`). |

---

## 3. How to Use It

### Installation

From the pre-built wheel (`Python >= 3.12`):
```bash
uv pip install datagraph_slicer-0.1.0-py3-none-any.whl
datagraph-slicer --version
```
Or from source:
```bash
uv pip install -e ".[test,bench]"
```

### Core CLI Workflow

#### Step 1: Index a Warehouse or `dbt` Project (`sync`)
Parses `dbt` SQL/Jinja models, `schema.yml`, raw Snowflake `DDL.csv` / `.sql` schemas, `CREATE SEMANTIC VIEW` files, and Cortex Analyst `.yaml` files into `.datagraph/graph.sqlite`:
```bash
datagraph-slicer sync /path/to/warehouse
```

#### Step 2: Route a Natural-Language Task & Extract a Bounded Slice (`route` / `slice`)
Give an AI agent or analyst the exact `<semantic_slice>` needed to answer a question or complete a `dbt` ticket:
```bash
# Route a natural-language question or ticket to the top candidate anchors + XML slice:
datagraph-slicer route "Calculate uninsured bank asset percentage for institutions over 10B" \
  --project-root /path/to/warehouse

# Or slice specific anchors directly with a strict token budget:
datagraph-slicer slice SV_FINANCE_IR.nrr --format xml --max-tokens 800
```

#### Step 3: Trace Column-Level Lineage & Filter Divergences (`flow`)
Trace where a column or metric comes from across CTEs, staging models, and marts, or compare why two pipelines disagree:
```bash
# Backward column-level lineage through CTEs and upstream tables:
datagraph-slicer flow SV_ERP_GL.revenue_usd --direction backward

# Compare why two marts produce different numbers for the same metric:
datagraph-slicer flow --metric revenue_usd --from mart --to netsuite
```

#### Step 4: Check Downstream Blast Radius Before Changing a Table (`impact`)
See every downstream `dbt` mart, Snowflake Semantic View, Cortex Agent, and BI dashboard affected by a table or column change:
```bash
datagraph-slicer impact stg_erp_gl_entries
```

#### Step 5: Scaffold & Validate Snowflake Semantic Views / Cortex YAML (`scaffold` & `validate`)
Migrate legacy SQL views into governed Snowflake Semantic Views and verify 100% compiler + grain + PII compliance offline:
```bash
# Generate a <migration_slice> with candidate tables, composite PKs, and mandatory filters:
datagraph-slicer slice v_legacy_revenue_kpis --purpose migration

# Deterministically validate CREATE SEMANTIC VIEW DDL or Cortex Analyst YAML:
datagraph-slicer validate semantic_views/sv_order_revenue.sql --legacy-view models/v_legacy_revenue_kpis.sql
datagraph-slicer validate semantic_views/cortex_finance_model.yaml
```

#### Step 6: Block Breaking Metric Drift in CI (`delta`)
Run in pre-commit or GitHub Actions to fail PRs that silently alter metric denominators, drop `WHERE` filters, introduce cycles, or leak PII:
```bash
datagraph-slicer delta --base origin/main --head HEAD --workspace . --fail-on breaking
```

#### Semantic View, Helper View & Optional Physical Schema Catalog Validation
Semantic view extraction handles multiple statements and statically renders supported dbt templates. Simple `CREATE VIEW ... AS SELECT` helper views in the same file are indexed, including known projections and resolved upstream edges. Unresolvable templates, unsupported helper queries, and ambiguous helper names are diagnosed rather than guessed. Wildcards and opaque rendering make a schema incomplete: validation reports `SV_INCOMPLETE_COLUMNS` and never treats an absent indexed column as proof that the column is missing. A simple single-table wildcard can inherit known upstream columns, but that does not prove the full schema.

`ai_assets_location` is represented by symbolic target identifiers, and `ai_assets_grants` is omitted from analysis. This is not dbt compilation or deployment verification: target-dependent branches are evaluated with a static target. Validate compiled SQL and supply complete physical schemas for authoritative checks. Re-run `sync` after upgrading: extractor-version changes trigger a rebuild (`StaleSnapshotError`) even when source files have not changed.

`validate --schema-catalog catalog.json --target-database GDWH --target-schema AI_ASSETS view.sql --db graph.sqlite` uses an explicitly supplied Snowflake column snapshot. Catalog entries match exact fully qualified names, never just a table's leaf name. The target flags resolve symbolic AI-asset locations only; they do not select dbt target branches or compile dbt. A catalog older than 24 hours is rejected unless `--allow-stale-catalog` is explicitly specified; either way, validation emits its provenance. `complete: true` asserts each included relation has its complete column list, not that the catalog covers all relations.

```json
{
  "schema_version": 1,
  "complete": true,
  "captured_at": "2026-11-19T20:32:15Z",
  "source": "Snowflake INFORMATION_SCHEMA.COLUMNS; query ID ...",
  "relations": {"GDWH.AI_ASSETS.VW_EXAMPLE": ["ID", "AMOUNT"]}
}
```

Route syntax: `datagraph-slicer route --prompt "your question" --db /path/to/graph.sqlite`. Run `slice` on the returned anchors separately.

---

## 4. Agent Integration (Claude Code, Cursor & Codex)

The source distribution ships ready-to-use agent skills and rules so **Claude Code**, **Cursor**, **Codex CLI (`codex`)**, and **Antigravity** automatically invoke `datagraph-slicer` on SQL, `dbt`, and Snowflake Semantic View tasks:

| Agent / IDE | Bundled File in Repo / Tarball | Installation Command |
| :--- | :--- | :--- |
| **Claude Code** | [`.claude/skills/datagraph-slicer/SKILL.md`](.claude/skills/datagraph-slicer/SKILL.md) | `mkdir -p ~/.claude/skills/datagraph-slicer && cp .claude/skills/datagraph-slicer/SKILL.md ~/.claude/skills/datagraph-slicer/SKILL.md` |
| **Cursor** | [`.cursor/rules/datagraph-slicer.mdc`](.cursor/rules/datagraph-slicer.mdc) | `mkdir -p /path/to/repo/.cursor/rules && cp .cursor/rules/datagraph-slicer.mdc /path/to/repo/.cursor/rules/` |
| **Codex CLI (`codex`)** | [`AGENTS.md`](AGENTS.md) & [`.claude/skills/datagraph-slicer/SKILL.md`](.claude/skills/datagraph-slicer/SKILL.md) | `mkdir -p ~/.codex/skills/datagraph-slicer && cp .claude/skills/datagraph-slicer/SKILL.md ~/.codex/skills/datagraph-slicer/SKILL.md` (or copy `AGENTS.md` into your warehouse root) |
| **Antigravity** | [`.claude/skills/datagraph-slicer/SKILL.md`](.claude/skills/datagraph-slicer/SKILL.md) | `mkdir -p ~/.gemini/config/skills/datagraph-slicer && cp .claude/skills/datagraph-slicer/SKILL.md ~/.gemini/config/skills/datagraph-slicer/SKILL.md` |

### Running with Codex CLI or Claude Code Headless

```bash
# Codex CLI (automatically reads AGENTS.md / ~/.codex/skills/datagraph-slicer/SKILL.md):
codex exec "Use datagraph-slicer to trace revenue_usd lineage and validate semantic_views/sv_order_revenue.sql"

# Claude Code CLI (automatically loads ~/.claude/skills/datagraph-slicer/SKILL.md):
claude -p "Use datagraph-slicer to route and write the SQL query for uninsured bank assets over 10B"
```

---

## Architectural & Benchmark Docs

- **Hardest Enterprise Data Benchmarks Report (2026)**: [`docs/hardest_data_benchmarks_report_2026.md`](docs/hardest_data_benchmarks_report_2026.md)
- **Multi-Model A/B Benchmark Results (`ade-bench` & `semantic-slice`)**: [`docs/multi_model_benchmark_results_2026.md`](docs/multi_model_benchmark_results_2026.md)
- **Codex Astra (`gpt-6-astra`) MySQL $\rightarrow$ dbt $\rightarrow$ Snowflake Semantic Views $\rightarrow$ Cortex Plan**: [`docs/codex_astra_mysql_dbt_snowflake_cortex_test_plan.md`](docs/codex_astra_mysql_dbt_snowflake_cortex_test_plan.md)
- **Codex Astra (`gpt-6-astra`) Architectural Overview & Strategic Roadmap**: [`docs/codex_astra_overview_strategic_next_steps.md`](docs/codex_astra_overview_strategic_next_steps.md)
- **arXiv Literature Synthesis (2024–2026)**: [`docs/arxiv_literature_synthesis_2026.md`](docs/arxiv_literature_synthesis_2026.md)
- **System Design Specification**: [`docs/fable_5_2_datagraph_slicer_design.md`](docs/fable_5_2_datagraph_slicer_design.md)

## License

Copyright (c) 2026 Chris Cholette. All Rights Reserved.

Distributed selectively under the **Authorized Recipient License** — see [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE). No redistribution, sublicensing, or external publication is permitted without prior written permission from Chris Cholette.
