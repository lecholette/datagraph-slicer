# datagraph-slicer

**Static data warehouse, `dbt`, and Snowflake Semantic View graph slicer for coding agents, data engineers, and CI pipelines.**

`datagraph-slicer` builds a fast (`<50ms`), deterministic SQLite graph of your data warehouse—covering `dbt` SQL/Jinja models, `schema.yml` and `sources.yml` metadata, Snowflake `DDL.csv` and `.sql` schemas, MySQL OLTP DDL/migrations, Snowflake `CREATE SEMANTIC VIEW` definitions, Cortex Analyst YAML models, and BI exposures. From that graph, agents and CI pipelines can route natural-language questions (`route`), extract token-budgeted context slices (`slice`), trace column-level CTE lineage (`flow`), inspect downstream blast radius (`impact`), validate semantic definitions offline (`validate`), and block breaking metric drift in pull requests (`delta`).

**`v0.4.1`** · Python 3.12+ · **Snowflake SQL, `dbt` SQL/Jinja, MySQL DDL, Cortex Analyst YAML** · Apache 2.0

---

## Why Use `datagraph-slicer`?

When an AI coding agent or analyst works in a real warehouse (50–500+ tables across multi-hop `dbt` staging, intermediate, and mart layers), letting the agent `grep` raw SQL or dumping full `DDL.csv` schemas into the prompt fails for two distinct reasons:

1. **Context overload hides the right tables and joins.** Reading 20+ staging models and 100+ table definitions burns thousands of tokens before the agent writes a single line of SQL, causing it to miss composite primary keys, pick the wrong mart grain, or hallucinate join paths.
2. **Syntactically valid SQL still produces silently wrong numbers.** A query that parses and executes cleanly can still overcount revenue or break executive metrics through **1:N fan-out (chasm) traps** (joining two child fact tables before aggregating), **non-additive ratio averaging** (computing `AVG(nrr)` instead of `SUM(retained) / NULLIF(SUM(starting), 0)`), **dropped eligibility predicates** (omitting `WHERE _fivetran_deleted = FALSE` or `status = 'SETTLED'` during a view migration), or **undocumented `LIMIT 1` tie-breaking**.

`datagraph-slicer` solves both problems before any warehouse query runs: it prunes irrelevant tables down to a bounded `<semantic_slice>` via Personalized PageRank and foreign-key Steiner trees, while attaching explicit `<critical_invariant>` guards and offline AST validation diagnostics.

```mermaid
flowchart LR
    subgraph Raw["Unconstrained Agent (Raw Schema Dumps)"]
        D1["100+ DDL.csv & dbt SQL files"] --> B1["Context Bloat (5k-10k+ tokens)"]
        B1 --> E1["Wrong Grain, Fan-Out Traps & Dropped WHERE Filters"]
    end

    subgraph Sliced["datagraph-slicer (Deterministic Warehouse Graph)"]
        S1["sync / slice --root / slice --repo"] --> G1["SQLite Lineage, FK & Semantic Graph"]
        G1 --> R1["route + slice (<= 2k tokens, PKs + Steiner Joins + Invariants)"]
        G1 --> V1["validate & delta (Offline Compiler, PII & Drift Gates)"]
    end
```

### Proven Benchmark Impact (2026)

| Benchmark Suite | Baseline (`pass@1`) | With `datagraph-slicer` (`pass@1`) | With 2-Shot Validator Repair (`pass@2`) | Context Token Reduction |
| :--- | :---: | :---: | :---: | :---: |
| **Hardest Enterprise Data Suite** (`Spider 2.0-Snow` + `ade-bench` + `SpotIt` Chasm Trap across Haiku 5.5, Sonnet 5.5, `gpt-6-astra`) | `12 / 18` (`66.7%`) | **`17 / 18` (`94.4%`)** | **`18 / 18` (`100.0%`)** | **`-63.6%`** (`4,933` $\rightarrow$ `1,795` tok) |
| **DB $\rightarrow$ Snowflake Semantic View & Cortex Migration** (`M01`–`M06` across 4 models) | `13 / 24` (`54.2%`) | **`24 / 24` (`100.0%`)** | **`24 / 24` (`100.0%`)** | **`-55.2%`** (`1,092` $\rightarrow$ `489` tok) |
| **Semantic Layer Metric SQL Synthesis** (`full_catalog` vs. `datagraph_slice` across 4 models) | `15 / 20` (`75.0%`) | **`20 / 20` (`100.0%`)** | — | **`-96.7%`** (`5,582` $\rightarrow$ `182` tok) |
| **`dbt-labs/ade-bench` Warehouse Engineering** (`helixops_saas` across 4 models) | `22 / 24` (`91.7%`) | **`23 / 24` (`95.8%`)** | — | **`-25%` to `-43%` fewer turns & tokens** |

---

## How It Works

Each stage of `datagraph-slicer` builds on the previous one so structural facts are extracted once and reused across routing, slicing, validation, and CI:

1. **Static Parsing & Graph Construction (`sync`)**: `ingestor` walks the workspace (rejecting symlinks outside the repository root) and parses `dbt` SQL/Jinja models in a sandboxed Jinja environment, `schema.yml`/`sources.yml`, Snowflake `DDL.csv`/`.sql`, MySQL DDL/migrations (`--dialect mysql` or auto-detected), Snowflake `CREATE SEMANTIC VIEW` DDL (including `WITH EXTENSION` verified queries), and Cortex Analyst YAML. Every model, column, relationship, formula additivity class, mandatory filter, and PII tag is stored in a local SQLite snapshot (`.datagraph/graph.sqlite`) tagged with an `EXTRACTION_VERSION` so upgrades automatically invalidate stale caches.
2. **Graph-Guided Routing & Bounded Slicing (`route` & `slice`)**: Given a natural-language prompt (`route --prompt "..."`) or explicit anchors (`slice`), `datagraph-slicer` scores candidate metrics and models using lexical matching + Personalized PageRank, then induces a connected join graph using FK-Steiner trees. It serializes only the target definitions, join keys, non-additive/filter `<critical_invariant>` warnings, and verified queries within `--max-tokens` (`xml`, `hybrid`, `markdown`, or `json`). On large unindexed repositories or remote GitHub repos, `slice --root` and `slice --repo owner/name` explore only the reachable neighborhood without a full upfront `sync`.
3. **Lineage, Blast Radius, Offline Validation & PR Drift (`flow`, `impact`, `validate`, `delta`)**: `flow` traces backward or forward column expressions across CTEs and compares filter/grain divergences between two pipelines (`--from ... --to ...`). `impact` walks downstream `DEPENDS_ON` and `EXPOSES` edges to list every affected mart, semantic view, and dashboard. `validate` checks `CREATE SEMANTIC VIEW` DDL and Cortex Analyst YAML offline against the indexed warehouse (and optional `--schema-catalog`), blocking top-level `WHERE` clauses, multi-fact fan-out, unmasked PII column expressions, and invalid `verified_queries` SQL. `delta` compares base and head snapshots to flag denominator drift, dropped filters, new cycles, and PII leaks in CI.

---

## How to Use It

### Installation (Python 3.12+)

```bash
# Recommended: install CLI globally with uv
uv tool install "git+https://github.com/lecholette/datagraph-slicer.git@v0.4.1"
datagraph-slicer --version

# Or install from a local clone for development
uv pip install -e ".[test,bench]"
```

### Core CLI Workflow

#### 1. Index a Warehouse or `dbt` Project (`sync`)

```bash
GRAPH="${DATAGRAPH_DB:-$(mktemp -d)/graph.sqlite}"
datagraph-slicer sync /path/to/warehouse --db "$GRAPH"

# Restrict indexing to specific subdirectories while preserving repo-root paths:
datagraph-slicer sync /path/to/monorepo --scope dbt_marts --scope dbt_dwh --db "$GRAPH"
```

#### 2. Route a Question & Slice Bounded Context (`route` & `slice`)

```bash
# Route a natural-language analytics question to top anchors + recommended command:
datagraph-slicer route --prompt "What is customer travel spend?" --db "$GRAPH"

# Slice specific views, metrics, or tables in compact hybrid XML/markdown format:
datagraph-slicer slice --db "$GRAPH" SV_FINANCE_IR.nrr fact_orders --format hybrid --max-tokens 2000

# Lazy slice without upfront sync (local directory or remote GitHub repo via gh CLI):
datagraph-slicer slice --root /path/to/warehouse fact_orders --format hybrid --max-tokens 2000
datagraph-slicer slice --repo owner/warehouse --ref main --no-callers fact_orders --format hybrid
```

#### 3. Trace Column Lineage & Downstream Blast Radius (`flow` & `impact`)

```bash
# Backward column-level lineage through CTEs and upstream tables:
datagraph-slicer flow SV_ERP_GL.revenue_usd --direction backward --db "$GRAPH"

# Compare why two pipelines diverge on the same metric:
datagraph-slicer flow --metric revenue_usd --from mart --to legacy --db "$GRAPH"

# List downstream marts, semantic views, and BI exposures affected by a table change:
datagraph-slicer impact stg_erp_gl_entries --db "$GRAPH"
```

#### 4. Migrate, Validate & Gate PRs (`slice --purpose migration`, `validate`, `delta`)

```bash
# Generate a <migration_slice> with candidate tables, composite PKs, and mandatory filters:
datagraph-slicer slice v_legacy_revenue_kpis --purpose migration --db "$GRAPH"

# Deterministically validate CREATE SEMANTIC VIEW DDL or Cortex Analyst YAML:
datagraph-slicer validate semantic_views/sv_order_revenue.sql --db "$GRAPH"
datagraph-slicer validate semantic_views/cortex_finance_model.yaml --db "$GRAPH"

# Fail CI on breaking metric drift, dropped filters, cycles, or PII leaks:
datagraph-slicer delta --base origin/main --head HEAD --workspace . --fail-on breaking
```

### Optional Physical Schema Catalog (`validate --schema-catalog`)

Static `dbt` parsing cannot always infer every column when models use `SELECT *` or opaque macros (validation reports `SV_INCOMPLETE_COLUMNS` instead of guessing). To validate Semantic Views against an exact physical snapshot from Snowflake `INFORMATION_SCHEMA.COLUMNS`, supply `--schema-catalog`:

```bash
datagraph-slicer validate --schema-catalog catalog.json \
  --target-database ANALYTICS --target-schema SEMANTIC \
  semantic_views/sv_order_revenue.sql --db "$GRAPH"
```

Catalog entries match exact fully qualified names (never just leaf names), and catalogs older than 24 hours are rejected unless `--allow-stale-catalog` is explicitly passed:

```json
{
  "schema_version": 1,
  "complete": true,
  "captured_at": "2026-11-19T20:32:15Z",
  "source": "Snowflake INFORMATION_SCHEMA.COLUMNS; query ID ...",
  "relations": {"ANALYTICS.SEMANTIC.VW_EXAMPLE": ["ID", "AMOUNT"]}
}
```

---

## Agent Skill Integration (Claude Code, Cursor, Codex & Antigravity)

Install the bundled [`SKILL.md`](.claude/skills/datagraph-slicer/SKILL.md) so your coding agent automatically indexes, routes, slices, and validates SQL/`dbt`/Semantic View changes before reading raw schema files:

| Agent / IDE | Bundled File | Installation Command |
| :--- | :--- | :--- |
| **Claude Code** | [`.claude/skills/datagraph-slicer/SKILL.md`](.claude/skills/datagraph-slicer/SKILL.md) | `mkdir -p ~/.claude/skills/datagraph-slicer && cp .claude/skills/datagraph-slicer/SKILL.md ~/.claude/skills/datagraph-slicer/SKILL.md` |
| **Cursor** | [`.cursor/rules/datagraph-slicer.mdc`](.cursor/rules/datagraph-slicer.mdc) | `mkdir -p /path/to/repo/.cursor/rules && cp .cursor/rules/datagraph-slicer.mdc /path/to/repo/.cursor/rules/` |
| **Codex CLI (`codex`)** | [`AGENTS.md`](AGENTS.md) & [`.claude/skills/datagraph-slicer/SKILL.md`](.claude/skills/datagraph-slicer/SKILL.md) | `mkdir -p ~/.codex/skills/datagraph-slicer && cp .claude/skills/datagraph-slicer/SKILL.md ~/.codex/skills/datagraph-slicer/SKILL.md` |
| **Antigravity** | [`.claude/skills/datagraph-slicer/SKILL.md`](.claude/skills/datagraph-slicer/SKILL.md) | `mkdir -p ~/.gemini/config/skills/datagraph-slicer && cp .claude/skills/datagraph-slicer/SKILL.md ~/.gemini/config/skills/datagraph-slicer/SKILL.md` |

---

## Architectural & Benchmark Docs

- **Hardest Enterprise Data Benchmarks Report (2026)**: [`docs/hardest_data_benchmarks_report_2026.md`](docs/hardest_data_benchmarks_report_2026.md)
- **Multi-Model A/B Benchmark Results (`ade-bench` & `semantic-slice`)**: [`docs/multi_model_benchmark_results_2026.md`](docs/multi_model_benchmark_results_2026.md)
- **MySQL $\rightarrow$ dbt $\rightarrow$ Snowflake Semantic Views $\rightarrow$ Cortex Plan**: [`docs/codex_astra_mysql_dbt_snowflake_cortex_test_plan.md`](docs/codex_astra_mysql_dbt_snowflake_cortex_test_plan.md)
- **Architectural Overview & Strategic Roadmap**: [`docs/codex_astra_overview_strategic_next_steps.md`](docs/codex_astra_overview_strategic_next_steps.md)
- **arXiv Literature Synthesis (2024–2026)**: [`docs/arxiv_literature_synthesis_2026.md`](docs/arxiv_literature_synthesis_2026.md)
- **System Design Specification**: [`docs/fable_5_2_datagraph_slicer_design.md`](docs/fable_5_2_datagraph_slicer_design.md)

## License

Apache License 2.0 — see [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE).
