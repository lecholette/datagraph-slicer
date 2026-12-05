# datagraph-slicer

**Static data warehouse, `dbt`, and Snowflake Semantic View graph slicer for coding agents, data engineers, and CI pipelines.**

`datagraph-slicer` builds a fast (`<50ms`), deterministic SQLite graph of your data warehouse—covering `dbt` SQL/Jinja models, `schema.yml` and `sources.yml` metadata, Snowflake `DDL.csv` and `.sql` schemas, MySQL OLTP DDL/migrations, Snowflake `CREATE SEMANTIC VIEW` definitions, Cortex Analyst YAML models, and BI exposures. From that graph, agents and CI pipelines can route natural-language questions (`route`), extract token-budgeted context slices (`slice`), trace column-level CTE lineage (`flow`), inspect downstream blast radius (`impact`), validate semantic definitions offline (`validate`), and block breaking metric drift in pull requests (`delta`).

**`v0.5.0`** · Python 3.12+ · **Snowflake SQL, `dbt` SQL/Jinja, MySQL DDL, Cortex Analyst YAML** · Apache 2.0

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
uv tool install "git+https://github.com/lecholette/datagraph-slicer.git@v0.5.0"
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

Every slice ends with a `coverage` block (in all four formats, counted inside `--max-tokens`, omitted when empty, `--no-coverage` to drop it) that says where the slice stopped: `frontier` models just past the 2 upstream hops (and the anchor's unexpanded downstream consumers), `unresolved` `ref()`s, tables, undeclared sources, unrendered macros, and unbound columns with up to three name-matched candidates, `incomplete` models (Jinja placeholder columns, `SELECT *` from upstream, SQL too long to embed), `anchor_fallbacks`, `budget.dropped`, and ready-to-run `next` anchors. `benchmarks/run_fix_replay_bench.py` replays real dbt fix commits to measure it; see [`docs/fix_replay_results_2026.md`](docs/fix_replay_results_2026.md).

| Fix replay (`--max-tokens 4000`) | scored | recall (in slice) | hinted (slice or coverage) | non-anchor targets in slice / hinted | median tokens (no coverage) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| cal-itp/data-infra `warehouse/` | 10 | 0.47 | 0.79 | 3/25 / 10/25 | 2,758 (2,199) |
| tuva-health/tuva | 6 | 0.92 | 0.92 | 1/3 / 1/3 | 2,416 (1,853) |
| openedx/aspects-dbt | 5 | 0.77 | 0.77 | 1/4 / 1/4 | 889 (434) |
| dbt-labs/jaffle-shop | 1 | 1.00 | 1.00 | 0/0 / 0/0 | 1,290 (926) |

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

## Using codegraph-slicer and datagraph-slicer Together

A lot of data bugs have two halves: the application code that runs a query, and the warehouse model it reads. [`codegraph-slicer`](https://github.com/lecholette/codegraph-slicer) indexes the code (Python, Java, TypeScript, JavaScript, C#, Go, Rust). [`datagraph-slicer`](https://github.com/lecholette/datagraph-slicer) indexes the warehouse (`dbt` models, SQL, `DDL.csv`, Snowflake Semantic Views, Cortex Analyst YAML). Use both when a change crosses that line, for example renaming or retyping a column, changing a model's grain, deprecating a table, or tracing a wrong number in an API response back to its source.

### Why you need both

The link between the two graphs is the table or model name. Neither tool follows it.

- `codegraph-slicer` doesn't parse SQL inside string literals. `conn.execute("SELECT ... FROM fct_orders")` shows up only as an unresolved `?conn.execute(...)` diagnostic, and `route --prompt "change fct_orders"` returns no anchors.
- `datagraph-slicer impact` stops at `dbt` models, Semantic Views, Cortex Agents, and BI exposures. It doesn't see application code.

Run only one and you see half the blast radius. We checked this on a small repo where one Python function queries a `dbt` model: each tool reported its own side and missed the other.

### How to use them together

Keep two databases (the schemas are different) and sync both from the same repo root so paths line up:

```bash
export CODEGRAPH_DB="$(mktemp -d)/code.sqlite" DATAGRAPH_DB="$(mktemp -d)/data.sqlite"
codegraph-slicer sync . --db "$CODEGRAPH_DB"
datagraph-slicer sync . --db "$DATAGRAPH_DB"
```

**Data → code** (a table, model, or column is changing):

```bash
# Warehouse side: downstream models, Semantic Views, agents, liveboards
datagraph-slicer impact fct_orders --db "$DATAGRAPH_DB"

# The bridge: find the code that names the table, plus each downstream model impact listed
# (also try the schema-qualified name and any ORM class)
grep -rnwE 'fct_orders|<downstream_model>' --include='*.py' --include='*.java' --include='*.ts' --include='*.js' --include='*.cs' --include='*.go' --include='*.rs' .

# Code side: transitive callers of each function the grep found (a single slice only shows direct callers)
codegraph-slicer impact app/revenue.py:load_revenue --db "$CODEGRAPH_DB" --max-depth 3 --format markdown
```

**Code → data** (a function issues SQL and you need to know what it really reads):

```bash
codegraph-slicer slice --db "$CODEGRAPH_DB" app/revenue.py:load_revenue --format xml
datagraph-slicer slice fct_orders --db "$DATAGRAPH_DB" --format xml        # grain, keys, invariants, model SQL
datagraph-slicer flow fct_orders.amount --direction backward --db "$DATAGRAPH_DB"   # where the column comes from
```

When the code reaches the table through an ORM model rather than raw SQL, slice the model class. codegraph-slicer's `<data_contracts>` section gives the mapped table, its columns, and any PII columns. That table name is what to pass to `datagraph-slicer`. It covers JPA, SQLAlchemy, and, from codegraph-slicer v0.3.19, EF Core, gorm, and diesel/sqlx.

**Pull requests that touch both sides:** run `codegraph-slicer delta` for code structure and `datagraph-slicer delta --base origin/main --head HEAD --workspace . --fail-on breaking` for metric drift, dropped filters, and PII. Neither covers the other's side.

### Benchmarks

We measured the hand-off on [`examples/acme_app`](https://github.com/lecholette/datagraph-slicer/tree/main/examples/acme_app): datagraph's `acme_warehouse` dbt project plus a small Python app layer (13 functions across repositories, services, and API handlers). No model calls. Each approach is a scripted sequence of real CLI calls. We count the tokens it puts in context (`cl100k_base`, raw CLI output) and check which ground-truth names or facts appear in that context. Results are byte-identical across runs. Reproduce from a `datagraph-slicer` checkout with `uv run --with tiktoken python benchmarks/run_code_data_link_bench.py`.

**Task A, data → code:** `revenue_usd` on `fact_subscription_ledger_revenue` is changing. Find the affected warehouse objects (20) and app functions (13). Both sets are specific to that column.

| Approach | Context tokens | Warehouse found | Code found |
| :--- | ---: | ---: | ---: |
| `grep -w` the table name, read matching files (one hop) | 3,546 | 19 / 20 | 2 / 13 |
| Same, iterated on downstream model names and callers | 5,190 | 20 / 20 | 13 / 13 |
| `datagraph-slicer impact` only | 259 | 20 / 20 | 0 / 13 |
| `codegraph-slicer` only (grep the table, then `slice` + `impact`) | 918 | 0 / 20 | 7 / 13 |
| Both: datagraph `impact`, grep its downstream models too, codegraph `slice` + `impact` | 1,608 | 20 / 20 | 10 / 13 |

Each tool covers one side. Pairing them found 3 more functions than codegraph alone, because datagraph's downstream list (`fact_order_fulfillment_revenue`, `fact_erp_revenue_reconciliation`) gave grep names that never mention the changed table. Iterated grep-and-read found everything at about 3.2x the tokens. Part of that is scoring: a name counts as found when it appears in the context, and reading whole files surfaces names an agent might not flag as affected. The 3 functions the paired run missed are one chain that builds the table name at runtime (`f"fact_{kind}_ledger_revenue"`). No approach uses substring greps, since any pattern we picked would come from knowing the answer.

**Task B, code → data:** for API handler `get_booking_trend`, what grain and filters define the number it returns (8 facts)?

| Approach | Context tokens | Facts present |
| :--- | ---: | ---: |
| Read handler, service, DAO, the model's SQL, upstream SQL, `schema.yml` | 2,604 | 8 / 8 |
| Both: codegraph `slice` handler → service → DAO, then datagraph `slice` + `flow` on the table it reads | 2,771 | 8 / 8 |
| Same, with `--include-callee-bodies` on the service hop | 2,507 | 8 / 8 |

Same recall. Since v0.5.0 the datagraph `slice` carries its `coverage` block, which grows the paired chain by 485 tokens to about the size of reading the files (it measured 2,286 and 2,022 tokens before the block). The read-files list was picked knowing the answer, and the paired chain follows only `app/services/` and `app/repositories/` callees.

Caveats: one small synthetic fixture with ground truth we wrote. Tokens measure context size, not round trips (the paired runs need several sequential CLI calls) or answer quality. Whole-file reads grow with file size and slices mostly don't, so the gap on a real codebase may be larger or smaller.

### Limits

The grep step is the weak link. It misses SQL built at runtime, ORMs that derive table names, and views that wrap the table under another name. An empty grep doesn't prove that no code depends on the table, so say so when you cite the result.

Both agent skills ([`codegraph-slicer`](https://github.com/lecholette/codegraph-slicer/blob/main/.claude/skills/codegraph-slicer/SKILL.md), [`datagraph-slicer`](https://github.com/lecholette/datagraph-slicer/blob/main/.claude/skills/datagraph-slicer/SKILL.md)) describe this hand-off, so an agent with both installed will use it without being told.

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
