# Gemini Reflections: Benchmarking `datagraph-slicer` Across Foundation & Lightweight Models (2026)

*Generated via `gemini-reflections` (`gemini-search` MCP / `gemini-3.8-flash` with Google Search grounding).*

---

## Part 1: Per-Reflection Grounded Data (Phase 5a)

### Reflection 1 — `Spider 2.0-DBT` & `Spider 2.0-Snow` (`xlang-ai/Spider2`)
- **Verdict**: Spider 2.0 shifts text-to-SQL evaluation from single-table queries to multi-file repository workflows, where `spider2-dbt` offers a zero-cloud-cost DuckDB testbed exposing context overload and DAG lineage failures in LLM agents.
- **Key stats**:
  - `[FACT]` `spider2-dbt` contains **68 repository-level tasks** executed entirely on **DuckDB**, whereas `spider2-snow` contains **547 enterprise tasks** hosted on Snowflake ([xlang-ai/Spider2](https://github.com/xlang-ai/Spider2)).
  - `[FACT]` Initial frontier baselines reached only **21.3%** (`o1-preview`), **14.9%** (`Claude 3.5 Sonnet`), and **10.1%–12.3%** (`GPT-4o`) on Spider 2.0 ([arXiv:2411.07763](https://arxiv.org/abs/2411.07763)).
  - `[CLAIM]` Subsequent specialized agent systems elevated `spider2-snow` solve rates to **~59.1%** and `spider2-dbt` to **~39.7%–56.0%**, while sub-frontier/unassisted models consistently score **<15%** ([Tom Tunguz](https://tomtunguz.com/spider2-database/), [Upriver](https://upriverdata.com)).
- **Named examples**:
  - `spider2-dbt/flicks001` | Multi-directory dbt project (`dbt_project.yml`, `models/`, `seeds/`, `macros/`) verified against DuckDB gold outputs | [xlang-ai/Spider2](https://github.com/xlang-ai/Spider2)
  - `spider-agent-dbt` | Official CLI/Docker execution harness running local DuckDB transformations and `evaluate.py` table-state comparison | [xlang-ai/Spider2](https://github.com/xlang-ai/Spider2)
- **Confidence**: `HIGH` · **Freshness**: `SNAPSHOT (1–2 mo)`

---

### Reflection 2 — `dbt-labs/ade-bench` (Analytics & Data Engineering Benchmark)
- **Verdict**: `dbt-labs/ade-bench` establishes an execution-grounded, SWE-bench-style benchmark for data agents, proving that deterministic lineage tools and data-aware harnesses matter more than raw LLM capability.
- **Key stats**:
  - `[FACT]` `ade-bench` evaluates agents across **43–75 repository-level tasks** (**258+ individual deterministic `dbt test` assertions**) across real-world dbt repositories (`Airbnb`, `Asana`, `QuickBooks`, `F1`) inside isolated sandboxes ([dbt-labs/ade-bench](https://github.com/dbt-labs/ade-bench)).
  - `[FACT]` Runs locally via **DuckDB** by default and supports Snowflake via automated database cloning (`ade migrate`) ([dbt-labs/ade-bench](https://github.com/dbt-labs/ade-bench)).
  - `[CLAIM]` Baseline unassisted Claude Code resolved only **39.53% (`17/43` tasks)**, whereas data-specialized harnesses with lineage/catalog context achieved **72.1%** (Snowflake CoCo), **78.0%** (Altimate Code), and **88.37% (`38/43` tasks, `254/258` tests)** (Paradime DinoAI) ([Paradime](https://paradime.io), [Altimate](https://altimate.ai), [Snowflake](https://snowflake.com)).
  - `[INFERENCE]` Native data lineage and semantic context slicing reduce agent token consumption by **>50%** compared to brute-force terminal agents ([Snowflake](https://snowflake.com)).
- **Named examples**:
  - `airbnb001`–`airbnb007` | Debugs joins, broken models, and dialect-specific transformations under DuckDB and Snowflake materializations | [dbt-labs/ade-bench](https://github.com/dbt-labs/ade-bench)
  - `Snowflake CoCo` | Reached **72.1%** task accuracy with **51% fewer tokens** using semantic catalog and lineage tools | [Snowflake](https://snowflake.com)
- **Confidence**: `HIGH` · **Freshness**: `PERISHABLE (3–6 mo)`

---

### Reflection 3 — `dbt-labs/dbt-llm-sl-bench` (dbt LLM Semantic Layer Benchmark)
- **Verdict**: `dbt-llm-sl-bench` demonstrates that semantic layer constraints eliminate silent metric hallucinations, and injecting a static `<semantic_slice>` resolves both the multi-turn latency overhead of MCP tool-calling and the graph-depth limits of MetricFlow.
- **Key stats**:
  - `[FACT]` Semantic layer grounding achieved **100.0%** accuracy for `GPT-5.3-Codex` and **98.2%** for `Claude` (with modeled paths), versus **84.1%** and **90.0%** for raw DDL text-to-SQL ([dbt Developer Blog](https://docs.getdbt.com/blog), [dbt-labs/dbt-llm-sl-bench](https://github.com/dbt-labs/dbt-llm-sl-bench)).
  - `[FACT]` MetricFlow without additional upstream dbt models failed **3 of 11 questions (`27.3%`)** due to strict `"too many hops"` join limitations across a 15-table insurance schema ([dbt-llm-sl-bench Leaderboard](https://dbt-labs.github.io/dbt-llm-sl-bench/)).
  - `[CLAIM]` Unmodeled baseline text-to-SQL dropped to **64.5%–68.0%** accuracy due to hallucinated multi-table aggregations and fan-out joins ([dbt Developer Blog](https://docs.getdbt.com/blog)).
  - `[INFERENCE]` MCP agent tool loops incur multi-turn token inflation and multi-second latency per question compared to single-turn `<semantic_slice>` injection.
- **Named examples**:
  - `semantic_layer` strategy | Queries MetricFlow gateway; refuses out-of-scope hops rather than hallucinating | [dbt-labs/dbt-llm-sl-bench](https://github.com/dbt-labs/dbt-llm-sl-bench)
  - `sql` (raw DDL) strategy | Fails on multi-table aggregations and fan-out joins | [dbt-labs/dbt-llm-sl-bench](https://github.com/dbt-labs/dbt-llm-sl-bench)
  - `mcp` strategy | Pydantic AI runner executing multi-turn tool calls against dbt MCP server and logging cost/latency to DuckDB | [dbt-labs/dbt-llm-sl-bench](https://github.com/dbt-labs/dbt-llm-sl-bench)
- **Confidence**: `HIGH` · **Freshness**: `SNAPSHOT (1–2 mo)`

---

### Reflection 4 — Enterprise Warehouse SQL Benchmarks (`BEAVER`, `Archerfish-Bench`, `BIRD-SQL`)
- **Verdict**: While `BIRD-SQL` tests reasoning over moderately sized databases (~7 tables), `BEAVER` and `Archerfish-Bench` represent genuine enterprise data warehouse topologies where massive schemas, complex join paths, and non-additive KPI formulas cause naive full-schema prompting to collapse.
- **Key stats**:
  - `[FACT]` **BIRD-SQL**: Dev set averages **6.82 tables/DB**, **10.64 columns/table**, and **~3,324 schema tokens/DB** across 37 domains ([arXiv:2408.05048](https://arxiv.org/abs/2408.05048)).
  - `[FACT]` **BEAVER**: Contains **9,128 query-SQL pairs** and **812 tables** across 19 enterprise domains derived from real warehouse query logs; off-the-shelf baseline execution accuracy is only **11.4%** ([arXiv:2409.02038](https://arxiv.org/abs/2409.02038), [beaverbench.github.io](https://beaverbench.github.io)).
  - `[FACT]` **Archerfish-Bench**: Tests enterprise DW schemas scaling from `<10` up to **1,251 tables** and **65,000+ columns** (including a 632-table, 4,000+ column, 200-view financial warehouse) ([CIDR 2024](https://www.cidrdb.org)).
- **Named examples**:
  - `BEAVER` | Isolates multi-table retrieval, join-key detection, and non-additive business formulas over real DW logs | [beaverbench.github.io](https://beaverbench.github.io)
  - `Archerfish-Bench` | Evaluates semantic ambiguity and candidate-key join resolution on 600–1,251 table enterprise schemas | [CIDR 2024](https://www.cidrdb.org)
- **Confidence**: `HIGH` · **Freshness**: `PERISHABLE (3–6 mo)`

---

### Reflection 5 — Snowflake Cortex Analyst & Semantic View Routing Limits
- **Verdict**: Snowflake Cortex Analyst requires strict domain partitioning because monolithic semantic models degrade text-to-SQL accuracy on non-additive KPIs and chasm traps, making static sub-graph slicing essential for lightweight LLMs.
- **Key stats**:
  - `[FACT]` Snowflake semantic models and views have a **2 MB size cap**, and the parsed schema definition cannot exceed **32,000 tokens** after stripping sample values and verified queries ([Snowflake Documentation](https://docs.snowflake.com)).
  - `[FACT]` Snowflake recommends restricting each semantic view to **<10 tables and 50–100 columns**; multi-view agent routing adds seconds of reranking latency and cannot natively join across separate views ([Snowflake Documentation](https://docs.snowflake.com)).
  - `[CLAIM]` Cortex Analyst reaches **~90%** accuracy when scoped with verified queries and directed join graphs versus **~51%** for unguided single-shot LLMs ([Snowflake Engineering](https://www.snowflake.com)).
  - `[INFERENCE]` Compressing a 20k–32k token multi-view catalog into a targeted **400–800 token `<semantic_slice>`** cuts prompt token costs and TTFT by **>75%** while preserving `NON ADDITIVE BY` / ratio-of-sums invariants.
- **Named examples**:
  - `Snowflake NON ADDITIVE BY` | Schema-level DDL constraint preventing invalid re-aggregation across dimensions | [Snowflake Documentation](https://docs.snowflake.com)
  - `Verified Query Repository (VQR)` | Pairs canonical questions with verified SQL to anchor generation on complex metrics like NRR | [Snowflake Documentation](https://docs.snowflake.com)
- **Confidence**: `HIGH` · **Freshness**: `PERISHABLE (3–6 mo)`

---

### Reflection 6 — Academic & arXiv Evidence (2024–2026) on AST/Lineage Schema Pruning
- **Verdict**: Pruning enterprise schemas into bounded AST/lineage subgraphs cuts prompt tokens by **50%–80% (up to 5×)**, preventing distractor-induced degradation and enabling lightweight/open-weight models to match or exceed frontier LLMs burdened with full-schema dumps.
- **Key stats**:
  - `[FACT]` Adaptive schema pruning in **CHESS** shrinks context token usage by **5× (80% reduction)** while boosting execution accuracy on BIRD to **71.10%** with **83% fewer LLM calls** ([arXiv:2405.16755](https://arxiv.org/abs/2405.16755)).
  - `[FACT]` AST-guided ranking and symbolic schema pruning reduce long-context token consumption by **>50%** while improving accuracy by **+8.5%** on BIRD-CRITIC and LiveSQLBench ([arXiv:2407.03227](https://arxiv.org/abs/2407.03227)).
  - `[CLAIM]` Structural graph factorization compresses enterprise catalog context by **2×–5×** without schema-linking recall loss ([arXiv:2606.28601](https://arxiv.org/abs/2606.28601)).
  - `[FACT]` Bounded dual-state schema pruning enables lightweight/open-weight models (`Qwen2.5-7B`, `DeepSeek`) to hit **67.41%–68.32% EX** on BIRD and **35.28%** on `Spider 2.0-Snow`, rivaling unpruned proprietary frontier models ([arXiv:2511.21402](https://arxiv.org/abs/2511.21402)).
- **Confidence**: `HIGH` · **Freshness**: `PERISHABLE (3–6 mo)`

---

## Part 2: Cross-Cutting Synthesis (Phase 5b)

### 1. Convergent Patterns (Across All 6 Reflections)
1. **The "Context Window Paradox" in Data Engineering**: Models that score `>85%` on toy 5-table benchmarks (`Spider 1.0`, `BIRD Mini-Dev`) collapse to **`11.4%–39.5%`** on real dbt repositories (`ade-bench`, `spider2-dbt`, `BEAVER`) when forced to grep or ingest raw, multi-file schemas (`[FACT]`).
2. **Harnesses & Static Lineage Beat Raw Model Scale**: On `ade-bench`, unassisted frontier agents score **`39.53%`**, whereas pairing models with column-level lineage and dependency tools lifts solve rates to **`72.1%–88.37%`** while cutting tokens by **`>50%`** (`[FACT]` / `[CLAIM]`).
3. **Two Distinct Benchmark Axes for `datagraph-slicer`**:
   - **Axis A — Agentic dbt Engineering (`sync`, `flow`, `impact`, `delta`, `slice`)**: Evaluated by [`dbt-labs/ade-bench`](https://github.com/dbt-labs/ade-bench) (43–75 tasks, 258+ `dbt test` assertions) and [`xlang-ai/Spider2` (`spider2-dbt`)](https://github.com/xlang-ai/Spider2) (68 tasks). Both run **100% locally on DuckDB at \$0 cloud cost**.
   - **Axis B — Semantic Metric Querying (`route` + `slice --format xml --max-tokens 800`)**: Evaluated by [`dbt-labs/dbt-llm-sl-bench`](https://github.com/dbt-labs/dbt-llm-sl-bench) (comparing `raw_sql` vs. `semantic_layer` vs. `mcp` vs. `datagraph_slice`) and multi-view Snowflake Cortex Analyst KPI suites.

### 2. Contradictions Resolved
- **MetricFlow (`semantic_layer`) vs. Raw SQL (`sql`)**: `dbt-llm-sl-bench` shows MetricFlow prevents silent hallucinations (`100%` when modeled) but fails `27.3%` of questions due to `"too many hops"` when upstream marts aren't pre-joined. Conversely, raw SQL can write arbitrary multi-hop CTEs but hallucinates business formulas (`64.5%–68.0%`). **`datagraph-slicer` bridges this exact gap**: it gives the LLM the governed `<semantic_slice>` (formulas, `additivity="non_additive"`, critical invariants, and verified queries) **plus** the upstream dbt table keys (`<upstream_dependencies>`), allowing single-turn SQL generation that respects semantic invariants without hitting MetricFlow's rigid join-hop wall.

### 3. Core Thesis (`[INFERENCE]`)
> **`[INFERENCE]`** By testing `datagraph-slicer` across a two-track local DuckDB benchmark suite—**Track 1: `dbt-labs/ade-bench` + `spider2-dbt`** (multi-file dbt debugging, RCA, and schema refactoring) and **Track 2: `dbt-llm-sl-bench` + Multi-View Semantic Slice Suite** (token-budgeted metric SQL synthesis)—we can deterministically measure accuracy (`dbt test` pass rate & gold query match), token reduction (`-50%` to `-80%`), and turn/latency compression across **`claude-opus-5-5`**, **`claude-sonnet-5-5`**, **`claude-haiku-5-5`**, **`DeepSeek V4.1 Flash`**, and **`GLM-5.3`**.

### 4. Recommended Multi-Model Benchmark Matrix for `datagraph-slicer`

| Track | Benchmark Suite | Execution Engine | What It Tests in `datagraph-slicer` | Evaluation Metric | Target Models (A/B: Baseline vs. With `datagraph-slicer`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Track 1A (Primary Agentic dbt)** | **[`dbt-labs/ade-bench`](https://github.com/dbt-labs/ade-bench)** (`43` core tasks / `258` `dbt test` assertions) | Local **DuckDB** (`$0` cloud cost) | `sync`, `map`, `flow` (RCA on broken models/joins), `impact` (blast radius before editing), `delta` (dropped filters & grain drift) | Task solve rate (`%`), `dbt test` pass rate (`X/258`), turns, input/cache tokens, wall time | `claude-sonnet-5-5`, `claude-haiku-5-5`, `claude-opus-5-5`, `DeepSeek V4.1 Flash`, `GLM-5.3` |
| **Track 1B (Repo-Scale dbt DAGs)** | **[`xlang-ai/Spider2` (`spider2-dbt`)](https://github.com/xlang-ai/Spider2)** (`68` dbt repo tasks) | Local **DuckDB** (`$0` cloud cost) | `sync`, `route`, `slice`, `flow` across multi-hop `ref()` chains and macros | Gold DuckDB table match (`%`), turns, total tokens | `claude-sonnet-5-5`, `claude-haiku-5-5`, `DeepSeek V4.1 Flash`, `GLM-5.3` |
| **Track 2 (Semantic Layer & Cortex Slice)** | **[`dbt-labs/dbt-llm-sl-bench`](https://github.com/dbt-labs/dbt-llm-sl-bench)** + **Multi-View Semantic KPI Suite** (`20,000+` token catalog vs. `400`-token `<semantic_slice>`) | Local **DuckDB** | `route` + `slice --format xml --max-tokens 800` (4th strategy vs. `raw_sql`, `semantic_layer`, and `mcp`) | Exact SQL result match (`%`), silent-hallucination rate (`%`), prompt tokens (`-95%`), latency (`ms`) | `claude-haiku-5-5`, `DeepSeek V4.1 Flash`, `GLM-5.3`, `claude-sonnet-5-5` |
