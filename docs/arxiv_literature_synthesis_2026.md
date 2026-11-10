# arXiv Research Synthesis (2024–2026): Graph Schema Slicing, Semantic Layers, Column Lineage, and Formal SQL Equivalence

**Date:** November 10, 2026  
**Repository:** `datagraph-slicer`  
**Context:** Literature grounding for `datagraph-slicer` and the P0/P1 findings in [`docs/codex_astra_overview_strategic_next_steps.md`](codex_astra_overview_strategic_next_steps.md).

---

## 1. Executive Synthesis: How 2024–2026 Literature Aligns with `datagraph-slicer`

Recent computer science and database literature across **VLDB, SIGMOD, ICDE, ICLR, OOPSLA, and EACL (2024–2026)** converges on four empirical conclusions that directly validate `datagraph-slicer`’s architecture and sharpen our P0/P1 engineering roadmap:

1. **Semantic Content + Topological Connectivity Beat Raw Context Scaling (`arXiv:2609.22259`, `arXiv:2606.31041`, `arXiv:2505.18363`, `arXiv:2509.19623`)**:
   - While *"The Death of Schema Linking?"* ([arXiv:2408.07702](https://arxiv.org/abs/2408.07702)) showed that frontier models can digest entire *small* schemas (Spider 1.0), enterprise benchmarks like **Spider 2.0** ([arXiv:2411.07763](https://arxiv.org/abs/2411.07763), ICLR 2025; 700–1,000+ columns + dbt repositories) caused frontier model accuracy to collapse to ~21%.
   - Furthermore, pure text/embedding retrievers suffer from **"structural blindness"**: they drop semantically thin *bridge tables* and intermediate dbt models needed for valid multi-hop joins and grain preservation. **SchemaGraphSQL** ([arXiv:2505.18363](https://arxiv.org/abs/2505.18363)) and **SteinerSQL** ([arXiv:2509.19623](https://arxiv.org/abs/2509.19623)) prove that framing schema slicing as **Steiner-tree / shortest-path subgraph induction over the FK/lineage graph** guarantees join connectivity while pruning >90% of irrelevant schema noise.
   - Most importantly, ***"Which Part of the Context Layer Does the Work?"*** ([arXiv:2609.22259](https://arxiv.org/abs/2609.22259), Sep 2026) ran a 4-arm ablation separating *semantic content* (metric formulas, grain rules, mandatory eligibility predicates, disambiguation contracts) from *retrieval scaffolding*. Its central finding: **explicit semantic contracts dominate accuracy gains**, eliminating filter-omission and non-additive aggregation bugs that raw DDL context cannot solve.

2. **Semantic-Layer-Mediated Generation Outperforms Raw Table SQL (`arXiv:2606.31041`, `arXiv:2611.00171`)**:
   - ***A Semantic-Layer-Mediated Agent for NL2SQL over Heterogeneous Enterprise Databases*** ([arXiv:2606.31041](https://arxiv.org/abs/2606.31041), Kim et al., June 2026) demonstrates that decoupling user intent from physical warehouse tables via a governed semantic model (and deterministic compiler checks) reaches **94.15% execution accuracy on Spider2-snow**.
   - This directly mirrors our Track 2 and Track 3 results, where providing bounded `<semantic_slice>` / `<migration_slice>` contracts plus `datagraph-slicer validate` compiler gates lifted `claude-haiku-5-5` from `16.7%–20.0%` to `100.0%`.

3. **Fixed Test-Set Execution Is Insufficient Without Constraint-Aware Counterexamples (`VeriEQL` `arXiv:2403.03193`, `SpotIt` `arXiv:2510.26840`, `SpotIt+` `arXiv:2603.04334`)**:
   - **VeriEQL** ([arXiv:2403.03193](https://arxiv.org/abs/2403.03193), OOPSLA 2024), **SpotIt** ([arXiv:2510.26840](https://arxiv.org/abs/2510.26840), ICLR 2026), and **SpotIt+** ([arXiv:2603.04334](https://arxiv.org/abs/2603.04334), March 2026) prove that standard execution benchmarks frequently produce **false passes** when a test database lacks differentiating counterexample rows (e.g., single-tenant rows, non-colliding values, or missing NULL/deleted edge cases).
   - This is the exact theoretical foundation for **Codex Astra’s §5.1 / §5.2 critique** of our Track 3 grader: a single scalar sentinel check can be satisfied accidentally (or bypassed) unless the test database systematically includes **constraint-aware differentiating counterexamples** (multi-tenant key collisions, equal-valued orders testing `SUM` vs `SUM(DISTINCT)`, deleted/test account combinations, and grouped `(dimension, metric)` result-multiset assertions).

4. **Static Column-Level Lineage (CLL) Requires Scope-Resolved AST Binding (`LINEAGEX` `arXiv:2505.23133`, `TaintRadar` `arXiv:2607.16456`)**:
   - **LINEAGEX** ([arXiv:2505.23133](https://arxiv.org/abs/2505.23133), Zhang et al., ICDE 2025) shows that high-accuracy static column-level lineage in Python/SQL requires **two-pass scope resolution**: first cataloging table/CTE schemas and alias bindings per query scope, and only then resolving qualified and unqualified column projections, `CASE WHEN` branches, and `WHERE`/`JOIN` control dependencies.
   - **TaintRadar** ([arXiv:2607.16456](https://arxiv.org/abs/2607.16456), July 2026) shows that database taint tracking must distinguish **structural sanitizers** (verified cryptographic hash / masking policy AST nodes) from string concatenations (`email || 'hash'`), directly matching Codex Astra’s P0-2 and P0-5 findings.

---

## 2. Detailed Paper-by-Paper Mapping to `datagraph-slicer` & Codex Astra’s Roadmap

### Pillar A: Graph-Based Schema Linking & Subgraph Slicing (`slice`, `scaffold`, `route`)

| Paper | Venue / ID | Core Mechanism | Direct Application to `datagraph-slicer` |
|---|---|---|---|
| **SchemaGraphSQL**: *Efficient Schema Linking with Pathfinding Graph Algorithms for Text-to-SQL on Large-Scale Databases* | EACL 2026 / [arXiv:2505.18363](https://arxiv.org/abs/2505.18363) | Models the warehouse as a foreign-key/lineage graph; locates anchor tables and runs shortest-path search to recover intermediate join tables with zero training. | Upgrades `build_migration_slice` (`scaffold`) and `slice_semantic_context` to compute the **Steiner / shortest-path closure** between requested target tables so bridge tables and legacy reporting views in the dependency cone are automatically included (`P0-4` / `P0-8`). |
| **SteinerSQL**: *Graph-Guided Mathematical Reasoning for Text-to-SQL Generation* | Sep 2025 / [arXiv:2509.19623](https://arxiv.org/abs/2509.19623) | Formulates multi-table schema linking + metric formula decomposition as a **Steiner tree optimization problem** over terminal nodes (requested measures + dimensions). | Replaces our 1-hop/2-hop fixed neighbor cutoff in `slicer.py` with a **terminal-connecting Steiner subgraph** that guarantees every column referenced in a metric formula (`numerator`, `denominator`, `WHERE` filter, `FX` rate) has a connected join path in the emitted `<semantic_slice>`. |
| **RSL-SQL**: *Robust Schema Linking in Text-to-SQL Generation* | Nov 2024 / [arXiv:2411.00073](https://arxiv.org/abs/2411.00073) | Bidirectional (forward anchor selection + backward SQL column verification) schema linking with self-correction to guarantee high column recall. | Directly supports our two-stage workflow: `datagraph-slicer scaffold` (forward graph slice) followed by `datagraph-slicer validate` (backward AST symbol & compiler verification). |
| *The Death of Schema Linking? Text-to-SQL in the Age of Well-Reasoned Language Models* | NeurIPS 2024 Workshop / [arXiv:2408.07702](https://arxiv.org/abs/2408.07702) | Shows that aggressive, lossy column pruning hurts frontier models when it drops necessary filter/join columns, whereas full schemas fail at enterprise scale. | Validates Codex Astra’s rule: **never silently drop mandatory keys, eligibility predicates, or join columns to meet a token budget**; fail closed (`BudgetExceededError`) or mark truncation explicitly. |

---

### Pillar B: Context Layers, Semantic Models, & Enterprise dbt Workflows

| Paper | Venue / ID | Core Mechanism | Direct Application to `datagraph-slicer` |
|---|---|---|---|
| *Which Part of the Context Layer Does the Work? Separating Semantic Content from Retrieval Scaffolding in Text-to-SQL Agents* | Sep 2026 / [arXiv:2609.22259](https://arxiv.org/abs/2609.22259) | 4-arm controlled ablation on DABStep isolating (1) raw schema, (2) retrieval scaffolding, (3) semantic definitions/invariants, and (4) pre-computed views. | Explains **why** Codex Astra flagged our Track 3 prompt confound (`§2.3`): semantic definitions (`mandatory_where`, ratio-of-sums invariants, composite PK rules) carry massive signal. In our P0/P1 benchmark revision, those invariants must come **strictly from the `<migration_slice>` extracted automatically from the repo**, while the task prompt remains identical across `baseline` and `with_datagraph_slicer`! |
| *A Semantic-Layer-Mediated Agent for Natural Language to SQL over Heterogeneous Enterprise Databases* | June 2026 / [arXiv:2606.31041](https://arxiv.org/abs/2606.31041) | Mediates NL2SQL through a formal semantic layer (dimensions, measures, grain-checked relationships) before compiling to Snowflake SQL (`94.15%` on Spider2-snow). | Confirms that lowering Snowflake `CREATE SEMANTIC VIEW` into grain-safe SQL requires a **multi-fact grain planner** (aggregating each fact table to the requested dimension grain before joining across shared dimensions, rather than naive `LEFT JOIN` chaining). |
| **Spider 2.0**: *Evaluating Language Models on Real-World Enterprise Text-to-SQL Workflows* | ICLR 2025 / [arXiv:2411.07763](https://arxiv.org/abs/2411.07763) | 632 enterprise workflow tasks across Snowflake, BigQuery, and `spider2-dbt` repositories requiring multi-file lineage and dialect-specific SQL reasoning. | Provides the blueprint for **Codex Astra’s P1 Milestone B**: multi-turn agentic migration where the agent authors both the `dbt` staging/intermediate/mart models and the downstream Snowflake Semantic View + Cortex YAML. |

---

### Pillar C: Static Column-Level Lineage (CLL) & Taint Analysis (`ingestor`, `flow`, `delta`)

| Paper | Venue / ID | Core Mechanism | Direct Application to `datagraph-slicer` |
|---|---|---|---|
| **LINEAGEX**: *A Column Lineage Extraction System for SQL* | ICDE 2025 / [arXiv:2505.23133](https://arxiv.org/abs/2505.23133) | Lightweight static Python SQL analyzer that resolves table/CTE aliases in scope order, distinguishes projection vs. filter/join control dependencies, and handles set operations (`UNION ALL`) and star expansion. | Directly guides **Codex Astra P0-2**: upgrading `ingestor.py` so `SELECT b.amount FROM a JOIN b` binds strictly to `col:b.amount` via scope-resolved alias maps, and `flow.py` includes top-level `WHERE` predicates and respects `direction="forward"` vs `"backward"`. |
| **TaintRadar**: *Semantic-Aware Taint-Style Vulnerability Detection via Augmented Code Property Graphs* | July 2026 / [arXiv:2607.16456](https://arxiv.org/abs/2607.16456) | Tracks sensitive data flows across persistence boundaries using AST sanitizer verification rather than lexical substring heuristics. | Directly guides **Codex Astra P0-5**: replacing substring checks (`'hash' in formula`) with AST function call verification (`SHA2`, `MD5`, `HASH`, `MASK_*`) where the PII column is an argument to the masking function, and redacting raw PII values from `SV_METADATA_PII_LEAK` diagnostics. |

---

### Pillar D: Formal SQL Equivalence & Counterexample-Driven Grading (`validator`, `benchmarks`)

| Paper | Venue / ID | Core Mechanism | Direct Application to `datagraph-slicer` |
|---|---|---|---|
| **VeriEQL**: *Bounded Equivalence Verification for Complex SQL Queries with Integrity Constraints* | OOPSLA 2024 / [arXiv:2403.03193](https://arxiv.org/abs/2403.03193) | Encodes SQL queries + PK/FK/NOT NULL integrity constraints into SMT formulas; synthesizes small differentiating **counterexample database instances** when two queries disagree. | Explains why PK/FK constraints (`PRIMARY KEY (tenant_id, account_id)`) are essential for equivalence checking and why our sentinel fixture must satisfy declared PK uniqueness (fixing the duplicate `(1, 2026-05-01, 101)` tuple in `FACT_RETENTION_COHORTS`). |
| **SpotIt** & **SpotIt+**: *Verification-based Text-to-SQL Evaluation with Database Constraints* | ICLR 2026 ([arXiv:2510.26840](https://arxiv.org/abs/2510.26840)) & Mar 2026 ([arXiv:2603.04334](https://arxiv.org/abs/2603.04334)) | Mines realistic domain constraints from schemas + LLMs and generates adversarial counterexample rows to catch false-positive Text-to-SQL passes on static benchmarks. | Directly guides **Codex Astra P0-1**: hardening our 5-Layer Grader so it evaluates **grouped `(tenant_id, segment, metric_1, metric_2)` result multisets** across multi-tenant counterexample rows (rejecting constant `SELECT 0.96`, single-metric shortcuts, or dropped tenant keys). |
| **LLM-SQL-Solver** & *Taming SQL Complexity* | [arXiv:2312.10321](https://arxiv.org/abs/2312.10321) & [arXiv:2506.09359](https://arxiv.org/abs/2506.09359) | Combines AST canonicalization (`<>` $\leftrightarrow$ `!=`, commutative `AND` conjunct sorting, de-aliased column binding) with miniature counterexample execution. | Guides **Codex Astra P0-4**: replacing raw string substring checks for `SV_DROPPED_ELIGIBILITY_FILTER` with SQLGlot AST predicate normalization (stripping comments, normalizing `<>` and `!=` to `exp.NEQ`, and verifying predicate presence in executable AST nodes). |

---

## 3. Synthesis: How Literature + Codex Astra Define Our Immediate P0 Implementation Plan

Combining the **Codex Astra Adversarial Review** ([`docs/codex_astra_overview_strategic_next_steps.md`](codex_astra_overview_strategic_next_steps.md)) with the **2024–2026 arXiv research above** yields a rock-solid, scientifically grounded **P0 Engineering Specification**:

1. **Scope-Resolved Qualified Column Binding (`LINEAGEX` `arXiv:2505.23133` + Astra `P0-2`)**:
   - In [`ingestor.py`](../datagraph_slicer/ingestor.py), extract source table aliases (`FROM tbl AS a`, `JOIN tbl2 AS b`) per query/CTE scope and bind qualified column references (`b.amount`) strictly to the aliased upstream model (`b`), eliminating first-match leaf-name collisions.
   - Support multi-schema DDL tables with colliding leaf names (`DB_A.S.ORDERS` vs `DB_B.S.ORDERS`) without overwriting nodes.
2. **AST-Canonical Predicate & Fail-Closed Grammar Validation (`Taming SQL Complexity` `arXiv:2506.09359` + Astra `P0-3` / `P0-4`)**:
   - In [`validator.py`](../datagraph_slicer/validator.py):
     - Strip SQL comments before any clause or predicate check so commented-out predicates (`/* order_status = 'COMPLETED' */`) never satisfy `SV_DROPPED_ELIGIBILITY_FILTER`.
     - Canonicalize predicates via SQLGlot AST (`!=` and `<>` both normalize to `exp.NEQ`) so valid equivalent SQL (`c.subscription_status <> 'VOIDED'`) passes cleanly.
     - Fail closed (`SV_INVALID_RELATIONSHIP_SYNTAX`) when `RELATIONSHIPS (...)` contains unparseable entries (`RELATIONSHIPS (nonsense)`), and fail closed (`SV_YAML_SCHEMA_ERROR` / `SV_YAML_DUPLICATE_KEY`) when Cortex YAML is empty `{}` or contains duplicate YAML keys.
     - Fix `build_migration_slice` so legacy reporting views (`v_*`, `vw_*`, `rpt_*`) whose upstream dependencies overlap `target_tables` are always included in `<legacy_reporting_views_to_migrate>`, and detect 2+ hop FK cycles before emitting `<verified_relationships>`.
3. **AST Sanitizer Verification for PII & Redacted Diagnostics (`TaintRadar` `arXiv:2607.16456` + Astra `P0-5`)**:
   - In [`ingestor.py`](../datagraph_slicer/ingestor.py), classify a PII projection as masked (`unmasked_pii=False`) **only** when the PII column is wrapped inside an actual masking/hashing AST function call (`SHA2`, `MD5`, `HASH`, `MASK_*`), never when `'hash'` appears as a string literal (`customer_email || 'hash'`).
   - In [`validator.py`](../datagraph_slicer/validator.py), redact raw PII values in `SV_METADATA_PII_LEAK` diagnostic messages (`<REDACTED_PII>`) so CI logs and repair prompts never echo raw sensitive literals.
4. **Transitive & Alias-Bound Semantic Drift in `delta` and Top-Level `WHERE` in `flow` (Astra `P0-2` / `§4.4` / `§4.5`)**:
   - In [`delta.py`](../datagraph_slicer/delta.py), normalize Semantic View measure formulas using the view’s `table_aliases` map (so `SUM(o.amount)` $\rightarrow$ `SUM(r.amount)` is caught as `breaking` formula drift), include upstream model column formula hashes in transitive measure drift detection (so `amount` $\rightarrow$ `amount * 100` in an upstream mart flags downstream semantic measures), and preserve `src == tgt` self-cycles in `_model_dependency_graph`.
   - In [`flow.py`](../datagraph_slicer/flow.py), include top-level model `WHERE` filters even when a model has no CTEs, respect `direction="forward"` vs `"backward"`, and verify that the joined table’s primary key sits on the joined table’s side of the `ON` equality before reporting `fan_out_risk="none"`.
5. **Constraint-Aware Counterexample Grader & Fair A/B Protocol (`SpotIt+` `arXiv:2603.04334` + `arXiv:2609.22259` + Astra `P0-1` / `P0-7`)**:
   - Fix the duplicate primary key in `FACT_RETENTION_COHORTS` sentinel data, enforce target view name and required metric names (removing first-measure fallback), require Cortex YAML `tables` + `verified_queries` to reference actual tables (rejecting `SELECT CAST(0.96 AS DOUBLE)`), and ensure identical task prompts across `baseline` and `with_datagraph_slicer` so the `<migration_slice>` XML and `validate` loop are the sole experimental variables.
