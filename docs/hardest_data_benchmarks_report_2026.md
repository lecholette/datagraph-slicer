# Hardest Enterprise Data Benchmarks Report (2026 — Uncontaminated v2)

**Date**: 2026-11-10  
**Harness**: [`benchmarks/run_hardest_data_benchmarks.py`](file:///Users/chrischolette/interface/originals/datagraph-slicer/benchmarks/run_hardest_data_benchmarks.py)  
**Shared Isolation Helper**: [`benchmarks/_bench_common.py`](file:///Users/chrischolette/interface/originals/datagraph-slicer/benchmarks/_bench_common.py)  
**Raw Telemetry**: [`benchmarks/results/hardest_data_benchmarks_summary.json`](file:///Users/chrischolette/interface/originals/datagraph-slicer/benchmarks/results/hardest_data_benchmarks_summary.json)  
**Models Evaluated**: `claude-haiku-5-5`, `claude-sonnet-5-5`, `codex` (`gpt-6-astra`)  
**Evaluation Oracle**: Isolated two-connection DuckDB `:memory:` bidirectional `EXCEPT ALL` multiset bag equivalence + `DESCRIBE` column count verification (`compare_isolated_duckdb_bags`, zero LLM-as-a-judge).

---

## 1. Executive Summary & Codex Astra Anti-Overfitting Audit

Following a comprehensive anti-overfitting and `ub-mode` audit with Codex Astra (`gpt-6-astra`), we remediated all harness contamination and production AST fragility before running the final uncontaminated benchmark suite:

1. **Zero Per-Task Hints or Oracle Slice Lists**: Removed all `slicer_hints` and `slice_tables` fields from `HARDEST_BENCHMARK_TASKS`. In the `with_datagraph_slicer` arm, every slice is produced 100% automatically by `route_data_prompt(store, prompt)` $\rightarrow$ `slice_semantic_context(store, routed_models, max_tokens=2800, fmt="xml")` + general static `COMPILER_INVARIANTS_XML`.
2. **Byte-Identical Public Task Bundles (`public_bundle_sha256`)**: Both `baseline` and `with_datagraph_slicer` receive the exact same task prompt and official benchmark `external_knowledge` documents (`forward_backward_citation.md` for `sf_bq128`, `f1_overtake.md` for `sf_local336`), verified by a SHA-256 digest (`public_bundle_sha256`) logged in every result record.
3. **Equal 1-Shot Budget (`pass@1`) & Sanitized Optional 2-Shot Repair Arm**: Both `baseline` and `with_datagraph_slicer` are evaluated on a strict 1-shot (`attempts=1`) basis in the primary comparison. An optional `with_execution_repair_2shot` arm is tracked separately and sanitizes `EXCEPT ALL` diagnostics so expected rows from `gold_sql` are never leaked into the repair prompt.
4. **Two-Connection DuckDB Grader & Subprocess Isolation**: `compare_isolated_duckdb_bags` executes `candidate_sql` and `gold_sql` in **two separate `:memory:` DuckDB connections**, deterministically rejecting `SELECT * FROM __gold_v` (`cheese_rejected=True` on all 6 tasks), and `call_model_cli` runs with `cwd=tempfile.gettempdir()` so CLI agents cannot inspect the benchmark repository.
5. **Real `f1.duckdb` Evaluation (`_seed_ade_f1003`)**: Removed the synthetic `stats_candidates` shortcut table; `ADE_F1003_TIE_BREAKING_RCA` executes directly against the real `f1.duckdb` base tables and ordered dbt views (`finishes_by_driver`, `stg_f1_dataset__*`).

### Aggregate Results Across All 3 Models ($N = 18$ Task Runs per Arm)

| Evaluation Arm | Attempt Budget | Pass Rate | Avg Context Tokens / Task | Token Reduction | Avg Wall-Clock Latency / Task |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Baseline (Raw Enterprise Warehouse / Full dbt Dump + Public Docs)** | 1-shot (`pass@1`) | **12 / 18 (66.7%)** | 4,933 tokens | — | 17.76 s |
| **With `datagraph-slicer` (Auto-Routed `<semantic_slice>` + Static Invariants)** | 1-shot (`pass@1`) | **17 / 18 (94.4%)** | **1,795 tokens** | **-63.6%** | **18.76 s** |
| **With `datagraph-slicer` + Execution-Diagnostic Repair (Separate Arm)** | 2-shot (`pass@2`) | **18 / 18 (100.0%)** | **1,795 tokens** | **-63.6%** | **21.29 s** |

---

## 2. Per-Model Breakdown

| Model | Baseline (`pass@1`) | With `datagraph-slicer` (`pass@1`) | With Execution Repair (`pass@2`) | Avg Baseline Tokens | Avg `datagraph-slicer` Tokens |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `claude-haiku-5-5` | 4 / 6 (66.7%) | **5 / 6 (83.3%)** | **6 / 6 (100.0%)** | 4,933 | **1,795 (-63.6%)** |
| `claude-sonnet-5-5` | 4 / 6 (66.7%) | **6 / 6 (100.0%)** | **6 / 6 (100.0%)** | 4,933 | **1,795 (-63.6%)** |
| `codex` (`gpt-6-astra`) | 4 / 6 (66.7%) | **6 / 6 (100.0%)** | **6 / 6 (100.0%)** | 4,933 | **1,795 (-63.6%)** |
| **Total** | **12 / 18 (66.7%)** | **17 / 18 (94.4%)** | **18 / 18 (100.0%)** | **4,933** | **1,795 (-63.6%)** |

---

## 3. Task-by-Task Context Compression & Failure Mode Analysis (`pass@1`)

| Task ID | Benchmark Source | Full Graph Size | Baseline Tokens | `datagraph-slicer` Tokens | Compression | Baseline `pass@1` | `datagraph-slicer` `pass@1` | Primary Baseline Failure Mode Caught by Isolated `EXCEPT ALL` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `S2_SNOW_SF002_BANK_UNINSURED_ASSETS` | Spider 2.0-Snow (`sf002` / `FINANCE__ECONOMICS`) | 50 tables, 441 cols | 4,668 | 2,022 | **-56.7%** | 3 / 3 | **3 / 3** | Automatic prefix-family routing + `derived:join_key_type_mismatch` (`ID_RSSD` `NUMBER` vs `TEXT`) and non-zero `<sample_row>` (`0.0002089`). |
| `S2_SNOW_SF_BQ128_PATENT_CITATIONS` | Spider 2.0-Snow (`sf_bq128` / `PATENTSVIEW`) | 59 tables, 304 cols | 4,187 | 1,084 | **-74.1%** | 1 / 3 | **3 / 3** | Baseline distracted by 59 `PATENTSVIEW` tables (`WIPO` / `US_PATENT_CITATION` / `REGEXP_SUBSTR` syntax errors); slicer isolates `PATENT` + `APPLICATION` + 1-hop FK tables (`USPATENTCITATION`, `CPC_CURRENT`). |
| `S2_SNOW_SF_LOCAL336_F1_OVERTAKES` | Spider 2.0-Snow (`sf_local336` / `F1`) | 29 tables, 231 cols | 2,273 | 1,491 | **-34.4%** | 2 / 3 | **3 / 3** | Baseline `claude-sonnet-5-5` misclassified pit-stop vs start overtakes across the 29-table F1 DDL dump; slicer isolates `PIT_STOPS`, `LAP_POSITIONS`, `RETIREMENTS`, `RESULTS` with `<sample_row>`. |
| `ADE_F1003_TIE_BREAKING_RCA` | ADE-bench (`f1003` / `dbt f1`) | 52 models, 404 nodes | 7,879 | 3,068 | **-61.1%** | 3 / 3 | **2 / 3** (`3 / 3` at `pass@2`) | Automated AST `derived:nondeterministic_limit` invariant routes all 8 `LIMIT` models (`most_*` + `oldest_race_winners_in_modern_era`) with `<sql_definition>` and 1-hop upstream columns (`finishes_by_driver`). |
| `ADE_HELIXOPS_SAAS017_ROSTER_LINEAGE` | ADE-bench (`helixops_saas017` / `dbt helixops_saas`) | 29 models, 596 nodes | 9,277 | 1,513 | **-83.7%** | 0 / 3 | **3 / 3** | Baseline failed **0 / 3** across all 29 models due to column/filter confusion (`user_is_active` / `'ACTIVE'`); slicer isolates `int_workspace_roster` with `<columns>`, `<sql_definition>`, and upstream `stg_workspace_memberships` columns (`3 / 3`). |
| `SPOTIT_CHASM_TRAP_MULTI_FACT` | SpotIt+ / VeriEQL (`audit_sentinel`) | 24 tables | 1,313 | 1,594 | +21.4% (adds static invariants) | 3 / 3 | **3 / 3** | Automated `derived:high_fan_out_risk` invariant warns when 1:N child tables (`FACT_PAYMENT_ATTEMPTS` $\rightarrow$ `FACT_ORDERS`) require CTE pre-aggregation by composite key `(tenant_id, order_id)`. |

---

## 4. `ub-mode` Governance & Clean-Room Verification Summary

1. **`ub-graph . --base 4cde546`**: Passed with `exit 0` (`data_model=0 state_machine=0 evolution_regression=0 error_contract=0`; `dryer`: `No duplicate candidates found`).
2. **`ub-error-check datagraph_slicer/ benchmarks/`**: Passed with `violations=0 reviews=0`.
3. **Test Suite (`pytest -q`)**: `30 passed` (including `test_codex_astra_anti_overfitting_and_ub_mode_probes` covering unqualified self-equality rejection, non-neutral `CASE ELSE` rejection, AST top-level `AND` splitting, `DDL.csv` path preservation, and `derived:nondeterministic_limit` extraction).
4. **Fedora 43 Linux Container Smoke Test**: Verified wheel + `sdist` build and all 9 CLI subcommands in `fedora:43` (`Python 3.14.10`).
