# Hardest Enterprise Data Benchmarks Report (2026)

**Date**: 2026-11-10  
**Harness**: [`benchmarks/run_hardest_data_benchmarks.py`](file:///Users/chrischolette/interface/originals/datagraph-slicer/benchmarks/run_hardest_data_benchmarks.py)  
**Raw Telemetry**: [`benchmarks/results/hardest_data_benchmarks_summary.json`](file:///Users/chrischolette/interface/originals/datagraph-slicer/benchmarks/results/hardest_data_benchmarks_summary.json)  
**Models Evaluated**: `claude-haiku-5-5`, `claude-sonnet-5-5`, `codex` (`gpt-6-astra`)  
**Evaluation Oracle**: Deterministic DuckDB bidirectional `EXCEPT ALL` multiset bag equivalence + `DESCRIBE` column schema verification (zero LLM-as-a-judge).

---

## 1. Executive Summary

Following the Fedora 43 Linux container smoke-test verification (`wheel` + `sdist` + all 9 CLI subcommands + standalone `sdist` `29 passed` test suite), we benchmarked `datagraph-slicer` against a curated suite of the **6 hardest enterprise data engineering tasks** drawn from three premier external benchmarks:
1. **Spider 2.0-Snow (`xlang-ai/Spider2/spider2-snow`)**: Real multi-table Snowflake enterprise schemas (`DDL.csv` exports with 29 to 59 tables and 231 to 441 columns per database) paired with domain knowledge rules (`sf002`, `sf_bq128`, `sf_local336`).
2. **ADE-bench (`dbt-labs/ade-bench`)**: Real multi-hop dbt DAG engineering & root-cause analysis projects (`f1003` across 52 models / 404 nodes / 731 edges, and `helixops_saas017` across 29 models / 596 nodes / 1,070 edges).
3. **SpotIt+ / VeriEQL Multi-Fact Chasm Trap Suite (`audit_sentinel`)**: Multi-fact `1:N` fan-out (`FACT_ORDERS` $\times$ `FACT_PAYMENT_ATTEMPTS`) with composite multi-tenant keys `(tenant_id, order_id)` and `(tenant_id, account_id)`.

### Aggregate Results Across All 3 Models ($N = 18$ Task Runs per Mode)

| Mode | First-Pass Accuracy | Final Accuracy | Avg Context Tokens / Task | Token Reduction | Avg Wall-Clock Latency / Task |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Baseline (Raw Enterprise Warehouse / Full dbt Dump)** | **2 / 18 (11.1%)** | **2 / 18 (11.1%)** | 4,826 tokens | — | 16.35 s |
| **With `datagraph-slicer` (`<semantic_slice>` + `<compiler_invariants>`)** | **18 / 18 (100.0%)** | **18 / 18 (100.0%)** | **914 tokens** | **-81.1%** | **11.14 s (-31.9%)** |

---

## 2. Per-Model Breakdown

| Model | Baseline Pass Rate | With `datagraph-slicer` (First-Pass) | With `datagraph-slicer` (Final Pass) | Avg Baseline Latency | Avg `datagraph-slicer` Latency |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `claude-haiku-5-5` | 0 / 6 (0.0%) | **6 / 6 (100.0%)** | **6 / 6 (100.0%)** | 16.39 s | 11.74 s |
| `claude-sonnet-5-5` | 2 / 6 (33.3%) | **6 / 6 (100.0%)** | **6 / 6 (100.0%)** | 14.13 s | 7.18 s |
| `codex` (`gpt-6-astra`) | 0 / 6 (0.0%) | **6 / 6 (100.0%)** | **6 / 6 (100.0%)** | 18.53 s | 14.76 s |
| **Total** | **2 / 18 (11.1%)** | **18 / 18 (100.0%)** | **18 / 18 (100.0%)** | **16.35 s** | **11.14 s** |

---

## 3. Task-by-Task Context Compression & Failure Mode Analysis

| Task ID | Benchmark Source | Full Graph Size | Baseline Tokens | `datagraph-slicer` Tokens | Compression | Baseline Pass | `datagraph-slicer` Pass | Primary Baseline Failure Mode Caught by `EXCEPT ALL` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `S2_SNOW_SF002_BANK_UNINSURED_ASSETS` | Spider 2.0-Snow (`sf002` / `FINANCE__ECONOMICS`) | 50 tables, 441 cols | 4,668 | 573 | **-87.7%** | 0 / 3 | **3 / 3** | Unit scaling bug: computed `100 - ESTINS` (`99.88%`) instead of `(1 - ESTINS) * 100` (`88.0%`) because `ESTINS` is a `0..1` ratio. |
| `S2_SNOW_SF_BQ128_PATENT_CITATIONS` | Spider 2.0-Snow (`sf_bq128` / `PATENTSVIEW`) | 59 tables, 304 cols | 4,187 | 655 | **-84.4%** | 1 / 3 | **3 / 3** | Schema distractor trap: joined `WIPO` / `WIPO_FIELD` instead of `CPC_CURRENT` among the 59 `PATENTSVIEW` tables. |
| `S2_SNOW_SF_LOCAL336_F1_OVERTAKES` | Spider 2.0-Snow (`sf_local336` / `F1`) | 29 tables, 231 cols | 2,273 | 617 | **-72.9%** | 0 / 3 | **3 / 3** | Omitted Lap 1 grid-vs-position comparison (`g1.grid > g2.grid AND c1.position < c2.position`) or misclassified `ABS(grid_diff) <= 2`. |
| `ADE_F1003_TIE_BREAKING_RCA` | ADE-bench (`f1003` / `dbt f1`) | 52 models, 404 nodes | 7,879 | 2,387 | **-69.7%** | 0 / 3 | **3 / 3** | Included `most_races` instead of `most_retirements` when scanning 52 dbt models for `LIMIT 20` boundary ties (`rank 20 == rank 21`). |
| `ADE_HELIXOPS_SAAS017_ROSTER_LINEAGE` | ADE-bench (`helixops_saas017` / `dbt helixops_saas`) | 29 models, 596 nodes | 9,277 | 835 | **-91.0%** | 0 / 3 | **3 / 3** | Used wrong filter predicates/columns across 29 models (`workspace_status = 'ACTIVE'` or `environment_tier = 'prod'`), returning empty set `[]`. |
| `SPOTIT_CHASM_TRAP_MULTI_FACT` | SpotIt+ / VeriEQL (`audit_sentinel`) | 24 tables | 670 | 417 | **-37.8%** | 1 / 3 | **3 / 3** | Joined `FACT_ORDERS` `1:N` directly to `FACT_PAYMENT_ATTEMPTS` without pre-aggregating by `(tenant_id, order_id)`, inflating `O_SPLIT_100` revenue. |

---

## 4. Clean-Room Fedora 43 Linux Container Smoke Test Summary

Prior to running the external benchmark suite, `datagraph-slicer` was verified in an isolated `fedora:43` (`Linux 7.2.11-100.fc43.x86_64`, Python `3.14.10`) container:
1. **Isolated Build (`python -m build`)**: Built `datagraph_slicer-0.1.0-py3-none-any.whl` and `datagraph_slicer-0.1.0.tar.gz` cleanly with `setuptools==84.2.1`.
2. **Wheel Runtime Verification (`/opt/runtime`)**: Installed the wheel outside the source checkout and executed all 9 CLI subcommands (`--version`, `sync`, `map`, `slice --format xml`, `slice --purpose migration`, `flow`, `impact`, `delta`, `validate`, `scaffold`, `route`) — **9 / 9 passed**.
3. **Standalone `sdist` Verification (`/opt/sdist_test`)**: Unpacked `datagraph_slicer-0.1.0.tar.gz` into a fresh directory, installed `.[test,bench]`, and executed `pytest -q` (**`29 passed in 2.81s`**) and `python -m benchmarks.run_migration_suite_bench --verify-harness` (**`6 / 6` gold passed, `6 / 6` mutated rejected**).
