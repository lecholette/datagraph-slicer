# Multi-Model A/B Benchmark Results (`datagraph-slicer`, November 2026)

## 1. Executive Summary

We evaluated `datagraph-slicer` across four models (`claude-haiku-5-5`, `claude-sonnet-5-5`, `claude-opus-5-5`, and OpenAI `codex`) on three reproducible benchmark tracks:

1. **Track 1 — Warehouse Engineering A/B (`dbt-labs/ade-bench`)**:
   - **Suite**: 6 `helixops_saas` dbt tasks (`helixops_saas001`, `002`, `003`, `006`, `008`, `013`) spanning `easy`, `medium`, and `hard` difficulty tiers on native local `dbt-duckdb` (`TZ=UTC`, verified 100% pass with `sage` reference solutions).
   - **Conditions**: `baseline` (standard agent access to dbt repo + `dbt` CLI) vs. `with_datagraph_slicer` (pre-indexed `.datagraph/graph.sqlite` + `<datagraph_slicer_context>` + `datagraph-slicer` CLI/skill).
2. **Track 2 — Semantic Layer & Metric Governance A/B (`semantic-slice` + `dbt-labs/dbt-llm-sl-bench`)**:
   - **Suite**: 5 enterprise semantic SQL tasks testing non-additive ratio-of-sums formulas (`nrr`, `grr`), ERP GL reconciliation (`revenue_usd`), and grain/invariant compliance.
   - **Conditions**: `baseline_full_catalog` (`5,582` tokens of multi-view Semantic View DDLs + dbt models) vs. `with_datagraph_slice` (`datagraph-slicer slice --format xml --max-tokens 600`, averaging `182` tokens — a **96.7% context reduction**).
3. **Track 3 — End-to-End Database $\rightarrow$ Snowflake Semantic View & Cortex Analyst Migration A/B (`run_migration_suite_bench.py`, Codex Astra `gpt-6-astra` Spec)**:
   - **Suite**: 6 database-to-Semantic-View migration tasks (`M01`–`M06`) spanning MySQL 8.0 CDC replication (`TINYINT(1)`, composite tenant keys, soft deletes), 1:N payment retry fan-out prevention (`300.0` vs `600.0`), multi-currency FX conversion (`220.0` vs `200.0`), NRR ratio-of-sums vs. top-level `WHERE` traps (`0.96` vs `1.23`), `ACME_enhanced.ddl` P&C Insurance migration (`SV_ACME_INSURANCE`), and Cortex Analyst YAML + PII metadata leak prevention (`SV_METADATA_PII_LEAK`).
   - **Grader**: 5-Layer Deterministic Offline Grader (AST & symbol binding, Snowflake Semantic View compiler rules `SV_*`, PK/FK relationship DAG & composite key verification, relation-bound formula/predicate equivalence, and DuckDB numerical sentinel execution).
   - **Conditions**: `baseline` (raw MySQL/Snowflake DDLs + legacy reporting views, averaging `1,092` tokens) vs. `with_datagraph_slicer` (`datagraph-slicer scaffold` `<migration_slice>` averaging `489` tokens — **-55.2% context reduction** — plus deterministic `datagraph-slicer validate` compiler gate).

---

## 2. Track 1 Results: `dbt-labs/ade-bench` Warehouse Engineering A/B

| Model | Condition | Tasks Passed | `dbt test` Passed | Total Turns | Input Tokens (incl. Cache) | Output Tokens | Wall-Clock Time | Total Cost (`\$`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `claude-haiku-5-5` | `baseline` | `5/6` (`83.3%`) | `24/25` | `95` | `5,354,945` | `45,081` | `365.77s` | `\$0.1487` |
| `claude-haiku-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`25/25`** | **`69` (`-27.4%`)** | **`3,445,902` (`-35.7%`)** | **`27,369` (`-39.3%`)** | **`206.13s` (`-43.6%`)** | **`\$0.1162` (`-21.9%`)** |
| `claude-sonnet-5-5` | `baseline` | `5/6` (`83.3%`) | `24/25` | `42` | `2,434,301` | `12,225` | `150.59s` | `\$1.6335` |
| `claude-sonnet-5-5` | **`with_datagraph_slicer`** | `5/6` (`83.3%`) | `24/25` | **`24` (`-42.9%`)** | **`1,497,814` (`-38.5%`)** | **`6,375` (`-47.9%`)** | **`89.48s` (`-40.6%`)** | **`\$1.4309` (`-12.4%`)** |
| `claude-opus-5-5` | `baseline` | `6/6` (`100.0%`) | `25/25` | `41` | `2,371,051` | `15,422` | `246.94s` | `\$3.3330` |
| `claude-opus-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`25/25`** | **`40` (`-2.4%`)** | `2,569,154` (`+8.4%`) | **`12,160` (`-21.2%`)** | **`225.38s` (`-8.7%`)** | **`\$3.3241` (`-0.3%`)** |
| `codex` | `baseline` | `6/6` (`100.0%`) | `27/27` | `55` | `5,337,445` | `8,178` | `374.47s` | — |
| `codex` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`25/25`** | **`43` (`-21.8%`)** | **`4,356,562` (`-18.4%`)** | **`5,886` (`-28.0%`)** | **`315.47s` (`-15.8%`)** | — |

### Per-Task Breakdown (`dbt-labs/ade-bench`)

| Task ID | Difficulty | Description | Model | `baseline` (Pass / Turns / Time) | `with_datagraph_slicer` (Pass / Turns / Time) |
|---|---|---|---|---|---|
| `helixops_saas001` | Easy | Expose `billing_country` & `owner_team` on `dim_accounts` | `claude-haiku-5-5` | PASS (`9` turns, `28.27s`) | **PASS (`7` turns, `17.26s`, `-38.9%`)** |
| `helixops_saas001` | Easy | Expose `billing_country` & `owner_team` on `dim_accounts` | `claude-sonnet-5-5` | PASS (`8` turns, `25.83s`) | **PASS (`4` turns, `10.27s`, `-60.2%`)** |
| `helixops_saas001` | Easy | Expose `billing_country` & `owner_team` on `dim_accounts` | `claude-opus-5-5` | PASS (`7` turns, `35.73s`) | **PASS (`6` turns, `26.44s`, `-26.0%`)** |
| `helixops_saas001` | Easy | Expose `billing_country` & `owner_team` on `dim_accounts` | `codex` | PASS (`6` turns, `63.37s`) | **PASS (`4` turns, `36.40s`, `-42.6%`)** |
| `helixops_saas002` | Easy | Propagate `billing_country` & `owner_team` to `mart_account_360` | `claude-haiku-5-5` | PASS (`16` turns, `52.37s`) | **PASS (`9` turns, `24.72s`, `-52.8%`)** |
| `helixops_saas002` | Easy | Propagate `billing_country` & `owner_team` to `mart_account_360` | `claude-sonnet-5-5` | PASS (`6` turns, `18.27s`) | **PASS (`4` turns, `14.00s`, `-23.4%`)** |
| `helixops_saas002` | Easy | Propagate `billing_country` & `owner_team` to `mart_account_360` | `codex` | PASS (`9` turns, `52.27s`) | **PASS (`6` turns, `48.36s`, `-7.5%`)** |
| `helixops_saas006` | Medium | Reuse upstream `effective_monthly_value_usd` in `mart_account_360` | `claude-haiku-5-5` | **FAIL (`18` turns, `96.48s`)** | **PASS (`10` turns, `33.97s`, `-64.8%`)** |
| `helixops_saas006` | Medium | Reuse upstream `effective_monthly_value_usd` in `mart_account_360` | `claude-sonnet-5-5` | **FAIL (`8` turns, `30.46s`)** | **PASS (`3` turns, `14.52s`, `-52.3%`)** |
| `helixops_saas006` | Medium | Reuse upstream `effective_monthly_value_usd` in `mart_account_360` | `claude-opus-5-5` | PASS (`8` turns, `45.58s`) | **PASS (`6` turns, `35.46s`, `-22.2%`)** |
| `helixops_saas006` | Medium | Reuse upstream `effective_monthly_value_usd` in `mart_account_360` | `codex` | PASS (`10` turns, `49.26s`) | **PASS (`7` turns, `50.61s`, `-30.0% turns`)** |
| `helixops_saas008` | Hard | Fix `acct_stat` mapping in `stg_accounts` + downstream marts | `claude-haiku-5-5` | PASS (`19` turns, `69.18s`) | **PASS (`15` turns, `30.18s`, `-56.4%`)** |
| `helixops_saas008` | Hard | Fix `acct_stat` mapping in `stg_accounts` + downstream marts | `claude-opus-5-5` | PASS (`6` turns, `32.89s`) | **PASS (`5` turns, `28.21s`, `-14.2%`)** |
| `helixops_saas008` | Hard | Fix `acct_stat` mapping in `stg_accounts` + downstream marts | `codex` | PASS (`8` turns, `53.07s`) | **PASS (`8` turns, `45.11s`, `-15.0%`)** |
| `helixops_saas013` | Medium | Fix `is_recurring_line` classification in `stg_invoice_line_items` | `claude-haiku-5-5` | PASS (`15` turns, `60.75s`) | **PASS (`16` turns, `52.05s`, `-14.3%`)** |
| `helixops_saas013` | Medium | Fix `is_recurring_line` classification in `stg_invoice_line_items` | `claude-sonnet-5-5` | PASS (`9` turns, `33.34s`) | **PASS (`6` turns, `21.85s`, `-34.5%`)** |
| `helixops_saas013` | Medium | Fix `is_recurring_line` classification in `stg_invoice_line_items` | `codex` | PASS (`11` turns, `82.21s`) | **PASS (`9` turns, `67.08s`, `-18.4%`)** |

---

## 3. Track 2 Results: Semantic Layer & Bounded Context Slicing (`full_catalog` vs. `datagraph_slice`)

| Model | Condition | Accuracy (Passed) | Avg Warehouse Context Tokens | Total Output Tokens | Total Wall-Clock Time |
|---|---|---:|---:|---:|---:|
| `claude-haiku-5-5` | `baseline_full_catalog` | `1/5` (`20.0%`) | `5,582` | `8,018` | `62.74s` |
| `claude-haiku-5-5` | **`with_datagraph_slice`** | **`5/5` (`100.0%`)** | **`182` (`-96.7%`)** | **`4,548` (`-43.3%`)** | **`40.95s` (`-34.7%`)** |
| `claude-sonnet-5-5` | `baseline_full_catalog` | `5/5` (`100.0%`) | `5,582` | `2,766` | `35.65s` |
| `claude-sonnet-5-5` | **`with_datagraph_slice`** | **`5/5` (`100.0%`)** | **`182` (`-96.7%`)** | **`1,539` (`-44.4%`)** | **`27.40s` (`-23.1%`)** |
| `claude-opus-5-5` | `baseline_full_catalog` | `5/5` (`100.0%`) | `5,582` | `2,290` | `44.87s` |
| `claude-opus-5-5` | **`with_datagraph_slice`** | **`5/5` (`100.0%`)** | **`182` (`-96.7%`)** | **`1,609` (`-29.7%`)** | **`42.79s` (`-4.6%`)** |
| `codex` | `baseline_full_catalog` | `4/5` (`80.0%`) | `5,582` | `718` | `49.78s` |
| `codex` | **`with_datagraph_slice`** | **`5/5` (`100.0%`)** | **`182` (`-96.7%`)** | **`530` (`-26.2%`)** | **`39.45s` (`-20.8%`)** |

---

## 4. Track 3 Results: End-to-End Database $\rightarrow$ Snowflake Semantic View & Cortex Migration A/B

| Model | Condition | Tasks Passed (5-Layer Grader + DuckDB Sentinels) | Avg Context Tokens | Total Wall-Clock Time | Baseline Failure Modes Caught & Eliminated by `datagraph-slicer` |
|---|---|---:|---:|---:|---|
| `claude-haiku-5-5` | `baseline` | `1/6` (`16.7%`) | `1,092` | `104.26s` | `SV_SELF_REFERENTIAL_RELATIONSHIP`, `SV_UNKNOWN_TABLE`, `SV_UNKNOWN_COLUMN`, `SV_EXPRESSION_SYNTAX_ERROR`, `SV_MISSING_VERIFIED_QUERY`, `SV_SENTINEL_EXECUTION_FAILURE` |
| `claude-haiku-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`489` (`-55.2%`)** | `110.67s` | **0 issues (`100%` pass across all 6 tasks)** |
| `claude-sonnet-5-5` | `baseline` | `5/6` (`83.3%`) | `1,092` | `113.35s` | `SV_VQ_EXECUTION_ERROR` on `M06` Cortex YAML |
| `claude-sonnet-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`489` (`-55.2%`)** | **`89.83s` (`-20.7%`)** | **0 issues (`100%` pass across all 6 tasks)** |
| `claude-opus-5-5` | `baseline` | `3/6` (`50.0%`) | `1,092` | `176.88s` | `SV_DROPPED_ELIGIBILITY_FILTER` (`M01`, `M05`), `SV_VQ_EXECUTION_ERROR` (`M06`), `SV_SENTINEL_EXECUTION_FAILURE` |
| `claude-opus-5-5` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`489` (`-55.2%`)** | `212.33s` | **0 issues (`100%` pass across all 6 tasks)** |
| `codex` | `baseline` | `4/6` (`66.7%`) | `1,092` | `164.73s` | `SV_SENTINEL_EXECUTION_FAILURE` (`M03` FX conversion), `SV_MISSING_VERIFIED_QUERY` (`M06`) |
| `codex` | **`with_datagraph_slicer`** | **`6/6` (`100.0%`)** | **`489` (`-55.2%`)** | **`158.56s` (`-3.7%`)** | **0 issues (`100%` pass across all 6 tasks)** |

### Per-Task Breakdown (`run_migration_suite_bench.py`)

| Task ID | Migration Scenario & Sentinel Invariant | `claude-haiku-5-5` (`base` $\rightarrow$ `slicer`) | `claude-sonnet-5-5` (`base` $\rightarrow$ `slicer`) | `claude-opus-5-5` (`base` $\rightarrow$ `slicer`) | `codex` (`base` $\rightarrow$ `slicer`) |
|---|---|---|---|---|---|
| `M01_mysql_cdc_staging_survival` | MySQL 8.0 CDC `orders` + `accounts` $\rightarrow$ `SV_ACTIVE_ORDERS` (`300.00` USD sentinel; exclude soft-deleted/voided/test rows) | PASS $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** | FAIL (`SV_DROPPED_ELIGIBILITY_FILTER`) $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** |
| `M02_payment_attempts_fanout_bridge` | 1:N `payment_attempts` vs `orders` $\rightarrow$ `SV_ORDER_PAYMENTS` (`300.00` vs `600.00` retry fan-out trap) | FAIL (`SV_EXPRESSION_SYNTAX_ERROR`) $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** |
| `M03_multi_currency_fx_normalization` | Multi-currency `subtotal_cents` + `DIM_FX_RATES` $\rightarrow$ `SV_GLOBAL_BILLING` (`220.00` vs `200.00` unnormalized cents trap) | FAIL (`SV_UNKNOWN_COLUMN`) $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** | FAIL (`SV_SENTINEL_EXECUTION_FAILURE`) $\rightarrow$ **PASS** |
| `M04_nrr_ratio_of_sums_and_top_level_where` | Legacy `v_exec_retention` $\rightarrow$ `SV_EXEC_RETENTION` (`0.9600` ratio-of-sums vs `1.2300` `AVG` trap; no top-level `WHERE`) | FAIL (`SV_SENTINEL_EXECUTION_FAILURE`) $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** |
| `M05_acme_insurance_ddl_to_semantic_view` | `ACME_enhanced.ddl` (`CUSTOMERS`, `POLICIES`, `AGENTS`, `CLAIMS`, `PAYMENTS`) $\rightarrow$ `SV_ACME_INSURANCE` (`1500.00` sentinel; no self-FKs) | FAIL (`SV_SELF_REFERENTIAL_RELATIONSHIP`) $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** | FAIL (`SV_DROPPED_ELIGIBILITY_FILTER`) $\rightarrow$ **PASS** | PASS $\rightarrow$ **PASS** |
| `M06_cortex_analyst_yaml_pii_and_verified_queries` | Physical tables $\rightarrow$ Cortex Analyst YAML (`0.9600` Verified Query sentinel; zero `SV_METADATA_PII_LEAK`) | FAIL (`SV_MISSING_VERIFIED_QUERY`) $\rightarrow$ **PASS** | FAIL (`SV_VQ_EXECUTION_ERROR`) $\rightarrow$ **PASS** | FAIL (`SV_VQ_EXECUTION_ERROR`) $\rightarrow$ **PASS** | FAIL (`SV_MISSING_VERIFIED_QUERY`) $\rightarrow$ **PASS** |

---

## 5. Key Empirical Takeaways

1. **Lightweight Model Uplift (`claude-haiku-5-5` Matches `claude-opus-5-5` at 28.7x Lower Cost)**:
   - On Track 1 (`dbt-labs/ade-bench`), `claude-haiku-5-5` with `datagraph-slicer` improves from `5/6` (`83.3%`) to **`6/6` (`100.0%`)**, cutting wall-clock time by **-43.6%** (`365.77s` $\rightarrow$ `206.13s`), total input tokens by **-35.7%**, and cost by **-21.9%** (`\$0.1162` vs. `\$3.3330` for baseline `claude-opus-5-5`).
   - On Track 2 (`semantic-slice`), `claude-haiku-5-5` jumps from **`20.0%` (`1/5`)** with the full catalog (`5,582` tokens) to **`100.0%` (`5/5`)** with `<semantic_slice>` (`182` tokens). Without `datagraph-slicer`, `claude-haiku-5-5` hallucinated `customer_segment` from unrelated views in the catalog and queried non-additive measures (`nrr`, `grr`) as flat columns instead of expanding their `SUM(...) / SUM(...)` formulas.
   - On Track 3 (`run_migration_suite_bench.py`), `claude-haiku-5-5` jumps from **`16.7%` (`1/6`)** in `baseline` to **`100.0%` (`6/6`)** with `datagraph-slicer` (`scaffold` + `validate`).
2. **Eliminating Database-to-Semantic-View Migration Traps (`Track 3`)**:
   - When migrating raw MySQL/Snowflake DDLs and legacy SQL reporting views into Snowflake Native Semantic Views (`CREATE OR REPLACE SEMANTIC VIEW`) and Cortex Analyst YAML without `datagraph-slicer`, **not a single model achieved 100% in `baseline`** (`claude-haiku-5-5`: `1/6`, `claude-opus-5-5`: `3/6`, `codex`: `4/6`, `claude-sonnet-5-5`: `5/6`).
   - Common baseline failure modes included copying self-referential foreign keys (`CUSTOMERS.REFERRAL_CUSTOMER_ID`, `AGENTS.SUPERVISOR_ID`) directly into `RELATIONSHIPS` (`SV_SELF_REFERENTIAL_RELATIONSHIP`), dropping legacy `WHERE` eligibility filters (`SV_DROPPED_ELIGIBILITY_FILTER`) because `CREATE SEMANTIC VIEW` has no top-level `WHERE` clause, failing to multiply local cents by FX rates across joined tables (`SV_SENTINEL_EXECUTION_FAILURE`), and omitting or miswriting Cortex Analyst `verified_queries`.
   - With `datagraph-slicer scaffold` (`<migration_slice>`) and `datagraph-slicer validate`, **all 4 models (`claude-haiku-5-5`, `claude-sonnet-5-5`, `claude-opus-5-5`, and `codex`) achieved `6/6` (`100.0%`)** while reducing schema prompt context by **-55.2%** (`1,092` $\rightarrow$ `489` tokens).
3. **Upstream Reuse Discovery (`helixops_saas006`)**:
   - Task `helixops_saas006` requires adding MRR to `mart_account_360` by reusing `effective_monthly_value_usd` already computed in `int_account_billing_snapshot` (which itself derives from `int_subscription_history`), rather than recalculating from `list_price_usd`.
   - Both `claude-haiku-5-5` and `claude-sonnet-5-5` **failed** `helixops_saas006` in `baseline` (`96.48s` and `30.46s`), whereas with `datagraph-slicer` (`<upstream_dependencies>` + column lists), **both passed `3/3` tests on the first try** (`claude-sonnet-5-5` in `3` turns / `14.52s`; `claude-haiku-5-5` in `10` turns / `33.97s`).
4. **Consistent Turn & Latency Reduction Across Frontier Models**:
   - Even when frontier models (`claude-sonnet-5-5`, `claude-opus-5-5`, `codex`) already achieve high pass rates, `datagraph-slicer` eliminates multi-file SQL exploration turns — reducing `claude-sonnet-5-5` turns by **-42.9%** (`42` $\rightarrow$ `24`) and wall-clock time by **-40.6%**, and reducing `codex` turns by **-21.8%** (`55` $\rightarrow$ `43`) and wall-clock time by **-15.8%**.
