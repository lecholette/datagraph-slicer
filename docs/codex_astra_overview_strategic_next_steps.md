# Codex Astra Overview & Strategic Next Steps

**Repository:** `datagraph-slicer`

**Review date:** November 10, 2026, America/Los_Angeles

**Reviewed revision:** `b05058b` (`feat: add Snowflake Semantic View migration scaffold, SV_* compiler validator, and Track 3 MySQL-to-Cortex A/B benchmark`)

**Scope:** All tracked implementation modules, tests, benchmark runners and result JSONs, README, design/research documents, example SQL/YAML/manifest, package configuration, and agent skill artifacts. Generated environments and the external benchmark repositories are not part of this repository review.

**Output:** `docs/codex_astra_overview_strategic_next_steps.md`

This document distinguishes **recorded results**, **behavior reproduced during this review**, **findings from code inspection**, and **proposed work**. The historical model experiments were not rerun. Local tests and targeted adversarial probes were run without model calls or warehouse access. “Codex Astra” identifies this assessment and the earlier test plan; the stored `codex` results do not establish that the evaluated model was `gpt-6-astra`.

## 1. Executive assessment

Datagraph-slicer is a useful, compact, offline warehouse-context and diagnostic toolkit. It can index a small dbt-style repository, extract semantic formulas and selected lineage, produce concise model/metric context, explain some structural differences, and check a subset of Semantic View and Cortex YAML rules. Its most credible result is that **preselected, structured context plus task guidance can reduce discovery work and improve outcomes on these small local workloads**.

It is not yet a sound migration compiler, complete column-lineage engine, production privacy gate, or validated end-to-end MySQL-to-Cortex migration system. Several current checks can return success on demonstrably incorrect inputs. This is more consequential than ordinary missing syntax support: consumers cannot currently distinguish “proved within the supported subset” from “not inspected.”

The three tracks provide complementary evidence:

| Track | What exists | Strongest evidence | Boundary of the claim |
|---|---|---|---|
| 1: warehouse engineering | Multi-turn CLI agents edit dbt repositories; local DuckDB/dbt singular tests grade the result | Six selected ADE tasks across four recorded model labels; lower recorded turns/time in each assisted model aggregate | One project family, one recorded trial per task/arm/model, modified local evaluator, unequal test totals in one pair |
| 2: semantic context | Five SQL-generation questions, full catalog versus an oracle-selected metric slice | Large reduction in supplied warehouse-context characters; higher or unchanged heuristic pass counts | No result execution, no automatic routing evaluation, comments can satisfy the grader |
| 3: migration artifacts | Five Semantic View generation tasks and one Cortex YAML task, selected validation rules, numerical DuckDB sentinels, one assisted repair opportunity | All 24 assisted records pass the current grader; six gold and six supplied bad fixtures behave as intended | Prebuilt physical marts; no authored dbt pipeline, live MySQL, Snowflake compiler, Cortex calls, or independent five-layer equivalence proof |

The immediate strategic investment should be **trustworthy binding and trustworthy grading**, followed by one complete agent-authored migration and a live Snowflake acceptance job. A thin CLI/CI/MCP delivery layer is appropriate once it exposes honest completeness and support boundaries. More model runs against the present grader would increase the amount of recorded evidence without fixing what that evidence measures.

### 1.1 Verification performed for this assessment

At the reviewed revision:

- `PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider`: **18 passed in 0.92s**.
- `PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m benchmarks.run_migration_suite_bench --verify-harness`: **six gold passes and six supplied mutation rejections**; exit 0.
- Temporary local adversarial probes reproduced the findings in §4 and §5. They did not modify the implementation, checked-in fixtures, or historical result files.
- Environment: Python **3.14.0**, SQLGlot **30.30.0**, PyYAML **6.0.3**, Jinja2 **3.1.6**, DuckDB **2.0.0**, pytest **9.2.0**.
- The external `source/ACME_enhanced.ddl` path was absent. The harness verification therefore used its embedded five-table fallback. The historical result JSON does not identify which DDL digest it used.

These passing tests establish regression coverage for the implemented examples. They do not invalidate the independently reproduced false passes below.

## 2. What has been built and proven across the three tracks

### 2.1 Track 1 — dbt-labs/ade-bench warehouse engineering A/B

**Implementation:** [run_benchmark.py](../benchmarks/run_benchmark.py), especially `prepare_ade_workspace`, `run_agent_on_workspace`, `_precompute_slicer_context_for_prompt`, and `evaluate_ade_workspace`.

**Evidence:** [ade_bench_all_models.json](../benchmarks/results/ade_bench_all_models.json), corroborated by the four per-model JSON files. The combined file contains 48 records, not independent repetitions of the per-model files.

The published subset is `helixops_saas001`, `002`, `003`, `006`, `008`, and `013`. Each trial copies an external dbt project and DuckDB database into a temporary workspace, applies task setup, runs the candidate CLI, and then injects evaluator seeds/tests. The assisted arm adds a prebuilt graph, up to three model slices at 1,200 estimated tokens each, an agent skill, and instructions encouraging direct edits and `dbt run`. The environment explicitly sets `TZ=UTC`.

| Recorded model label | Task passes, A → B | Turns, A → B | Recorded agent seconds, A → B | Reported cost, A → B |
|---|---:|---:|---:|---:|
| `claude-haiku-5-5` | 5/6 → 6/6 | 95 → 69 | 365.77 → 206.13 | $0.1487 → $0.1162 |
| `claude-sonnet-5-5` | 5/6 → 5/6 | 42 → 24 | 150.59 → 89.48 | $1.6335 → $1.4309 |
| `claude-opus-5-5` | 6/6 → 6/6 | 41 → 40 | 246.94 → 225.38 | $3.3330 → $3.3241 |
| `codex` | 6/6 → 6/6 | 55 → 43 | 374.47 → 315.47 | Not measured |

A = `baseline`; B = `with_datagraph_slicer`. Costs are stored CLI-reported values, not independently reconciled billing. Zero-valued Codex cost fields mean missing instrumentation, not free execution.

The strongest scenario is upstream reuse in `helixops_saas006`: the task requires reusing `effective_monthly_value_usd` from the upstream billing snapshot. Both Haiku and Sonnet fail in baseline and pass with assistance. This supports a concrete mechanism: supplying the right upstream output columns can avoid unnecessary rediscovery or incorrect recomputation. It does not isolate which part of the graph/tool/instruction bundle caused the gain.

**Accounting qualifications:**

- Claude’s reported input totals combine ordinary input, cache-read, and cache-creation fields. For Opus that total increases from **2,371,051 to 2,569,154** despite reduced time and output tokens. The tool does not universally reduce input volume.
- The README’s Codex input totals are the sum of stored `input_tokens` and `cache_read_tokens`: **5,337,445 → 4,356,562**. The underlying `input_tokens` fields are **2,779,237 → 2,282,066**, a **17.9%** decrease. The runner does not establish whether cached input is an additional or overlapping quantity for that CLI version. Preserve the raw fields and resolve their semantics before presenting a cross-provider total.
- Claude “turns” comes from `num_turns`; Codex “turns” counts completed command-execution events. These are useful within-provider comparisons, not a common cross-provider unit.
- The timer starts after assisted context preparation. Final evaluation is also outside it. Report these numbers as agent-call time, not complete task wall time.

**Evaluator limits:**

1. The local equality macro uses bidirectional `EXCEPT`, which has set semantics. Duplicate-count differences can survive. Use duplicate-sensitive comparisons plus schema checks.
2. `_generate_auto_tests` builds a `cols_to_include` variable but never passes it into its equality macro. Inclusion configuration is therefore not implemented by this adapter.
3. Grading selects `test_type:singular`, not the complete generic and singular dbt test population. `WARN` and `SKIP` are omitted from the reported denominator.
4. Codex baseline reports **27/27** tests while assisted reports **25/25**. Candidate-added tests may explain it, but artifacts do not establish the reason. Freeze evaluator-owned check IDs and count candidate tests separately.
5. Setup, seed, and evaluation subprocesses often use `check=False` without explicit failure classification or timeouts. A failed preparation step can become an apparent model failure.
6. Temporary directories are organizational isolation, not a security boundary. The agent invocations can access the host; Claude and Codex warehouse runs bypass normal approval/sandbox controls. Hidden answers, neighboring repositories, credentials, or global configuration are not demonstrably excluded.
7. CLI paths and the external ADE root are machine-specific; no upstream revision or fixture digest is stored. The runner’s default task list contains ten tasks, whereas the published experiment uses six.
8. A `slicer_calls` field exists but is not populated by the trial construction. The experiment cannot establish actual tool adoption from that field.

**Assessment:** promising execution-grounded evidence of a workflow efficiency benefit on a narrow dbt workload. It does not establish broad ADE leaderboard performance, independent model parity, or production migration reliability.

### 2.2 Track 2 — semantic-slice bounded context extraction A/B

**Implementation:** [run_semantic_slice_bench.py](../benchmarks/run_semantic_slice_bench.py).

**Primary evidence:** [semantic_slice_all_models.json](../benchmarks/results/semantic_slice_all_models.json), 40 records.

The five cases cover consolidated NRR, hierarchy retention, recognized revenue, GRR, and monthly NRR. Several cases share the same metric/formula family. The sliced arm calls `slice_semantic_context` using the case’s supplied `target_metric`; `route_data_prompt` is imported but not used. This is an **oracle-anchor context experiment**.

| Recorded model label | Heuristic passes, full → slice | Output tokens, full → slice | Model-call seconds, full → slice |
|---|---:|---:|---:|
| `claude-haiku-5-5` | 1/5 → 5/5 | 8,018 → 4,548 | 62.74 → 40.95 |
| `claude-sonnet-5-5` | 5/5 → 5/5 | 2,766 → 1,539 | 35.65 → 27.40 |
| `claude-opus-5-5` | 5/5 → 5/5 | 2,290 → 1,609 | 44.87 → 42.79 |
| `codex` | 4/5 → 5/5 | 718 → 530 | 49.78 → 39.45 |

The recorded warehouse-context estimates are **5,582 → 182.8** on average, a **96.7%** reduction. The README rounds the latter to 182. These are character-derived estimates, not measured tokenizer counts. Recorded total input reductions are much smaller: approximately **3.8%, 4.6%, 4.6%, and 14.4%**, respectively. The surrounding CLI/session overhead is substantial; warehouse-context compression is not equivalent to total billed-input compression.

The fixture actually contains **nine SQL models and four Semantic View files**, not the seven-view/eighteen-model workload described in the runner’s introductory text. `_build_full_catalog_context` optionally appends the first 14,000 characters of an external `ACME_small.ddl`. This makes the baseline depend on local file availability and potentially truncates DDL mid-statement. It does not run the external dbt semantic-layer benchmark’s question set or its MetricFlow/MCP strategies.

**What the grader checks:** SQLGlot can parse something, an allowed table name occurs somewhere in the raw string, required formula regexes match, and forbidden regexes do not match. It does not bind table/column symbols, execute SQL, verify dates, verify grouping, compare result rows, or validate the native Semantic View query interface.

**Reproduced false pass:**

```sql
SELECT 0 /* SV_FINANCE_IR SUM(p2_arr_usd) / SUM(p1_arr_usd) */
```

This passes `sem_01_consolidated_nrr`. The allowed relation and required formula occur only in a comment; the executable query returns a constant. The reported “accuracy” is therefore heuristic conformance, not answer accuracy.

Verified-query context also overlaps the question family: the May NRR example is supplied directly in the slice. That is a legitimate retrieval treatment when labeled, but requires a VQR ablation and held-out paraphrases/periods to measure generalization. The example calls its question “Consolidated NRR” while filtering `hierarchy = 'Standalone'`; its semantic intent requires reconciliation before becoming a gold reference.

An additional result file, [semantic_slice_results.json](../benchmarks/results/semantic_slice_results.json), includes ten `gemini-default` failures with empty output and zero token counts. Their cause is not preserved. Report these as unresolved invocation/output failures rather than silently treating them as model reasoning evidence or an additional successful experiment.

**Assessment:** strong evidence that the current serializer can make this supplied context much shorter, and a useful generation-quality signal. Execution accuracy, routing quality, semantic preservation, and generalization remain unproven.

### 2.3 Track 3 — MySQL → dbt → Snowflake Semantic View → Cortex migration A/B

**Implementation:** [run_migration_suite_bench.py](../benchmarks/run_migration_suite_bench.py).

**Evidence:** [migration_suite_ab_summary.json](../benchmarks/results/migration_suite_ab_summary.json), 48 records.

| Task | Artifact requested | Numerical check actually performed | Important untested obligation |
|---|---|---|---|
| M01 | `SV_ACTIVE_ORDERS` DDL over existing orders/accounts | Eligible order revenue = 300 | CDC ingestion, authored staging, account deletion cases, multiple tenants |
| M02 | `SV_ORDER_PAYMENTS` DDL | One order-revenue metric = 300 | Simultaneous order revenue and gateway fees; all declared dimensions and required outputs |
| M03 | `SV_GLOBAL_BILLING` DDL | Paid USD/EUR invoices = 220 | Dated FX, missing/duplicate rates, decimal rounding, refunds |
| M04 | `SV_EXEC_RETENTION` DDL | Global NRR = 0.96 | Zero denominator, monthly/cohort grouping, multiple segments, uniqueness of declared keys |
| M05 | Insurance DDL over supplied or fallback schema | Eligible claim amount = 1,500 | Premium/claim coexistence, loss ratio, full external schema coverage |
| M06 | Cortex semantic-model YAML | First VQ returns some numeric cell near 0.96 | YAML deployment, logical query binding, every VQ, actual Cortex answers and policy enforcement |

The shared source includes a backtick-quoted MySQL `raw_accounts` definition and already-prepared Snowflake mart schemas. No task asks the candidate to write or execute the staging/intermediate/mart SQL. There is no MySQL server, CDC event fold, dbt build, Snowflake connection, or Cortex request. M01’s “CDC staging survival” is a semantic-expression/filter task over static mart data.

| Recorded model label | Passes, baseline → assisted | Seconds, baseline → assisted | Time change |
|---|---:|---:|---:|
| `claude-haiku-5-5` | 1/6 → 6/6 | 104.26 → 110.67 | +6.1% |
| `claude-sonnet-5-5` | 5/6 → 6/6 | 113.35 → 89.83 | −20.7% |
| `claude-opus-5-5` | 3/6 → 6/6 | 176.88 → 212.33 | +20.0% |
| `codex` | 4/6 → 6/6 | 164.73 → 158.56 | −3.7% |

The recorded context estimates average **1,091.67 → 488.67** (nominally −55.2%). However, the baseline counts the **entire initial prompt**, while the assisted arm counts **only `slice_xml`**, excluding its detailed task prompt and any repair prompt. These fields have different denominators. Recompute complete prompt estimates and actual provider usage before treating −55.2% as a fair prompt-cost result.

The pass gains are real properties of the saved records, with three major experimental confounders:

1. **Different instructions.** Baseline receives a short migration request; assistance receives `task['prompt']` with explicit key, filtering, formula, PII, and VQ requirements. For M06, the baseline does not explicitly require a VQ while absence of a VQ is a graded failure.
2. **Different opportunity to repair.** Only the assisted arm gets a second call after failure. Feedback includes full grader issues, including numerical sentinel failures, under a heading claiming to be CLI compiler diagnostics. The production validator alone does not run those numerical checks.
3. **No saved attempt history.** Results retain final status, total model-call seconds, one context estimate, sentinel value, and issue codes. They omit initial/final candidate artifacts, repair count, full prompts, model usage, exact model identity/settings, and fixture/version digests. Regrading historical submissions is impossible from these files alone.

The repair prompt also omits the prior draft and invokes an ephemeral/new call. This is diagnostic-conditioned regeneration, not a stateful migration-editing loop.

**A subtle context bug:** `build_migration_slice` filters `models` to `target_tables` before identifying legacy reporting views. All benchmark calls supply physical target tables; the relevant `v_*` model is filtered out. Reproduced M01 output has **zero legacy views**. The assisted task’s detailed prompt supplies much of the business meaning the slice is claimed to recover.

**Assessment:** a promising artifact-generation-plus-feedback demonstration. Describe it as such until a candidate authors the entire transformation pipeline and passes an independent, stricter oracle and live acceptance checks.

## 3. Architecture worth preserving

The implementation is small enough to reason about directly and has good reuse boundaries. Avoid replacing it with a distributed catalog or a general-purpose autonomous framework.

```mermaid
flowchart LR
    A[SQL / DDL / YAML / manifest] --> B[Extraction and binding]
    B --> C[SQLite graph]
    C --> D[Slice / route / map]
    C --> E[Flow / impact / delta]
    C --> F[Offline validator / scaffold]
    D --> G[Candidate agent]
    F --> G
    G --> H[Candidate artifacts]
    H --> I[Independent evaluator: proposed]
    I --> J[Live Snowflake / Cortex acceptance: proposed]
```

- **Local operation:** indexing and diagnostics do not need warehouse credentials or an LLM call. This is valuable for developer feedback and reproducible CI.
- **Shared data structures:** `DataNode`, `DataEdge`, `VerifiedQuery`, and `Diagnostic` provide a common vocabulary. Dataclasses are already available; extend these deliberately rather than inventing a second parallel domain model.
- **Reasonable dependencies:** SQLite is standard library; SQLGlot, PyYAML, and Jinja2 provide useful parsing/rendering primitives. DuckDB is confined to benchmark execution, though it needs an explicit install extra/lock.
- **Atomic replacement on sync:** extraction precedes the write transaction; table replacement/inserts occur in `with self.db`. The unchanged-content shortcut avoids parsing when files and target metadata match.
- **Useful local diagnostics:** opaque Jinja and SQL parse failures can be recorded, ambiguity can be requested explicitly, and small ordinary semantic slices refuse insufficient budgets rather than clipping SQL mid-string.
- **Business-aware context:** formulas, declared invariants, keys, selected upstream models, and VQs are more useful than an undifferentiated catalog dump. The measured Track 1 reuse scenario is a concrete example.
- **Selected governance checks work:** supplied tests cover denominator changes, removed predicates, cycles involving multiple models, a staging-to-mart violation, and selected PII flows. The migration verifier adds executable sentinels that catch errors regexes alone would miss.

These strengths justify continued development. Their value increases when unknown or unsupported analysis becomes explicit.

## 4. Architectural audit: strengths, blind spots, and concrete remedies

### 4.1 Ingestor: identity and binding are the foundational P0

**Sources:** [ingestor.py](../datagraph_slicer/ingestor.py), `parse_sql_model_ast` (line 366), `parse_semantic_view_sql` (696), `parse_snowflake_ddl_schema` (989), `parse_cortex_semantic_yaml` (1181), `extract_workspace` (1327).

**Identity collision — reproduced.** Physical tables use `model:<leaf>`, columns use `col:<leaf>.<column>`, and Semantic Views use the last name component. Indexing `DB_A.S.ORDERS` and `DB_B.S.ORDERS` leaves one model, `DB_B.S.ORDERS`. Different column sets could leave a mixture of child nodes. Lowercased leaf-name lookup and first-match resolution further erase namespace and quoted-case distinctions.

**Qualified binding error — reproduced.** Given models `a` and `b` that both expose `amount`, an output query explicitly selecting `b.amount` binds its `PROJECTS_COLUMN` edge to `col:a.amount` when `a` is the first upstream model. Projection extraction keeps column leaf names, not qualifiers; the binder scans upstreams until one contains that name. This affects lineage, PII propagation, future semantic fingerprints, and impact precision.

**dbt compilation is partial.** Manifest parsing reads selected model configuration, sources, and exposures; it does not preferentially analyze validated `compiled_code`, bind by `unique_id`/`relation_name`, or import the full manifest dependency graph. `ref(package, model)` drops package identity. Project `vars` are not passed into `parse_sql_model_ast`’s renderer. `is_incremental()` is fixed false without an incremental-branch diagnostic. `this` and target schema are stubs. A compiled manifest does not currently rescue an opaque raw macro.

**Opaque fallback can invent precision.** Unknown Jinja expressions become literal `1`, control tags are removed, and resulting SQL may still produce apparently ordinary column nodes. Recording `jinja_opaque` is useful, but downstream consumers do not carry a completeness boundary or refuse security/correctness conclusions based on those nodes.

**SQL scope is approximated.** CTE IDs omit nested scope identity. CTE passthrough resolution scans reversed CTE definitions by matching output name rather than the actual source scope. `find_all` can traverse nested scopes; `parsed.find(Select)` can select one arm of a set operation. Stars expand from known local CTEs rather than a complete catalog, and `UNION ALL` branches are not independently modeled by ordinal. Direct physical `FROM` references do not establish the same relation dependencies as dbt `ref()`/`source()`. WHERE/HAVING/QUALIFY predicates are flattened into lists, losing execution phase and population semantics.

**DDL support improved, but remains a subset.** Backticks, composite PK/FK lists, unsigned type strings, self-reference metadata, and a `TINYINT(1)` flag are implemented and tested. They do not perform source-type conversion or CDC semantics. Regex/token scanning is not a complete dialect grammar: defaults, unique candidate keys, CHECK domains, generated columns, collations, quoted identifiers containing punctuation/spaces, comments, multi-statement mixed files, and temporal semantics need either explicit support or diagnostics. A `.ddl` file containing both table and view statements can take the table path and omit its views.

**Grain is not uniqueness.** Declared grain can win over actual GROUP BY; multiple individually `unique` columns are combined into one grain string; declared/tested/inferred provenance is not consistently distinguished. The supplied cohort fixture itself has mismatched key descriptions across schema metadata, DDL, and projections. A declared key is an assertion to test, not observed data quality.

**Remedy:** use fully qualified relation identities and dbt unique IDs; retain scope, qualifier, source position, quote semantics, and candidate bindings through extraction; bind only after all schemas are known. Reuse SQLGlot’s scoped AST facilities for the supported subset. Emit `unbound`, `ambiguous`, and `unsupported` outcomes instead of guessing. Changing IDs reaches every consumer, snapshot format, anchor API, fixture, and result contract; bump the graph schema/engine identity and rebuild caches.

### 4.2 Validator: useful linter, not yet a compiler or equivalence engine

**Sources:** [validator.py](../datagraph_slicer/validator.py), `validate_semantic_view_ddl` (57), `_check_expr_columns` (277), `validate_cortex_yaml` (386).

**DDL grammar is not fully consumed — reproduced.** A valid-looking header and recognized blocks are enough to reach validation. `RELATIONSHIPS (nonsense)` is silently ignored and can still return `valid=true`. Unknown trailing clauses, duplicate logical names, multiple statements, unsupported expression forms, and statement-order rules lack full grammar validation. The top-level WHERE scanner is quote/depth aware only in a limited sense; comments can affect depth before line comments are removed.

**Column checks fail open.** Table binding uses leaf names. If a relation has no known columns, an empty `valid_cols` disables unknown-column checks. Unqualified names are accepted if they exist in the union of all table column sets, without requiring unique ownership. Logical facts are mixed into valid names; expression dependency cycles and proper fact/dimension/metric level rules are not established. SQLGlot accepting an expression is not proof that Snowflake accepts the containing semantic definition.

**Relationships check declarations, not data.** Arity, selected PK comparisons, self-alias relationships, and directed cycles are checked. Candidate `UNIQUE` keys, actual parent uniqueness, nullable/orphan handling, ordered FK-to-key correspondence, key-type compatibility, alternate paths, and aliases of the same physical relation are not comprehensively validated. Set comparisons can miss a semantically wrong pairing even when key names are present.

**Eligibility uses substring search — reproduced false positive and false negative.** Required predicates are lowercased, split with regex on `AND`, stripped of simple qualifiers, and searched in raw SQL or model-filter strings. A comment containing the required predicates satisfies the check. Conversely, replacing `!=` with equivalent `<>` in M04 gives the correct sentinel **0.96** but fails `SV_DROPPED_ELIGIBILITY_FILTER`. Lowercasing literal values can conceal differences such as `'REJECTED'` versus `'rejected'`; the numerical layer caught that particular mutation, but the predicate check did not. Splitting text on `AND` also mishandles constructs such as BETWEEN and strings.

Without explicit requirements, the validator collects predicates from every model whose path/name looks like a reporting view, not the target’s dependency cone. That can impose unrelated business rules. A predicate occurring in one unused fact does not establish that every relevant metric, count, dimension group, or denominator uses it.

**Cortex YAML is a permissive scan — reproduced.** `{}` and duplicate mapping keys both return valid. The docstring promises duplicate-key checking, but `yaml.safe_load` silently accepts repeated keys. Unknown physical tables can produce empty column sets and escape validation. Column lookup by DDL file includes columns of other tables in that file: `order_status` was accepted on `DIM_ACCOUNTS`. Only simple bare expressions are grounded; `SUM(missing_column)` and other complex expressions are not structurally bound by this path. Invalid scalar/list field shapes can raise ordinary Python exceptions rather than stable diagnostics.

**The platform contract is broader than the implementation.** Current official DDL supports `UNIQUE` candidate keys and additional metric constructs. Inline SQL logical tables are documented and became generally available June 26, 2026. Treat unsupported valid syntax as `UNSUPPORTED_FEATURE`, not necessarily invalid Snowflake. Keep project conventions separate from platform legality. [CREATE SEMANTIC VIEW](https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view), [inline logical tables](https://docs.snowflake.com/en/user-guide/views-semantic/inline-view), [GA release note](https://docs.snowflake.com/en/release-notes/2026/other/2026-06-26-semantic-views-inline-view-ga).

**Remedy:** first make structural requirements fail closed, reject duplicate keys, validate input types, require full parse consumption, and expose the supported profile. Then bind all symbols and implement conservative predicate/formula checks over bound ASTs. General SQL equivalence is not the goal: return `not_proven` when evidence is insufficient, and delegate numerical equivalence to an independent oracle.

### 4.3 Privacy: detection cannot currently authorize disclosure

**Sources:** `is_pii_column_name`, `parse_sql_model_ast`, the propagation pass in `extract_workspace`, and `validate_cortex_yaml`.

PII names are detected by a narrow regex and optional schema metadata. A formula containing any substring of `mask`, `sha2`, `md5`, or `hash` is treated as masked. **Reproduced:** `customer_email || 'hash' AS contact` produces a PII-tagged column with `unmasked_pii=false`, although it preserves the complete original email. A column or function name containing “unmasked” can also contain the trusted substring.

Taint propagates only over `PROJECTS_COLUMN`, not all transformations that can disclose identifiers. Source YAML columns are not fully materialized, so taint can begin too late or miss sources entirely. A declared masking-policy string is trusted without verifying policy existence, attachment, or role behavior. Hashes should retain a pseudonymized/sensitive classification until an explicit policy permits exposure.

The YAML scan covers selected `sample_values` and VQ SQL literals, but not every description, question, synonym, custom instruction, comment, generated slice, or diagnostic. A raw PII field without sample values can escape the scan. The sample-value diagnostic echoes the detected sensitive value, potentially transferring it into CI logs or repair prompts.

**Remedy:** preserve provenance and sensitivity separately from approved release policy; recognize transformations structurally; retain taint through aliases and relevant aggregate/string operations; redact diagnostic values; scan every agent-visible metadata surface. Live role tests remain necessary before claiming enforcement. Treat repository metadata as untrusted data, never as higher-priority agent instructions.

### 4.4 Flow: structural explanation with important omissions

**Source:** [flow.py](../datagraph_slicer/flow.py), `_assess_join_fan_out_risk` (88), `_collect_lineage_chain` (111), `trace_flow` (308).

The current flow implementation walks model dependencies and searches CTE/output formulas by watched names. It is not a traversal of a fully bound column dependency graph. It chooses the first upstream physical model for a semantic measure, adds downstream models, reverses a breadth-first list rather than computing a general topological order, and labels all shared upstream models as `lca_models`. These are useful candidates, not a minimal column meet frontier.

**Reproduced omissions:**

- `SELECT amount FROM raw WHERE amount > 0` stores the model predicate but returns an empty flow-filter list. `_collect_lineage_chain` collects filters/joins from CTE nodes, omitting top-level-only gates.
- Forward and backward calls return the same chain; `direction` is recorded in the response rather than controlling traversal.
- With a joined table keyed by `id`, `JOIN a AS x ON left_table.id = x.b_id` reports `fan_out_risk='none'`. The heuristic checks whether the token `id` appears anywhere in ON, not whether the joined side’s key participates in equality.

Qualified names, implicit aliases, expression joins, nullable keys, and uniqueness violations further limit fan-out classification. Name/keyword endpoint heuristics include domain-specific synonyms such as NetSuite/ERP and can silently choose a candidate. The renderer’s comparative `data_only` behavior is not equivalent to stripping all control information from the JSON payload.

**Remedy:** traverse bound value edges in the requested direction; attach scoped WHERE/HAVING/QUALIFY/ON effects; distinguish shared ancestors from the true comparison frontier; make fan-out “none” require proven right-key coverage and data/contract evidence. Return boundaries and completeness. Static differences cannot attribute a dollar variance without data execution.

### 4.5 Delta: catches local edits but misses semantic dependency changes

**Source:** [delta.py](../datagraph_slicer/delta.py), `_model_dependency_graph` (55), `_classify_formula_drift` (67), `compute_data_delta` (86).

The implementation compares measure formula strings after qualifier-stripping normalization, grain strings, sets of predicates, PII flags, selected dependency cycles, and head layer violations. The iterative Tarjan implementation is a good basis for cycle detection.

**Reproduced false negatives:**

- `SUM(o.amount)` → `SUM(r.amount)` in a two-table Semantic View produces **zero findings**. The parser can store relation-bound `formula_norm` metadata, but delta recomputes normalization without the alias map.
- Changing an upstream mart output from `amount AS revenue` to `amount * 100 AS revenue`, while preserving the semantic `SUM(m.revenue)`, produces **zero findings**.
- A direct `ref('a')` self-cycle in model `a` produces no `new_cycles`; `_model_dependency_graph` removes `src == tgt` edges even though Tarjan supports self-cycles.

Other missing checks include consumed-column removal, source/type/precision changes, PK/FK weakening, join changes, semantic relationships, policy changes, expression dependency cycles, and VQ invalidation. Existing `local_hash`/`fp_rows` metadata is not a transitive semantic fingerprint. Removed models/CTEs are skipped by portions of the comparison, potentially losing predicate evidence. The denominator classifier splits rendered SQL on its first `/`, which is not a reliable AST distinction for nested divisions or literals.

Head layer violations are absolute findings while cycles are base/head differences; make that distinction explicit. A clean delta alone does not establish valid head state.

**Remedy:** use bound identity-aware expressions and transitive value/row fingerprints; report the first changed origin and affected consumers; preserve self-edges; add absolute head validation; compare types, ordered key tuples, joins, policies, and VQ dependencies. Keep rename equivalence and semantic changes as separate tested cases.

### 4.6 Store: atomic writes, but incomplete freshness and snapshot semantics

**Source:** [store.py](../datagraph_slicer/store.py), `sync` (187), `read_snapshot` (372), `verify_freshness` (377), `resolve_anchor` (428).

- **Warm no-op caching is real; incremental extraction is not.** Any file change calls `extract_workspace` over all blobs and rewrites the graph. `files_reparsed=len(changed_files)` reports changed/deleted path count, not actual parser work. The warm-cache test validates that counter without instrumenting extraction calls.
- **Read snapshots are not pinned — reproduced.** `read_snapshot` checks optional freshness and yields without opening a read transaction. Two node queries inside one context saw **2 then 4 nodes** after a second connection synced another file. Atomic writes do not guarantee a consistent multi-query read.
- **New files are missed — reproduced.** Freshness hashes only indexed paths. Adding a supported SQL file passes `verify_freshness`; missing workspace roots also return without an error.
- No engine/parser/config fingerprint participates in the no-op decision or base/head compatibility. A dependency upgrade can leave old interpretations cached.
- Filesystem and Git revision discovery differ: working-tree scans exclude hidden/dependency paths, Git scans do not apply the same filtering. The working-tree scanner includes generated SQL under `target` and other directories because it does not honor dbt model paths. Repeated filenames can overwrite models.
- Git revision reads start one `cat-file` subprocess per blob and have no timeout. This is a likely scale bottleneck, not a measured one.
- Strict ambiguity is opt-in; default consumers frequently take the first match. Wrong qualifiers can fall through to leaf matching.

**Remedy:** first pin read transactions and compare complete discovered path sets, engine identity, and immutable resolved revisions. Correct cache counters before optimizing. Later cache file-local extraction and rebind affected dependencies, preserving a full-rebuild equivalence test. Do not add a database service for this problem.

### 4.7 Slicing, routing, impact, and CLI contracts

**Sources:** [slicer.py](../datagraph_slicer/slicer.py), [impact.py](../datagraph_slicer/impact.py), [cli.py](../datagraph_slicer/cli.py), [README](../README.md), and the [packaged agent skill](../.claude/skills/datagraph-slicer/SKILL.md).

| Area | Current behavior and consequence | Smallest complete improvement |
|---|---|---|
| Ordinary slices | Character/4 budgets; measure slice largely uses semantic metadata rather than a complete dependency cone | Label estimates; preserve mandatory keys, predicates, symbols, and unknowns; count actual serialized output |
| XML parity | Reproduced: `include_dimensions=True` yields four dimensions in payload but none in XML; additivity and derived invariants are also omitted | Render the supported contract consistently across XML/JSON/Markdown; test semantic parity |
| Multi-target Markdown | Renderer handles `target_measure` before the `slices` envelope | Render every requested target or explicitly reject the format |
| Model/column ownership | Several queries select all columns by `file_path`; multi-table DDL can mix unrelated table columns | Select by bound parent identity |
| Migration scaffold | No token-budget parameter; filters target models before legacy views; skips self-FKs but emits longer cycles | Compute the target dependency closure, include relevant legacy semantics, validate relationships, enforce a required-content budget |
| Map | `max_tokens` is unused; reproduced budget 1 returns 31 estimated tokens | Enforce a real bound and report omissions |
| Route | Linear scan over models/measures/columns, substring scores, fixed 800 recommendation, first-choice ambiguity | Index terms when justified; return ambiguity and candidate IDs; validate recommended commands |
| Impact | Model/exposure reachability; no VQ dependency edges or precise column consumers | Add witnesses, missing-boundary information, affected VQs, and explicit truncation |
| Impact limits | `max_nodes` stops enqueuing after a threshold but can still append many neighbors; no truncation flag | Enforce hard bounds at admission and distinguish complete from bounded results |
| Freshness | Ordinary CLI reads check freshness; scaffold, migration slices, and validate do not | Apply one explicit snapshot/freshness contract across commands |
| Validation CLI | `files` accepts zero arguments, producing successful empty validation with an existing DB | Require at least one input; distinguish no checks from pass |

The README and agent skill show flags that the parser does not implement:

```bash
# Actual interfaces at b05058b:
datagraph-slicer scaffold --db /tmp/warehouse.sqlite --view SV_ORDER_REVENUE
datagraph-slicer slice --db /tmp/warehouse.sqlite --purpose migration --view SV_ORDER_REVENUE
datagraph-slicer validate --db /tmp/warehouse.sqlite path/to/view.sql path/to/model.yaml
```

`--target-view`, `validate --semantic-view`, and `validate --cortex-yaml` are not accepted. Fix documentation or add deliberately chosen aliases, then execute the published examples in a CLI contract test. Avoid adding redundant flags solely to preserve accidental documentation drift.

The README’s “14 liveboards” and “1 Cortex Agent” refer to declared fixture exposures, not discovered live systems. `<25ms` routing is not established by a representative performance suite; process startup and freshness scans also import/use substantial code.

## 5. Track 3’s five-layer grader: actual coverage and missing proof

The earlier [Codex Astra test plan](codex_astra_mysql_dbt_snowflake_cortex_test_plan.md) specifies twelve tasks, a versioned platform contract, isolated hidden data, complete binding, independent numerical comparison, and fair paired trials. The implemented M01–M06 harness is a smaller prototype. Do not confuse completion of six named demonstrations with completion of that plan.

| Intended layer | Implementation now | Missing acceptance condition |
|---|---|---|
| 1. Artifact/AST/symbol integrity | Regex DDL extraction, selected SQLGlot expression parsing, partial leaf-name grounding, permissive YAML loading | Full statement consumption; required names/files/outputs; duplicate keys; complete scoped binding; unsupported handling |
| 2. Snowflake compiler rules | Selected `SV_*` checks for top-level WHERE, aggregate presence, known columns, ratio-name heuristics | Versioned grammar/profile, expression levels/cycles, current syntax coverage, actual Snowflake compiler parity |
| 3. Relationships and grain | Alias existence, selected key/arity checks, directed cycle detection | Ordered key mapping, real uniqueness, nullable/orphan behavior, alternate paths, all required relationships, actual join multiplicity |
| 4. Formula and population equivalence | Raw predicate containment and selected aggregate-name checks | Bound formula equivalence, population/NULL behavior, output grain, units, temporal contracts, transitive lineage changes |
| 5. Execution | One lowered metric scalar or any matching numeric cell in the first YAML VQ | Full result schemas/multisets, all dimensions/metrics/VQs, hidden fixtures, decimal semantics, source-to-mart execution |

Layers 1–4 are not separately scored independent evaluators. The benchmark shares the production parser/validator and then runs a small numerical lowering. Shared code is efficient, but requires an independently specified reference and adversarial tests to prevent the same misunderstanding from generating and approving output.

### 5.1 Reproduced grader bypasses and failure modes

| Probe | Observed result | Why it matters |
|---|---|---|
| Rename M01’s view and required metric to wrong names | Pass, 300.0, no issues | Target artifact contract is not enforced; missing expected metric falls back to the first measure |
| Remove M02’s `successful_gateway_fees_usd` metric | Pass | The sentinel does not test the advertised joint order/payment output |
| Submit M06 YAML with no tables and one constant `CAST(0.96 AS DOUBLE)` query | Pass, 0.96, no issues | Any numeric cell matching the sentinel can satisfy the task |
| Add required predicates only in a SQL comment | Offline validator returns valid | Text presence is mistaken for executable enforcement |
| Put `nonsense` in RELATIONSHIPS | Offline validator returns valid in the probe | Unparsed required structure is discarded |
| Replace M04 `!=` by `<>` | Fails predicate check while returning 0.96 | Valid equivalent syntax can be penalized |
| Submit a Semantic View with METRICS but no TABLES | Uncaught `StopIteration` from full grader | A malformed candidate can abort the experiment instead of receiving a deterministic result |

The constant-query example is:

```yaml
name: invalid
verified_queries:
  - name: constant
    sql: SELECT CAST(0.96 AS DOUBLE) AS unrelated_number
```

These probes establish vulnerability of the oracle. They do **not** establish that historical models deliberately exploited it. Historical candidate SQL/YAML was not saved, so exact failure diagnoses or adjusted pass rates cannot be reconstructed.

### 5.2 Numerical lowering assumptions

`_evaluate_semantic_view_on_duckdb` inlines facts using regex replacement, discovers referenced aliases by searching strings, chooses a base alias heuristically, and makes one ordered pass through relationships, adding LEFT JOINs to parents. It does not model complete native Semantic View execution.

Consequences:

- A different declaration order can change reachable joins or the chosen base. Multi-hop relationships need dependency-aware planning or an explicit unsupported result.
- Fact inlining is order-dependent and not an expression dependency graph. Overlapping names, literals, recursive facts, and multiple scopes require structural substitution.
- The grader selects one metric and no dimension grouping. M02’s order-revenue query can avoid the payment-attempt relation entirely, so passing does not prove mixed-grain multi-metric behavior.
- All eligible and test accounts use one tenant; all account segments are ENTERPRISE. Omitted tenant key components and incorrect grouping have no numerical counterexample in these rows.
- The retention sentinel has **two rows for `(tenant_id=1, cohort_month=2026-05-01, account_id=101)`**, despite that tuple being the declared physical/semantic key. One row is VOIDED. Filtering it from a metric does not make the physical logical-table key unique.
- No order row has `_fivetran_deleted=true`; no account has either deletion flag true. The M01 gold expression also omits the account deletion predicates present in the legacy CASE expression. The fixture cannot expose that discrepancy.
- Monetary values and ratios use DOUBLE and an absolute `1e-3` comparison. This does not test DECIMAL precision, scale, overflow, or controlled rounding. Nonfinite values should be explicitly rejected before tolerance checks.
- Cortex grading executes only the first VQ and accepts any integer/float cell close to 0.96, irrespective of column name or surrounding incorrect rows. Decimal-valued correct results may not follow that type path.
- DuckDB connections are not consistently closed in finally blocks. Candidate VQs are executed without a read-only AST allowlist, resource budget, or external-access restrictions; a private evaluator must not execute unrestricted candidate SQL in the credentialed host process.

### 5.3 Experimental integrity requirements before another headline A/B

Use the same task requirements, visible source artifacts, tool access, maximum turns, repair allowance, output budget, and end-to-end deadline in both primary arms. Vary only access to datagraph-slicer. Keep full-catalog versus slice as a separate controlled context experiment.

Separate three feedback types:

1. **Public developer feedback:** parse, dbt compile/tests, documented validator diagnostics; available equally to both arms.
2. **Visible diagnostic fixtures:** optional small examples, with identical access and repair limits.
3. **Hidden final grading:** independent seeds/contracts/results; never placed in the candidate filesystem or sent back for repair.

Save each attempt’s artifact bundle, prompt/tool events after redaction, model identifier/settings, provider usage fields, exit status, timeout reason, source/fixture/engine hashes, first-pass result, repair count, and final result. Explicitly record infrastructure failure, unsupported feature, and candidate failure as different outcomes. A saved candidate must be regradable without another model call.

The generic `codex` branch never supplies an explicit model flag. A label such as `codex-astra` would still take that branch without necessarily selecting Astra. Resolve supported runtime configuration, pass the exact model selection, and capture the actual provider/model response metadata.

Start with a small reproducibility pilot and expand to the earlier plan’s **12 tasks × 4 models × 2 arms × 10 repeats = 960 trials** only after the grader is credible. Randomize paired condition order. Report per-scenario results and uncertainty clustered by task family; repeated calls to six tasks do not create sixty independent migration scenarios. Publish first-pass and repair-assisted performance separately, and compare efficiency on all attempts as well as jointly successful pairs.

## 6. Prioritized engineering roadmap

P0 means required before relying on acceptance/security claims or publishing a stronger benchmark conclusion. P1 means needed for the first credible integrated user workflow. P2 means expansion after correctness and representative bottlenecks are established. Effort is deliberately expressed as milestones and dependencies rather than unsupported calendar promises.

### 6.1 P0 — make incorrect confidence difficult

| ID | Concrete change | Files and interfaces reached | Exit criterion |
|---|---|---|---|
| P0-1 | Repair oracle integrity and artifact contracts | Migration runner, semantic runner, new harness tests, result schema | Every bypass in §5.1 rejected or explicitly unsupported; every benign `!=`/`<>` control accepted; malformed input never crashes the run |
| P0-2 | Preserve qualified relation and scoped column identity | Ingestor, store schema/anchors, validator, slicer, flow, impact, delta, fixtures/tests | Same-leaf relations coexist; `b.amount` binds only to b; alias rename preserves identity; relation swap changes it; ambiguous refs produce diagnostics |
| P0-3 | Fail closed on unsupported parse/bind boundaries | SQL/DDL/YAML parsers, validators, CLI error/results contracts | No empty-YAML/empty-validation success; duplicate keys rejected; unknown fields/clauses handled by a declared profile; consumed text accounted for |
| P0-4 | Replace textual eligibility with bounded structural evidence | Bound expression/predicate representation, validator, semantic tests | Comments/literals cannot satisfy obligations; relation and clause scope retained; NULL truth tables and filter-placement mutations covered |
| P0-5 | Remove false privacy assurances | PII classification/propagation, metadata scanner, serializers, diagnostics | Literal “hash” does not clear taint; approved masking has explicit evidence; raw sensitive values never appear in emitted diagnostics |
| P0-6 | Fix snapshot validity and honest counters | Store, all read commands, delta compatibility | New/deleted/changed files and engine changes invalidate correctly; two-connection reads stay pinned; counters reflect actual extraction work |
| P0-7 | Establish benchmark provenance and fair budgets | All three runners, fixture manifests, dependency constraints, archived artifacts | Identical requirements/repair limits; model IDs explicit; no hidden-oracle feedback; saved artifacts support deterministic regrade |
| P0-8 | Align documented interfaces and claims | README, agent skill, benchmark results commentary, CLI smoke tests | Every published command works; Track 2 called heuristic until upgraded; Track 3 called artifact migration until full pipeline exists |

Implement P0-1’s cheap structural checks first. They do not need a universal SQL compiler. For example: require the exact expected view/metric, all mandatory tables/relationships/outputs, nonempty typed YAML structures, and a result with the expected columns/grain. Remove first-measure fallback and any-cell success. Add hidden data variants that make hardcoded values fail. Replace Track 1 set-only equality with duplicate-sensitive comparison.

For P0-2/P0-4, keep the representation minimal: relation ID, scoped source alias, column ID, expression AST or canonical form, predicate clause/owner, key tuples, and source span. Add richer semantic contract fields only as required by the migration workload. Existing dataclasses and SQLite suffice. A full general-purpose optimizer or theorem prover is unnecessary.

Run a **small live compile experiment during P0** on the gold Semantic View artifacts under a declared Snowflake feature profile. This is a calibration task: discover whether the target rules and examples are actually accepted before expanding an offline compiler around them. It does not replace the P1 live suite.

**P0 release gate:** all present tests and gold cases still pass where genuinely valid; adversarial one-fault mutations and benign controls have explicit expected outcomes; no required unresolved analysis is labeled pass; result accounting is internally consistent. Historical JSON remains immutable, with a new versioned report explaining the narrower interpretation.

### 6.2 P1 — one complete, agent-authored migration

Build one coherent synthetic multi-tenant commerce/retention project and have the same agent author:

- dbt source declarations and staging SQL;
- intermediate deduplication, payment aggregation, and FX SQL;
- governed marts and schema/data tests;
- Snowflake Semantic View DDL;
- the selected Cortex YAML dialect and bound Verified Queries.

The candidate starts with raw source schema, a visible business contract, snapshot/CDC fixtures, legacy reporting SQL, and an output-path manifest. Prebuilt correct marts and solution SQL are evaluator-only. The candidate may inspect source artifacts, run tools, write the allowed files, compile/build locally, inspect public diagnostics, and repair across turns.

A concrete initial bundle is:

```text
candidate/
  dbt_project.yml
  models/sources.yml
  models/staging/stg_accounts.sql
  models/staging/stg_orders.sql
  models/staging/stg_payment_attempts.sql
  models/staging/stg_retention_events.sql
  models/staging/stg_fx_rates.sql
  models/intermediate/int_orders_current.sql
  models/intermediate/int_payment_fees_by_order.sql
  models/marts/fct_order_revenue.sql
  models/marts/fct_customer_month.sql
  models/schema.yml
  semantic_views/sv_commerce.sql
  semantic_views/sv_retention.sql
  cortex/commerce.yaml
  cortex/retention.yaml
```

Names are proposed task outputs, not existing repository files. The output manifest should restrict write scope and enumerate required artifacts. Keep hidden datasets, references, and grading code in a separate evaluator process/filesystem. Isolate candidate execution from host credentials, neighboring repositories, and gold source files.

Use a bounded state machine:

```mermaid
stateDiagram-v2
    [*] --> Inspect
    Inspect --> AuthorDbt
    AuthorDbt --> BuildAndTest
    BuildAndTest --> AuthorDbt: public failure, budget remains
    BuildAndTest --> AuthorSemantics: public checks pass
    AuthorSemantics --> ValidateArtifacts
    ValidateArtifacts --> AuthorSemantics: public failure, budget remains
    ValidateArtifacts --> FrozenSubmission: contract complete
    FrozenSubmission --> HiddenGrade
    HiddenGrade --> LiveAcceptance: offline pass
    HiddenGrade --> Failed: hidden failure
    LiveAcceptance --> Accepted: native and role checks pass
    LiveAcceptance --> Failed: runtime discrepancy
```

Both A/B arms receive the same public validation/repair loop. The treatment alone adds graph tools. Preserve actual session history or explicitly include prior artifacts/diffs during repair; do not pretend a fresh regeneration is a multi-turn edit. Record every turn, tool call, retry, build, and reindex. After changes, the graph must represent the new candidate state before it supplies further evidence.

**Required numerical contract:**

| Scenario | Required behavior |
|---|---|
| Tenant collision | Same account/order IDs in two tenants remain isolated through every join and merge key |
| Payment retries | Revenue stays 300 when attempts are added; successful fees are independently correct in the same segmented query |
| Equal-valued orders | Both orders count; `SUM(DISTINCT amount)` is rejected by counterexample |
| CDC | Snapshot + replay/out-of-order batches converge to the independent current-state reference; stale updates do not resurrect tombstones |
| Boolean normalization | `0`, `1`, NULL, and invalid values follow the visible contract; `TINYINT(1)` is not assumed to enforce a boolean domain |
| Time | Explicit source timezone, DST gap/fold policy, month boundaries, and recognition dates survive transformations |
| Currency | 100 USD + 100 EUR × 1.2 = 220 USD; dated rate direction, missing/duplicate rates, and rounding are checked |
| Retention | Unequal denominators require ratio-of-sums; zero denominators, churn, new logos, months, segments, and hierarchy membership are checked |
| Population | Exclusions preserve revenue, counts, distinct counts, dimension members, NULL behavior, and empty groups |
| Artifact parity | DDL and YAML describe the same intended symbols, grains, filters, and formulas; VQs bind and execute after each relevant change |

Use exact decimal arithmetic for money at the contracted scale. Compare result schemas and row multisets. For ratios, compare numerator/denominator components and specified output precision. Independently validate fixture keys before trusting any candidate key declaration. Keep fixed hand-auditable sentinels, but add hidden generated seeds and metamorphic perturbations.

Extend the earlier twelve-task plan incrementally: make T01–T09 one working vertical migration, then add T10 security/routing and T11–T12 upstream/semantic evolution. Start with two pinned models to debug the experiment, then expand the panel. Ten repeated expensive runs are useful only after the evaluator stops accepting incorrect answers.

### 6.3 P1 — live Snowflake and Cortex acceptance

This is a separate acceptance tier, not a replacement for fast offline tests.

1. **Provision an isolated synthetic-data namespace.** Use a bounded warehouse, test roles, unique run names, statement deadlines, query tags, and cleanup scoped to the created objects. Preserve deployed objects and previous artifact bundles.
2. **Build candidate-authored physical models.** Run dbt against Snowflake using pinned adapter/configuration and a fixed source checkpoint. Compare staging and mart outputs against the independent reference. Execute full-refresh and incremental/replay variants.
3. **Compile native Semantic Views.** Run the submitted DDL with the intended deployment role. Capture success/diagnostic codes and an object fingerprint. Compare the offline validator’s decisions with the actual compiler and turn disagreements into fixtures.
4. **Query the native semantic interface.** Test all required metrics and dimensions, including multi-metric order/payment queries, hierarchy rollups, zero denominators, missing parents, and empty populations. Do not substitute the current custom DuckDB scalar lowering for this check.
5. **Validate YAML and VQR conventions.** Explicitly separate native Semantic View YAML from legacy Cortex semantic-model YAML. Legacy VQs should bind to the model’s logical table/column names; Snowflake’s documented examples prefix logical table names with `__`. The current M06 gold uses physical mart names, so its DuckDB success is not proof of a valid deployed VQR. [Snowflake VQR documentation](https://docs.snowflake.com/en/user-guide/views-semantic/verified-query-repository).
6. **Call Cortex on held-out questions.** The documented endpoint is `POST /api/v2/cortex/analyst/message`; it can target a fully qualified `semantic_view` or a semantic model. Capture generated SQL, chosen model/view, warnings, clarification responses, latency, and VQ use, then execute approved read-only SQL under the test role and compare results. Treat SQL generation and execution correctness as distinct stages. Use explicit connect/read/overall deadlines and bounded retries. [Cortex Analyst REST API](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-analyst/rest-api).
7. **Exercise role and metadata boundaries.** Test authorized, restricted, and cross-tenant personas; masking, row access, grants, replacement behavior, and metadata visibility. Logging should retain allowlisted aggregates/diagnostic IDs, not credentials or raw provider event bodies. Use only synthetic sample values.
8. **Test release/rollback behavior.** Promote a versioned bundle of dbt artifacts, DDL, YAML, VQs, and policy/consumer configuration through a shadow deployment. Verify consumer routing and the ability to restore the prior bundle. A local validation pass alone never triggers production replacement.

Snowflake’s current API documentation also recommends transitioning to Cortex Agents. Preserve the requested Analyst integration and add an Agents comparison later behind the same semantic/result contract; changing the serving product is not a prerequisite for proving this migration pipeline. [Cortex Analyst REST API](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-analyst/rest-api).

**Acceptance criteria:** 100% of mandatory structural/numerical/security checks pass for the supported synthetic suite; unsupported syntax is explicit; held-out NL accuracy and clarification quality are reported separately; offline/live disagreement counts are zero for the claimed profile or documented as exclusions. Production use additionally needs representative business-cycle reconciliation, operational ownership, and rollback evidence.

### 6.4 P1 — CI/CD and GitHub Action packaging

No `.github` workflow or MCP server is currently tracked. Package existing functions before building new platforms.

**Repository PR workflow:**

- Install a pinned development/benchmark environment; make DuckDB/pytest/dbt adapter requirements explicit instead of relying on `.venv` contents. Keep the lightweight runtime dependencies separate.
- Run unit/regression tests, all gold/mutation harness checks, and CLI documentation examples.
- Resolve immutable base/head commits; index both using the same validator/profile/engine. Cache by workspace/artifact digest and engine identity, never merely by branch name.
- Validate absolute head state, compute delta, and execute affected numerical/VQ checks. Do not rely on delta alone or allow unsupported required constructs to pass.
- Upload bounded machine-readable findings and a concise job summary with source paths, codes, provenance, and limitations. Add SARIF only when stable source spans exist; line 1 placeholders are not actionable annotations.
- Run paid model experiments and live Snowflake jobs only in separately controlled scheduled/manual environments. Secretless offline checks should run for untrusted pull requests.

Use ordinary `pull_request` checks for untrusted contributions and avoid running candidate code with privileged `pull_request_target` credentials. Pin action dependencies using the supported workflow lock mechanism or verified full commit SHAs. These controls address the actual code-execution boundary in this workload. [GitHub pull_request_target security](https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target), [GitHub secure-use reference](https://docs.github.com/en/actions/reference/security/secure-use).

After the repository workflow is stable, expose a **composite GitHub Action** with a small interface: workspace, base SHA, head SHA, supported profile, severity gate, and output directory. Reuse the Python CLI. Avoid shell-string interpolation of untrusted ref/path values. Validate paths and pass argument arrays. Do not add a container action unless reproducible runtime dependencies require it.

A useful status contract is: `0 = completed with no gated findings`, `1 = gated findings`, `2 = invalid input/infrastructure/unsupported required analysis`, accompanied by structured detail. Existing commands partly follow 0/1/2, but completeness must be added before this becomes a reliable organizational gate.

### 6.5 P1 — MCP server packaging

Start with a local stdio server that calls Python functions directly against a configured, authorized workspace/snapshot. A remote multitenant server would add authentication, lifecycle, and data-isolation work without improving the first user workflow.

| Proposed tool | Input boundary | Output contract |
|---|---|---|
| `route` | Snapshot ID, question, optional domain | Ranked qualified anchors, ambiguity, suggested operation |
| `slice` | Snapshot ID, qualified anchors, budget, format | Required semantic context, completeness, omissions, provenance |
| `flow` / `impact` | Qualified anchor(s), direction and hard bounds | Witness paths, control effects, boundaries, truncation |
| `delta` | Compatible immutable base/head snapshots | Origin changes, affected consumers, severity, unsupported evidence |
| `validate` | Allowed artifact text/path, profile, snapshot | Stable diagnostic codes, source spans, supported/unsupported status |
| `scaffold` | Target view and source anchors, required-content budget | Bound obligations and unresolved assumptions; no false “verified” relationships |
| `sync` | Preconfigured workspace only | New snapshot ID, engine/config hashes, accurate extraction statistics |

Read/query tools should use read-only connections and read-only tool annotations. `sync` writes an index and must not claim to be read-only. Annotations are hints, not enforcement; constrain paths, reject traversal/symlink escapes, enforce output/resource limits, and keep SQL execution outside the initial server. [MCP tool-annotation guidance](https://blog.modelcontextprotocol.io/posts/2026-03-16-tool-annotations/).

Return structured objects directly, plus optional rendered context. Do not wrap arbitrary shell commands or expose an unrestricted SQLite query tool. Preserve cancellation, per-call deadlines, snapshot identity, and consistent errors. Mark retrieved descriptions/comments as untrusted source content. An integration test should show an agent discovering tools, resolving an anchor, requesting a bounded slice, and receiving a clear incomplete result on an unsupported dependency.

### 6.6 P2 — scale, coverage, and retrieval optimization

Measure representative cost before optimizing algorithms or adding a new datastore.

| Scale | Proposed fixture shape | Purpose |
|---|---|---|
| Small | 100 models, 10 Semantic Views | Developer laptop baseline and cold/warm latency decomposition |
| Medium | 1,000 models, 100 Semantic Views | Realistic rebinding, routing, and delta stress |
| Large | 10,000 models, 1,000 Semantic Views | Memory/SQLite/query limits and changed-file amplification |

Vary columns per model, VQ count, fan-out width, chain depth, schemas sharing leaf names, nested CTEs, stars, UNION branches, macros, cycles, and unsupported constructs. Record actual node/edge counts; model count alone does not characterize graph size.

Measure p50/p95/p99 over repeated deterministic runs on declared hardware:

- cold sync, unchanged sync, one-file edit, source-schema edit with many dependents, rename/delete, and engine-version invalidation;
- router function time versus complete CLI time and freshness-scan time;
- slice generation and exact serialized/tokenized size by format and budget;
- flow/impact behavior at limits, including hard caps and completeness;
- base/head delta time, peak RSS, SQLite size, SQL query count, parser invocation count, and index rebuild count;
- concurrent read consistency and sync behavior;
- functional equality of incremental and full rebuild outputs.

First likely optimizations are precise file discovery, cached file-local parse results, dependency-aware rebinding, batched SQLite lookups, indexed term routing, `deque` for traversals, and batched Git object reads. Profile before choosing among them. Preserve a full-rebuild comparison as the correctness oracle for any incremental cache.

Then expand coverage to compiled dbt macros/packages/versions, dialect-specific source contracts, current Semantic View features, native/legacy YAML parity, derived/window metrics, candidate keys, hierarchy projections, and live governance metadata. Expand external benchmark families only with pinned upstream revisions and a faithful evaluator adapter. Spider2 or the complete ADE/semantic-layer suites are future experiments, not results already established here.

Use retrieval ablations that answer specific questions: automatic versus oracle routing; VQ present/absent; predicates/keys/grain retained/removed; keyword retrieval versus graph closure; multiple context budgets; cold versus amortized indexing. Measure required-symbol recall and semantic obligation retention alongside token count. A shorter slice that drops a necessary exclusion is a regression.

## 7. Suggested delivery sequence and decision gates

| Milestone | Deliverable | Decision enabled |
|---|---|---|
| A: trustworthy local diagnosis | P0 regression probes become tests; artifact checks, identity/binding, privacy/freshness boundaries, honest docs/results | Can teams use diagnostics without mistaking unknown analysis for acceptance? |
| B: complete offline migration | One agent authors dbt + DDL + YAML; independent hidden-data grader; saved/regradable attempts | Does slicer assistance improve an actual pipeline migration under equal budgets? |
| C: native acceptance | Live Snowflake builds/queries, YAML parity, Cortex held-out questions, role tests and rollback | Does offline success transfer to the target platform and intended access model? |
| D: repeatable delivery and scale | Repository CI, composite Action, local MCP adapter, representative performance suite | Can users adopt it reproducibly without hidden environment dependencies? |

CI scaffolding can begin during A, but label incomplete checks honestly. Broad Action/MCP distribution should follow stable contracts. Representative scale measurement can begin early; complex incremental optimization should wait for a measured bottleneck. Run the small P0 native compiler calibration in parallel with local correctness work if a test account is available.

The next demonstration should be deliberately harder than M01–M06: a raw multi-tenant source with replayed CDC, payment retries, dated FX, deletion/test exclusions, and unequal retention cohorts; an agent-authored dbt pipeline; matching semantic artifacts; and grouped results validated offline and natively. Success on that vertical workflow would substantiate the repository’s end-to-end ambition far more directly than another perfect score from the existing six-task grader.

## 8. Evidence map and review limitations

### 8.1 Source map

| Evidence | Repository location |
|---|---|
| Public feature/results claims | [README.md](../README.md), [multi-model results](multi_model_benchmark_results_2026.md) |
| Original architecture decisions and explicit unknowns | [Fable design](fable_5_2_datagraph_slicer_design.md) |
| Proposed twelve-task scope and independent five-layer oracle | [Codex Astra test plan](codex_astra_mysql_dbt_snowflake_cortex_test_plan.md) |
| Historical motivation and external research claims | [architectural reflections](datagraph_slicer_reflections_2026.md), [Gemini benchmark reflections](gemini_reflections_benchmarks_2026.md) |
| Extraction, identity, Jinja, DDL/YAML, binding, taint | [ingestor.py](../datagraph_slicer/ingestor.py) |
| Validation/scaffolding and predicate/column checks | [validator.py](../datagraph_slicer/validator.py) |
| Routing, budgets, serialization | [slicer.py](../datagraph_slicer/slicer.py) |
| Lineage explanation and reachability | [flow.py](../datagraph_slicer/flow.py), [impact.py](../datagraph_slicer/impact.py) |
| Snapshot comparison and storage | [delta.py](../datagraph_slicer/delta.py), [store.py](../datagraph_slicer/store.py) |
| Accepted flags and exit behavior | [cli.py](../datagraph_slicer/cli.py) |
| Current 18-test regression surface | [test_datagraph_slicer.py](../tests/test_datagraph_slicer.py) |
| Track 1 experiment/evaluator | [run_benchmark.py](../benchmarks/run_benchmark.py), [48 combined records](../benchmarks/results/ade_bench_all_models.json) |
| Track 2 experiment/evaluator | [run_semantic_slice_bench.py](../benchmarks/run_semantic_slice_bench.py), [40 combined records](../benchmarks/results/semantic_slice_all_models.json) |
| Track 3 experiment/evaluator | [run_migration_suite_bench.py](../benchmarks/run_migration_suite_bench.py), [48 summary records](../benchmarks/results/migration_suite_ab_summary.json) |
| Fixtures and declarations | [example project](../examples/acme_warehouse/dbt_project.yml), [schema](../examples/acme_warehouse/models/schema.yml), [manifest](../examples/acme_warehouse/target/manifest.json), [exposures](../examples/acme_warehouse/models/exposures.yml) |
| Packaging | [pyproject.toml](../pyproject.toml), [agent skill](../.claude/skills/datagraph-slicer/SKILL.md) |

### 8.2 Reproduction checklist for the highest-priority findings

These are review probes, not new checked-in tests. Convert them into named regressions during P0.

1. Index `DB_A.S.ORDERS` and `DB_B.S.ORDERS`; assert two relation IDs and independent child columns. Current behavior leaves one model.
2. Build `a.amount`, `b.amount`, and a model selecting explicitly `b.amount` from both refs; inspect `PROJECTS_COLUMN`. Current source is `col:a.amount`.
3. Compare a two-table metric using `SUM(o.amount)` versus `SUM(r.amount)`; current delta totals are all zero.
4. Change a mart’s revenue projection by a factor of 100 without changing semantic SQL; current delta totals remain zero.
5. Add a SQL file after sync and call `verify_freshness`; current check passes.
6. Hold `read_snapshot`, read nodes, sync a new model from another connection, read nodes again; current context sees the changed graph.
7. Validate empty/duplicate-key Cortex YAML; current validator returns valid.
8. Place required predicates in a comment and a malformed relationship inside its block; current validator accepts the probe.
9. Grade the M06 constant query in §5.1; current grader returns pass.
10. Rename the M01 target view and expected metric in the gold; current grader returns pass with 300.
11. Grade M04 gold after only `!=` → `<>`; current grader rejects the predicate while producing 0.96.
12. Inspect a top-level WHERE through `flow`, request opposite directions, and assess a join whose key token occurs on the wrong side; current results omit the predicate, reuse the chain, and report no fan-out risk.
13. Index `customer_email || 'hash' AS contact`; current result incorrectly clears `unmasked_pii`.
14. Build a two-table FK cycle and scaffold both; current output emits both edges under `verified_relationships`.
15. Validate the retention fixture’s declared PK against its rows; current sentinel contains a duplicate tuple.

**Not checked:** fresh paid-model experiments, external benchmark implementation parity, live MySQL/dbt-Snowflake execution, live Snowflake compilation/Cortex answers, production policies/grants, or large-scale latency. Historical external leaderboard/research claims were reviewed as context, not independently certified or used as proof of this repository’s performance.

**Principal risk:** current passing validators and benchmark scores can conceal incorrect binding, missing semantics, or an insufficient oracle. Use the tool as assisted context and diagnostic evidence until the P0/P1 acceptance gates are met.
