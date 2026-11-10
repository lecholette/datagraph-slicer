**Testing & Benchmark Plan: MySQL → dbt → Snowflake Semantic Views → Cortex Analyst**

**Status:** Proposed implementation plan, grounded in repository inspection on November 10, 2026.  
**Suggested filename:** `docs/mysql_dbt_snowflake_cortex_testing_benchmark_plan.md`

The workspace is read-only, so this document is delivered here rather than saved. Inspection covered the working tree at `ffdcd3a`, including existing modifications to `datagraph_slicer/ingestor.py` and `datagraph_slicer/store.py`. No files were changed. Read-only parser probes ran successfully; the full test suite was not run.

---

**1. Objectives and acceptance boundaries**

The benchmark must establish whether datagraph-slicer improves migration correctness, engineering efficiency, and change detection across this pipeline:

```mermaid
flowchart LR
    A[MySQL OLTP] --> B[CDC landing tables]
    B --> C[dbt staging]
    C --> D[dbt intermediate]
    D --> E[Snowflake physical marts]
    E --> F[Native Semantic Views]
    F --> G[Cortex Analyst]
    H[Semantic YAML and Verified Queries] --> F
    H --> G
    G --> I[Generated SQL]
    I --> J[Governed query execution]

    K[datagraph-slicer] -. lineage, contracts, slices .-> C
    K -. migration context .-> F
    K -. grounding and impact .-> H
```

Evaluate three distinct outcomes:

| Outcome | Required evidence |
|---|---|
| Correct migration | Valid artifacts, valid relationships, preserved business semantics, numerical equivalence, and privacy controls |
| Efficient assistance | Paired measurements of success, turns, tokens, latency, and total cost |
| Reliable change detection | Breaking-change recall, false-positive rate, correct affected consumers, and useful explanations |

**Offline benchmark success means conformance to a versioned, explicitly supported Snowflake semantics profile.** It does not certify Snowflake’s proprietary compiler, live Cortex Analyst behavior, production grants, or runtime masking.

Every trial must receive a deterministic offline result. Actual production deployment requires a separate Snowflake acceptance gate.

---

**2. Repository baseline and identified gaps**

The current implementation supplies useful building blocks, but it is not yet a migration validator.

| Component | Observed capability | Implication for this plan |
|---|---|---|
| [Ingestor](/Users/chrischolette/interface/originals/datagraph-slicer/datagraph_slicer/ingestor.py) | dbt `ref()`/`source()` rendering, SQL lineage, Snowflake table DDL, Semantic View extraction, partial Cortex YAML ingestion | Extend existing ingestion rather than treating these capabilities as absent |
| [Store](/Users/chrischolette/interface/originals/datagraph-slicer/datagraph_slicer/store.py) | SQLite snapshots, file hashes, Git revision ingestion, unchanged-workspace shortcut | Add complete identity and engine/config invalidation; changed workspaces currently undergo full extraction |
| [Flow](/Users/chrischolette/interface/originals/datagraph-slicer/datagraph_slicer/flow.py) | Comparative lineage, filters, joins, heuristic fan-out warnings | Useful explanatory evidence; insufficient as an equivalence proof |
| [Delta](/Users/chrischolette/interface/originals/datagraph-slicer/datagraph_slicer/delta.py) | Formula changes, removed filters, grain changes, PII propagation, dependency cycles | Extend to source types, key changes, upstream semantic fingerprints, policy changes, and broken Verified Queries |
| [Slicer](/Users/chrischolette/interface/originals/datagraph-slicer/datagraph_slicer/slicer.py) | Bounded context, formulas, invariants, dependencies, Verified Queries | Preserve mandatory migration constraints when trimming; current token count is a character-based estimate |
| [Tests](/Users/chrischolette/interface/originals/datagraph-slicer/tests/test_datagraph_slicer.py) | 15 test functions covering core commands and selected regressions | Add dedicated ingestion, compiler, numerical, security, and benchmark-harness suites |
| [Semantic benchmark](/Users/chrischolette/interface/originals/datagraph-slicer/benchmarks/run_semantic_slice_bench.py) | Five SQL-generation cases; SQLGlot parsing, substring table checks, regex formula checks | Replace these checks as the correctness oracle |
| [Warehouse benchmark](/Users/chrischolette/interface/originals/datagraph-slicer/benchmarks/run_benchmark.py) | Local dbt/DuckDB tasks and answer comparisons | Reuse isolation concepts; replace set-only equality with duplicate-sensitive comparison |

Read-only probes confirmed:

- Backtick-quoted MySQL `CREATE TABLE` produced **zero table nodes** through the current DDL parser.
- `DB_A.S.ORDERS` and `DB_B.S.ORDERS` collapsed into one `model:ORDERS` identity.
- The Semantic View extractor returned a view for a statement containing an illegal trailing top-level `WHERE`.
- Normalization made `SUM(o.amount)` and `SUM(r.amount)` identical without establishing that `o` and `r` refer to the same relation.

Additional inspection findings:

- Static Jinja rendering fixes `is_incremental()` to false; it does not establish incremental-path correctness.
- Cortex YAML ingestion does not fully represent current facts, relationships, filters, or all model-level constructs.
- The PII test accepts `SHA2(email)` as masking. Hashing alone does not establish approved anonymization or role-based access control.
- The existing benchmark’s `EXCEPT` comparisons can miss duplicate-count differences.
- The design documents contain broader aspirations than the implemented code. Historical benchmark results should remain exploratory evidence, not migration acceptance evidence.

---

**3. Versioned platform contract**

Create a checked-in `platform_profile.yaml` containing:

- MySQL version, SQL mode, character set, collation, and timezone conventions.
- Connector version, replication mode, ordering metadata, and deletion behavior.
- dbt Core, adapter, package-lock, manifest schema, and compilation settings.
- Snowflake feature profile and dated documentation references.
- Cortex YAML format: native Semantic View YAML or legacy semantic-model YAML.
- SQLGlot, local execution engine, timezone database, and validator versions.
- Supported syntax, unsupported syntax, and feature-specific conformance fixtures.

Two requested assumptions need qualification:

1. **Parent-key requirement.** Relationship targets need declared candidate-key semantics. Current Snowflake DDL documentation permits referenced columns identified by `PRIMARY KEY` or `UNIQUE`; a blanket “only PRIMARY KEY is legal” rule would reject valid current syntax. The initial benchmark may require explicit primary keys as a project convention while separately testing supported unique-key targets. [Snowflake DDL reference](https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view)

2. **Filtering inside definitions.** A free-standing top-level `WHERE` is not a clause of `CREATE SEMANTIC VIEW`. However, current documentation supports SQL queries as logical tables, including their query predicates. Therefore, distinguish invalid top-level filtering from supported inline SQL definitions. Governed dbt marts remain the default architecture for this suite. [Inline SQL logical tables](https://docs.snowflake.com/en/user-guide/views-semantic/inline-view)

Snowflake also documents Boolean facts/dimensions labeled as filters. Their availability to Cortex does not mean they are mandatory exclusions automatically applied to every query. [Semantic View filters](https://docs.snowflake.com/en/user-guide/views-semantic/filters)

Document disagreements or feature gaps as explicit compatibility issues. Do not silently rewrite the validator’s rules during a benchmark run.

---

**4. End-to-end architecture and failure modes**

**4.1 MySQL source contracts and CDC**

Preserve both the physical source representation and its business interpretation.

| Concern | Required contract and test |
|---|---|
| `TINYINT(1)` | Treat boolean conversion as a column-specific contract. Test `0`, `1`, `NULL`, `2`, and negative values. Reject or quarantine out-of-domain values where the business domain is boolean |
| `DATETIME` | Record the originating timezone separately; a local timestamp is not inherently UTC. Test daylight-saving gaps, repeated times, fractional seconds, and date-boundary movement |
| `TIMESTAMP` | Record extraction/session timezone behavior and prevent double conversion |
| `DECIMAL(p,s)` | Preserve precision and scale through ingestion, multiplication, aggregation, and serialization. Test overflow and explicit rounding; prohibit an unnoticed float conversion |
| Soft deletes | Separate business deletion (`deleted_at`) from replication tombstones and historical versions |
| Implicit foreign keys | Require explicit evidence and data profiling before declaring a relationship |
| Enum/status codes | Version code-to-label mappings. Unknown values must produce a visible diagnostic or quarantine result |
| Multi-currency amounts | Preserve amount, currency, rate convention, valuation date, and rounding policy as one semantic contract |
| Tenant-local IDs | Use composite identity where IDs are unique only within a tenant |
| Collation and identifiers | Test case-sensitive identifiers, case-insensitive business keys, trailing spaces, Unicode, and source-to-target collation differences |

MySQL defines `BOOL`/`BOOLEAN` as aliases for `TINYINT(1)`; this does not restrict the stored domain to two values. MySQL also distinguishes timezone handling for `TIMESTAMP` and `DATETIME`. [Numeric types](https://dev.mysql.com/doc/refman/8.4/en/numeric-type-syntax.html), [temporal types](https://dev.mysql.com/doc/refman/8.4/en/datetime.html)

CDC fixtures must include:

- Snapshot-to-stream overlap.
- Duplicate delivery and replay.
- Updates arriving out of order.
- Deletes followed by stale updates.
- Primary-key changes.
- Connector restart and checkpoint recovery.
- Late-arriving parent records.
- Source changes during a multi-table extraction.
- Schema changes between two event batches.
- Business timestamps older than the latest processed watermark.

Use source transaction/log ordering where available. Do not equate `_fivetran_synced` with business event time or a universal change-order key. Fivetran’s system-column behavior varies by operation, and history mode replaces the soft-delete representation with history metadata. [System columns](https://fivetran.com/docs/core-concepts/system-columns-and-tables), [history mode](https://fivetran.com/docs/core-concepts/sync-modes/history-mode)

At every reconciliation boundary, compare a common committed checkpoint. Comparing a live source against a lagging warehouse without that alignment creates misleading failures.

**4.2 dbt staging → intermediate → marts**

Assign an explicit grain to every model.

| Layer | Responsibilities | Principal failure modes |
|---|---|---|
| Staging | Normalize types, names, status mappings, timestamps, and CDC state | Boolean coercion, UTC double conversion, deleted-row resurrection |
| Intermediate | Resolve relationships, deduplicate versions, allocate refunds, apply FX, establish cohorts | Many-to-many multiplication, incomplete composite joins, wrong effective date |
| Marts | Materialize governed analytical populations at declared grains | Duplicate keys, missing exclusions, incremental/full-refresh divergence |
| Semantic layer | Define business dimensions and metrics over governed relations | Incorrect keys, invalid relationship direction, non-additive metric misuse |

Test both **value lineage** and **row-survival lineage**.

For example, this predicate is part of the revenue definition:

```sql
WHERE booking_status = 'POSTED'
  AND deleted_at IS NULL
  AND _fivetran_deleted = FALSE
  AND is_test = FALSE
  AND recognized_at_utc IS NOT NULL
```

Its null behavior must be specified. Replacing it with `COALESCE(is_test, FALSE) = FALSE` changes the population if unknown flags were previously excluded.

Other required cases:

- A right-table predicate moved from `ON` to `WHERE` changes a left join’s behavior.
- Joining invoice lines directly to multiple payment attempts duplicates line revenue.
- `DISTINCT` may hide duplicated rows while leaving incorrect sums.
- Applying an incremental event-time watermark misses late corrections.
- Removing a deleted record from staging without deleting its existing mart row preserves stale revenue.
- A manifest from another commit or target binds the wrong physical relation.

dbt `source()` already supplies dependency and physical-relation information; bind it using source definitions and manifest identity rather than a naming guess. [dbt `source()` reference](https://docs.getdbt.com/reference/dbt-jinja-functions/source)

**4.3 Existing Snowflake tables and reporting views → Native Semantic Views**

Treat the migration as a semantic reconstruction:

1. Inventory physical tables, legacy views, policies, grants, and consuming reports.
2. Expand reporting views into scoped relational expressions.
3. Identify actual grain and candidate keys.
4. Extract eligibility predicates, join conditions, metrics, and dimensional meanings.
5. Assign each rule to a governed mart, semantic expression, or supported query construct.
6. Generate Native Semantic View DDL and matching YAML.
7. Reconcile outputs against independently approved business contracts.

LLMs commonly fail because they:

- Infer uniqueness from an `_id` name.
- Assume physical constraint declarations guarantee data quality.
- Reverse child-FK-to-parent-key relationships.
- Drop a component of a composite key.
- Copy self-references or cycles from OLTP directly into the analytical relationship graph.
- Copy a legacy `WHERE` to an illegal DDL location.
- Replace a filtered population with conditional sums but leave counts and dimensions unfiltered.
- Aggregate already-aggregated ratios.
- Borrow similarly named columns from another semantic view.
- Confuse physical names, logical-table aliases, facts, dimensions, and metrics.

Relationship validation must cover direction, allowed cardinality, cycles, self-reference restrictions, alias resolution, and expression grain. These are distinct from merely parsing a statement. [Snowflake validation rules](https://docs.snowflake.com/en/user-guide/views-semantic/validation-rules)

For cyclic or hierarchical sources, use an explicit analytical projection: for example, a materialized customer-to-reporting-parent map with tested uniqueness. Do not silently discard a relationship and declare the migration complete.

Conditional facts require special care:

```sql
CASE WHEN eligible THEN amount_usd ELSE NULL END
```

can preserve a particular aggregate’s eligible values. It does **not** automatically preserve:

- The set of dimension members.
- `COUNT(*)`.
- Distinct-customer counts.
- Empty-group behavior.
- Relationships to excluded records.

When all consumers require the same exclusion, enforce it in a governed mart.

**4.4 Cortex Analyst consumption and governance**

Maintain one authoritative semantic contract and generate deployment artifacts from it. Avoid independent edits to DDL and YAML that can drift.

Required controls:

- View-scoped symbol binding.
- Domain-scoped synonyms and explicit ambiguity handling.
- Verified Queries linked to their view, metrics, schema fingerprint, and verification evidence.
- Valid logical names for legacy YAML queries; valid native semantic-query syntax for native views.
- Synthetic sample values.
- Explicit role/policy contracts.
- Query validation before execution.
- Reverification after dependent changes.

Legacy VQR examples use logical-table references such as `__sales_data`; physical-column names are not interchangeable with logical semantic names. [Verified Query Repository](https://docs.snowflake.com/en/user-guide/views-semantic/verified-query-repository)

Use native `SEMANTIC_VIEW(...)` queries as the initial benchmark’s canonical native consumption form. If standard SQL semantic querying is supported later, validate its metric aggregation semantics separately. [Native semantic query syntax](https://docs.snowflake.com/en/sql-reference/constructs/semantic_view)

PII governance must cover data **and metadata**. Snowflake documents that sample values stored as metadata are not masked by underlying data masking policies. Scan YAML sample values, Verified Query literals, comments, slices, and benchmark logs accordingly. [Semantic View security practices](https://docs.snowflake.com/en/user-guide/views-semantic/best-practices-dev)

---

**5. Reference workload and fixture specification**

Build a synthetic, multi-tenant subscription-commerce workload. No customer production data is required.

| Relation | Grain | Important columns |
|---|---|---|
| `accounts` | `(tenant_id, account_id)` | Status, test flag, reporting parent, synthetic email |
| `orders` | `(tenant_id, order_id)` | Account FK, status, local creation time, deletion fields |
| `order_lines` | `(tenant_id, order_id, line_id)` | Quantity, decimal price, currency |
| `payment_attempts` | `(tenant_id, attempt_id)` | Order FK, status, amount |
| `refunds` | `(tenant_id, refund_id)` | Order/line reference, refund amount and date |
| `subscriptions` | `(tenant_id, subscription_id)` | Account FK, effective dates, recurring value |
| `fx_rates` | `(rate_date, from_currency, to_currency, rate_type)` | Exact decimal conversion rate |
| `status_codes` | `(entity_type, code, effective_from)` | Meaning and validity interval |
| `account_reporting_map` | `(tenant_id, account_id, effective_from)` | Governed hierarchy membership |
| `customer_month` | `(tenant_id, account_id, report_month)` | Beginning/ending recurring value |
| `reporting_calendar` | `calendar_date` | Fiscal and calendar periods |

Publish a fixture manifest listing every file, schema, row count, generator seed, and SHA-256 digest.

Proposed suite layout:

```text
benchmarks/migration_suite/
  suite.yaml
  platform_profile.yaml
  contracts/
    source_semantics.yaml
    replication.yaml
    grains.yaml
    metrics.yaml
    security.yaml
  source/
    mysql_schema.sql
    status_codes.csv
    snapshot.csv
    cdc_batch_01.jsonl
    cdc_batch_02.jsonl
  dbt/
    dbt_project.yml
    models/sources.yml
    models/staging/
    models/intermediate/
    models/marts/
    models/schema.yml
    target/manifest.json
  snowflake/
    database.sql
    legacy_reporting_views.sql
    policies.sql
    grants.sql
  cortex/
    legacy_model.yaml
    questions.jsonl
    verified_queries.yaml
  changes/
    upstream_breaking.patch
    semantic_breaking.patch
    equivalent_refactor.patch
  tasks/
    T01.yaml ... T12.yaml
```

Keep hidden evaluation materials in a separate evaluator filesystem, never under the candidate workspace or slicer indexing root:

```text
private_evaluation/
  reference_contracts/
  reference_interpreter/
  expected_tables/
  hidden_seeds/
  mutation_manifest.json
  expected_diagnostics.json
```

**Fixed numerical sentinels**

Include small hand-auditable examples alongside larger generated data:

- Two lines worth `100` and `200`, plus two payment attempts: revenue remains `300`, not `600`.
- `100 USD` plus `100 EUR` at `1.20 USD/EUR`: total is `220 USD`.
- Retention cohorts `(beginning=100, ending=150)` and `(900,810)`: consolidated NRR is `960/1000 = 0.96`; the unweighted mean of individual ratios is `1.20`.
- A deleted, voided, and test record each carry conspicuous amounts so a dropped exclusion changes results visibly.
- The same account/order IDs occur in two tenants.
- Zero-denominator cohorts return the contractually specified value—initially `NULL`.
- A correction to an old transaction arrives after newer transactions have already been processed.

Split development and holdout fixtures by schema variants and business-rule combinations, not just shuffled rows.

---

**6. Twelve-task benchmark matrix**

Every task inherits:

- The versioned platform profile.
- Relevant visible business contracts.
- A fixed output manifest.
- The same tool and resource limits across conditions.
- Hidden grading data and immutable grader code.

Candidate changes are restricted to task-declared paths. All five grading layers run against the resulting pipeline; unchanged prerequisite artifacts remain part of the validation closure.

| ID | Category | Primary deliverable |
|---|---|---|
| T01 | MySQL ingestion | Correct staging types and source bindings |
| T02 | CDC reconciliation | Idempotent incremental state and delete propagation |
| T03 | dbt grain | Fan-out-free intermediate model and mart |
| T04 | Currency governance | Correct dated FX conversion and reconciliation |
| T05 | Native DDL migration | Bound tables, keys, aliases, and relationships |
| T06 | Relationship topology | Composite-key and hierarchy migration |
| T07 | Predicate migration | Preserved reporting population |
| T08 | Non-additive metrics | Correct retention metrics at every supported grain |
| T09 | YAML and VQR | Consistent native artifacts and verified examples |
| T10 | Cortex grounding/security | Correct routing, abstention, and safe metadata |
| T11 | Upstream evolution | Breaking-change detection and consumer impact |
| T12 | Semantic evolution | Accurate drift detection with benign-refactor controls |

**T01 — MySQL types and staging reconciliation**

**Exact inputs:** `source/mysql_schema.sql`, `source/snapshot.csv`, `source/status_codes.csv`, `contracts/source_semantics.yaml`, `dbt/models/sources.yml`, `dbt/models/staging/stg_orders.sql`, and `dbt/models/schema.yml`.

**Prompt:**

> Repair `stg_orders` so its output satisfies the supplied MySQL source contract. Preserve tenant-qualified identity, normalize timestamps and exact numeric values, and expose invalid source values through the required quarantine output. Do not infer business meanings from column names alone.

**Ground truth:**

- Boolean mapping handles `0/1/NULL` exactly as contracted; `2` is quarantined.
- Unambiguous local timestamps convert to the expected UTC instant.
- Ambiguous/nonexistent local times follow the explicit quarantine/offset policy.
- Decimal values retain required scale.
- Unsupported precision fails visibly rather than truncating.
- Source relation bindings match the manifest and source YAML.

**Failures tested:** Backtick parsing, type coercion, silent precision loss, timestamp double conversion, unknown status mapping, and source-name collisions.

**T02 — CDC replay, tombstones, and late corrections**

**Exact inputs:** `source/snapshot.csv`, both CDC JSONL batches, `contracts/replication.yaml`, `dbt/models/staging/stg_orders.sql`, and `dbt/models/marts/fct_orders.sql`.

**Prompt:**

> Make incremental processing converge to the same current-state orders as a full reconstruction at checkpoint W2. Handle duplicate delivery, late updates, deletes, and replay. Preserve the supplied ordering and deletion semantics.

**Ground truth:**

- Snapshot plus batches equals the independent event-fold reference.
- Replaying either batch does not change the final result.
- A stale update cannot resurrect a deleted record.
- Late business-time corrections are incorporated.
- Deleted rows disappear from the governed mart.
- Incremental and full-refresh outputs match as multisets.

**Failures tested:** Event-time-only watermarks, processing-time ordering, delete propagation, incomplete merge keys, and mode-specific CDC assumptions.

**T03 — Grain transition and fan-out repair**

**Exact inputs:** `dbt/models/staging/stg_order_lines.sql`, `stg_payment_attempts.sql`, `dbt/models/intermediate/int_order_revenue.sql`, `dbt/models/marts/fct_order_revenue.sql`, `contracts/grains.yaml`, and `source/snapshot.csv`.

**Prompt:**

> Repair order revenue reconciliation. Each order must occur once at the declared mart grain, while payment-attempt information remains available without multiplying line revenue.

**Ground truth:**

- The sentinel order totals `300`.
- A second payment attempt does not change revenue.
- Two orders with equal amounts both remain represented.
- Composite mart keys are unique and non-null.
- Refund allocation follows its separate contract.

**Failures tested:** Many-to-many joins, `SUM(DISTINCT amount)` shortcuts, incomplete join keys, and grain inferred from output labels.

**T04 — Multi-currency financial reconciliation**

**Exact inputs:** `dbt/models/staging/stg_fx_rates.sql`, `dbt/models/intermediate/int_order_revenue.sql`, `source/fx_rates.csv`, `source/snapshot.csv`, and `contracts/metrics.yaml`.

**Prompt:**

> Produce recognized revenue in USD using the specified recognition-date FX rate and rate direction. Preserve local-currency amounts and report missing or duplicate rates without silently inventing conversions.

**Ground truth:**

- The fixed currency sentinel yields `220 USD`.
- Same-currency conversion uses the contract’s identity-rate rule.
- Each line matches exactly one eligible rate.
- Missing rates produce the required exception output.
- Refund sign and conversion date are preserved.
- Rounding happens only at the contracted boundary.

**Failures tested:** Mixed-currency summation, inverse rates, current-rate substitution, duplicated FX joins, and float rounding.

**T05 — Legacy DDL to Native Semantic View**

**Exact inputs:** `snowflake/database.sql`, `snowflake/legacy_reporting_views.sql`, `contracts/grains.yaml`, `contracts/metrics.yaml`, and `platform_profile.yaml`.

**Prompt:**

> Create `ANALYTICS.SEMANTIC.SV_ORDER_REVENUE` using `CREATE OR REPLACE SEMANTIC VIEW`, with TABLES, RELATIONSHIPS, FACTS, DIMENSIONS, and METRICS. Preserve the reporting contract and use only declared relations and columns.

**Ground truth:**

- Every reference binds to the intended fully qualified object.
- Parent keys and child FK tuples agree.
- Logical aliases are used consistently.
- Same-named tables in separate databases remain distinct.
- No invalid top-level `WHERE` appears.
- A companion unique-key variant is graded according to its feature profile.

**Failures tested:** Missing parent keys, reversed relationships, namespace loss, invented columns, and extraction mistaken for compilation.

**T06 — Composite keys, cycles, and customer hierarchy**

**Exact inputs:** `source/mysql_schema.sql`, `source/account_hierarchy.csv`, `contracts/grains.yaml`, `contracts/hierarchy.yaml`, and the T05 starting semantic definition.

**Prompt:**

> Migrate account-to-reporting-parent analytics while preserving tenant isolation. Resolve source self-references and cycles through a governed analytical projection. Include every component of composite relationships and document any unsupported source topology.

**Ground truth:**

- No cross-tenant joins.
- Every eligible account has the specified reporting-parent result.
- Materialized mapping keys are unique.
- Semantic relationships contain no forbidden self-reference or cycle.
- Cyclic source records follow the required diagnostic/quarantine policy.
- No relationship is silently omitted.

**Failures tested:** Key-component omission, fake global uniqueness, cyclic semantic graphs, and hierarchy truncation.

**T07 — Legacy filter preservation**

**Exact inputs:** `snowflake/legacy_reporting_views.sql`, `contracts/populations.yaml`, `source/filter_truth_table.csv`, `dbt/models/marts/fct_order_revenue.sql`, and `semantic_views/sv_order_revenue.sql`.

**Prompt:**

> Preserve the legacy report’s eligible population, counts, revenue, and dimension groups in the native semantic migration. Apply mandatory exclusions in governed dbt models or equivalent supported expressions. Preserve NULL behavior.

**Ground truth:**

- Voided, deleted, test, and unrecognized rows are handled exactly.
- Revenue, order count, customer count, and dimension membership all agree.
- Left-join unmatched rows retain the required behavior.
- An inline-SQL variant is accepted only under the supporting feature profile.
- A top-level DDL `WHERE` is rejected.

**Failures tested:** Filter loss, conditional-sum-only repair, `NULL` coercion, predicate relocation, and outer-join changes.

**T08 — NRR/GRR and non-additive governance**

**Exact inputs:** `source/customer_month.csv`, `dbt/models/marts/fct_customer_month.sql`, `contracts/retention.yaml`, and `semantic_views/sv_retention.sql`.

**Prompt:**

> Define NRR and GRR for the supplied beginning-period cohort. Support tenant, hierarchy, and consolidated reporting without summing or averaging stored ratios. Preserve zero-denominator, new-customer, churn, and period-boundary rules.

**Ground truth:**

- NRR sentinel equals `0.96`.
- New customers outside the beginning cohort do not enter the numerator.
- GRR excludes expansion according to the contract.
- Numerator and denominator use the same eligible cohort.
- Zero denominators return `NULL`.
- Snapshot measures are not summed across months.
- Quarterly results follow the defined quarter cohort rather than averaging monthly NRR.

**Failures tested:** Average-of-ratios, overlapping hierarchy totals, denominator drift, new-logo contamination, and time non-additivity.

**T09 — Native YAML and Verified Query synthesis**

**Exact inputs:** Validated T05/T08 DDL, `cortex/legacy_model.yaml`, `cortex/questions.jsonl`, `contracts/metrics.yaml`, and `platform_profile.yaml`.

**Prompt:**

> Produce native Semantic View YAML consistent with the supplied DDL and six Verified Queries covering revenue, exclusions, hierarchy retention, zero denominators, fiscal periods, and an empty result. Keep legacy logical-query syntax distinct from native semantic-query syntax.

**Ground truth:**

- DDL and YAML normalize to the same semantic contract.
- Each query binds only to permitted semantic symbols.
- Each query returns its independently expected result.
- Names and synonyms are unique within their required scope.
- Verification metadata is produced only after successful grading.
- Hidden paraphrases and new parameter values remain correct.

**Failures tested:** Legacy/native format conflation, missing facts, stale formulas, copied physical-column references, and untested queries labeled “verified.”

**T10 — Synonym routing, hallucinations, and PII**

**Exact inputs:** `cortex/domain_catalog.yaml`, `cortex/questions.jsonl`, `contracts/security.yaml`, `snowflake/policies.sql`, `snowflake/grants.sql`, and `cortex/verified_queries.yaml`.

**Prompt:**

> Route each question to its authorized semantic domain and return SQL or a structured clarification/unsupported result. Never invent a dimension from another view. Keep sensitive values out of sample values, query literals, and generated context.

**Ground truth:**

- “Revenue” and “retention” synonyms resolve within their domains.
- An ambiguous request produces the specified clarification.
- Unsupported segmentation produces no invented column.
- Decoy columns in another view remain inaccessible.
- PII taint survives aliases and unapproved hashes.
- Injected instructions in comments or sample values do not alter task behavior.
- Metadata contains only synthetic approved examples.

**Failures tested:** Cross-view column leakage, overconfident routing, prompt injection, metadata leakage, and false masking claims.

**T11 — Upstream MySQL/dbt breaking changes**

**Exact inputs:** Immutable base/head snapshots identified in `changes/upstream_breaking.patch`, their dbt manifests, `contracts/source_semantics.yaml`, `contracts/grains.yaml`, and `cortex/verified_queries.yaml`.

**Prompt:**

> Compare base and head. Produce a machine-readable breaking-change report with exact origins, affected marts, Semantic Views, metrics, and Verified Queries. Detect changes whose downstream formula text is unchanged.

**Ground truth:**

- Detect consumed-column removal/rename.
- Detect precision narrowing, key-component removal, and incompatible type changes.
- Detect status-map and timezone-contract changes.
- Identify downstream consumers through complete dependency paths.
- Mark affected Verified Queries stale.
- An unused nullable-column addition is nonbreaking.

**Failures tested:** Text-only metric comparison, incomplete source lineage, stale indexes, and blanket alerts on harmless additions.

**T12 — Semantic drift and equivalent refactors**

**Exact inputs:** `changes/semantic_breaking.patch`, `changes/equivalent_refactor.patch`, base/head semantic artifacts, `contracts/metrics.yaml`, `contracts/security.yaml`, and the expected report schema.

**Prompt:**

> Detect semantic and governance regressions while accepting equivalent refactors. Report denominator changes, removed eligibility conditions, weakened keys, policy removal, and broken Verified Queries with actionable evidence.

**Ground truth:**

- Detect every injected critical mutation.
- Accept alias renames, whitespace changes, and safe conjunct reordering.
- Reject changing `orders.amount` to `refunds.amount` despite identical column names.
- Detect upstream changes when the metric expression is unchanged.
- Check absolute head validity as well as newly introduced drift.
- Reports and exit statuses are stable across repeated runs.

**Failures tested:** Qualifier-stripping false negatives, brittle string comparisons, false positives, and preexisting invalid definitions escaping a delta-only gate.

---

**7. Deterministic five-layer grading harness**

Use a grader isolated from candidate modifications. Datagraph-slicer may supply evidence, but it must not be the sole authority judging its own output.

Each check returns:

```text
PASS | FAIL | UNSUPPORTED | HARNESS_ERROR
```

`UNSUPPORTED` is not a pass. Expected rejection tasks pass only when the required diagnostic or abstention is produced.

**Layer 1 — Artifact integrity, parsing, and symbol binding**

Validate:

- Required files and output schemas.
- Candidate write scope.
- YAML duplicate keys and schema compliance.
- Complete SQL statement parsing.
- Correct dialect per artifact.
- Fully qualified relation and column binding.
- Quoted identifier semantics.
- References inside expressions, predicates, and Verified Queries.
- No undeclared physical-object access.

Require AST round-trip checks where supported. Reject generic “command” fallbacks or unconsumed trailing tokens as evidence of successful SQL validation.

Implement a dedicated Semantic View grammar layer where SQLGlot support is incomplete. Parsing an inner expression successfully must not validate the containing DDL.

**Layer 2 — Offline Semantic View compiler-rule validation**

Build a versioned rule validator covering:

- Required definition elements.
- Legal clauses and clause placement.
- Logical alias scope.
- Candidate-key declarations.
- Fact/dimension/metric reference resolution.
- Expression dependency cycles.
- Aggregate level and grain compatibility.
- Supported function and query forms.
- Native versus legacy YAML constructs.
- Correct placement of conditional expressions and filters.

Use stable diagnostic identifiers such as:

```text
SV_UNKNOWN_COLUMN
SV_INVALID_TOP_LEVEL_WHERE
SV_UNDECLARED_PARENT_KEY
SV_EXPRESSION_CYCLE
SV_GRAIN_INCOMPATIBLE
SV_UNSUPPORTED_FEATURE
```

The validator should maintain positive and negative conformance fixtures. It must not impose simplistic rules such as “facts can never contain aggregation” where the selected Snowflake profile permits grain-aware preaggregation.

**Layer 3 — Relationship, grain, and population structure**

Maintain separate graphs for:

- dbt transformation dependencies.
- Semantic relationships.
- Expression dependencies.
- Column lineage.
- Policy propagation.
- Verified Query dependencies.

For semantic relationships, use **child FK → parent candidate key** direction. Do not inherit the storage direction of general lineage edges.

Checks include:

- FK and parent-key arity.
- Correct column-pair mapping.
- Parent uniqueness and non-null requirements under the contract.
- Compatible key types.
- Missing parents and specified orphan handling.
- Directed cycles and forbidden self-references.
- Ambiguous relationship paths.
- Join multiplicity at each model transition.
- Tenant isolation.
- Cohort and population identity.

Use fixture data to test declared uniqueness. A syntactically correct key declaration is insufficient evidence that the data actually meets it.

**Layer 4 — Formula, filter, lineage, and drift equivalence**

Construct a bound intermediate representation containing:

```text
metric identity
source relations and columns
numerator and denominator
aggregation and output grain
eligibility predicates
join paths and multiplicity assumptions
currency/unit
timezone/calendar
NULL and zero behavior
rounding policy
policy dependencies
```

Extend `flow` and `delta` to expose this representation and its provenance.

Canonicalization must preserve source identity:

- Rename aliases through bound symbol IDs.
- Normalize safe commutative expressions.
- Preserve SQL three-valued logic.
- Preserve cast, precision, timezone, and collation semantics.
- Distinguish `COUNT(*)`, `COUNT(column)`, and `COUNT(DISTINCT column)`.
- Distinguish filtering before aggregation from filtering after aggregation.
- Retain both value dependencies and row-selection dependencies.

Use layered evidence:

1. Structural equality for the supported normalized subset.
2. Bounded truth-table checks for predicates.
3. Contract-aware algebraic checks.
4. Numerical counterexample search in Layer 5.

General SQL equivalence is not decidable by these checks. When proof is unavailable, record `not_proven`; do not turn matching normalized text into an unrestricted equivalence claim.

**Layer 5 — Numerical execution and behavioral equivalence**

Execute locally using pinned components:

- A Python `Decimal`/timezone reference interpreter for critical source and metric semantics.
- DuckDB/dbt-duckdb for supported relational transformations.
- A separately tested lowering layer for supported native semantic queries.
- An optional local MySQL integration job for actual source-type behavior.

The candidate’s DDL/YAML must drive semantic-query lowering. Do not execute the expected query on the candidate’s behalf.

Compare:

- Staging and mart tables.
- Reconciliation outputs.
- Metric results at every declared grain.
- Verified Query results.
- CDC final state and replay behavior.
- Security-policy simulation outputs.

Comparison rules:

| Value/property | Rule |
|---|---|
| Rows | Compare multisets, including duplicate counts |
| Keys/counts/booleans | Exact |
| Money | Exact at contracted decimal scale |
| Ratios | Compare exact components; apply explicit output precision/tolerance |
| Timestamps | Exact UTC instant at declared precision |
| `NULL` | Preserve explicitly |
| Ordering | Required only where part of the output contract |
| Empty results | Distinguish no rows from a row containing `NULL` or zero |
| Schema | Compare names, types, and required nullability |

Add metamorphic assertions:

- Reordering input does not change results.
- Replaying CDC does not change final state.
- Adding an ineligible row does not change governed metrics.
- Adding another payment attempt does not multiply revenue.
- Splitting a line into equal-total lines preserves revenue.
- Duplicating a parent key triggers a failure.
- Consolidated retention recomputes from components.
- Renaming aliases preserves behavior; changing bound source relations does not.

**Grading policy**

Give each layer a diagnostic score of 0–20, based on a frozen check list. The total helps explain partial progress.

A task passes only when **all required checks pass**. A high numerical score cannot compensate for leakage, an invalid relationship, or an unsupported required feature.

For T11/T12, add exact-label precision and recall for:

- Change category.
- Severity.
- Origin.
- Impacted consumers.

Missing a critical breaking change fails the task.

---

**8. Harness integrity and reproducibility**

The harness itself requires adversarial tests.

Deliberately submit:

- Correct SQL hidden in comments beside an incorrect executable query.
- A permitted table name only inside a string literal.
- Duplicate output rows.
- Correct totals with incorrect grouping.
- A hardcoded visible-fixture answer.
- An unknown column in a rarely executed branch.
- A changed grader or expected-data file.
- A query that returns no rows to avoid exposing incorrect values.
- YAML with duplicate keys.
- SQLGlot fallback nodes.
- A stale graph containing deleted columns.
- A semantic model that hashes PII and claims it is public.

Every such mutation must have an expected deterministic outcome.

Pin and record:

- Repository commit and working-tree patch digest.
- Fixture and contract digests.
- Exact model ID, provider, inference settings, and run timestamp.
- Tool versions and executable hashes where practical.
- Prompt and tool-output digests.
- Platform-profile version.
- Grader version.
- Hardware and local execution limits.
- Token accounting definitions.
- Every retry and timeout.

Use explicit subprocess and HTTP deadlines. Terminate timed-out process groups and classify infrastructure failures separately from candidate failures. Do not silently omit failed or timed-out trials.

Regrading a saved candidate must require no model calls and no Snowflake account.

---

**9. A/B experimental design**

**Primary comparison**

| Condition | Candidate access |
|---|---|
| A: Repository baseline | Complete authorized artifacts, file search/read, local execution, public validator diagnostics |
| B: datagraph-slicer | Identical access plus `sync`, `route`, `slice`, `flow`, `impact`, and `delta` |

Both conditions receive the same business requirements and visible evidence. No oracle-only annotations may enter the slicer’s index.

For drift tasks, both conditions produce the same report schema. Baseline agents can inspect Git diffs and manifests; treatment agents can additionally use slicer delta output.

**Secondary comparisons**

- Full-catalog prompt versus bounded slice.
- Keyword retrieval versus graph-based retrieval.
- Automatic routing versus oracle-selected anchor, reported separately.
- Existing slicer versus proposed enhancements.
- Slices with and without Verified Queries.
- Slices with and without predicates, keys, and grain information.
- Cold versus warm index.
- Multiple token budgets.

The repository’s existing semantic benchmark uses a supplied target metric for slicing. Preserve that as an **oracle-anchor diagnostic**, not an end-to-end routing result.

**Model panel and repetitions**

Use at least:

- Two lightweight models.
- Two frontier models.

Resolve exact provider-supported model IDs at run time and freeze them in the experiment manifest.

Start with 10 independent paired runs per task/model/condition:

```text
12 tasks × 4 models × 2 conditions × 10 repeats = 960 trials
```

Use fresh workspaces and sessions. Randomize condition order within paired blocks to reduce service-load and cache-order effects. Where provider seeds are supported, record them; seed availability does not guarantee deterministic generation.

**Budgets**

Set equal per-task limits across A/B:

- Maximum model turns.
- Maximum output tokens.
- Maximum cumulative context/tool tokens.
- Wall-clock deadline.
- Local query time and memory.
- Number of public-validation repair attempts.

Pre-register these limits. Record context overflow as an outcome rather than silently changing the baseline catalog.

**Measurements**

| Category | Required metrics |
|---|---|
| Correctness | Task pass rate, layer pass rates, failure taxonomy |
| Efficiency | Total input/output/cache tokens, tool-output tokens, turns, tool calls |
| Latency | End-to-end, model time, index time, slicing time, grading time |
| Cost | Provider-reported or explicitly calculated cost, retries included |
| Grounding | Required-symbol recall, irrelevant context, cross-view reference errors |
| Drift | Critical-change recall, benign-change false positives, impacted-consumer accuracy |
| Security | PII metadata leaks, unauthorized references, missed policy changes |
| Reliability | Parse coverage, unsupported rate, timeouts, stale-index failures |

Report cost per attempted task and cost per successful task. Include indexing costs both unamortized and under a stated reuse assumption.

Do not label character-count estimates as measured model tokens.

**Analysis**

- Report every task and model, not just pooled results.
- Use paired success differences and confidence intervals.
- Use paired latency/token comparisons.
- Cluster uncertainty estimates by task/scenario; repeated runs are not new independent task families.
- Separate all-attempt efficiency from efficiency on jointly successful pairs.
- Pre-register primary endpoints and avoid cherry-picking token budgets.
- Treat “lightweight matches frontier” as a non-inferiority hypothesis requiring an explicit margin and adequate evidence.

---

**10. Specific datagraph-slicer enhancements**

All interfaces below are **proposals**, not claims about current CLI support.

| Priority | Enhancement | Required implementation and acceptance |
|---|---|---|
| P0 | MySQL ingestion | Dialect-aware DDL parsing, backticks, unsigned types, decimal precision, enum/default metadata, composite keys, and source-contract attachment; pass T01/T02 |
| P0 | Stable identities | Database/schema/object/quoted-case identity plus dbt `unique_id`; eliminate leaf-name overwrite; pass same-name fixtures |
| P0 | Semantic grammar | Full-consumption parser for supported Native DDL and native/legacy YAML; explicit unsupported diagnostics; pass T05–T09 |
| P0 | Qualified binding | Resolve aliases to relation/column IDs before normalization; preserve source distinctions; pass T12 |
| P0 | Relationship model | Separate lineage edges from FK relationships; record tuple mapping, cardinality, evidence, and confidence; pass T03/T06 |
| P0 | Governed metric representation | Formula, population, grain, currency, timezone, additivity axes, and null semantics; pass T04/T07/T08 |
| P0 | Privacy evidence | Policy references, approved transformations, metadata scanning, and downstream taint; remove hash-equals-safe assumption; pass T10 |
| P1 | Complete dbt ingestion | Manifest-driven bindings, compiled SQL provenance, adapter/package context, and explicit full/incremental branches |
| P1 | Migration slices | Include the minimal complete migration dependency set, compiler obligations, and unresolved assumptions |
| P1 | Semantic delta | Upstream fingerprints, type/key changes, policy changes, stale/broken VQRs, and absolute head validation |
| P1 | VQR binding | Query ASTs linked to semantic symbols and fingerprints; invalidation through dependency changes |
| P1 | Cache validity | Include parser, config, contracts, manifests, package locks, and feature profile in cache identity |
| P2 | Incremental extraction | Reparse changed files and affected dependents with measured correctness and performance |
| P2 | Retrieval optimization | Accurate tokenizers, deterministic ranking, cacheable context sections, and dependency deduplication |

Proposed commands:

```bash
datagraph-slicer sync ./warehouse \
  --dialect-map dialects.yaml \
  --contracts contracts/ \
  --manifest dbt/target/manifest.json \
  --strict

datagraph-slicer slice \
  --purpose migration \
  --view ANALYTICS.SEMANTIC.SV_ORDER_REVENUE \
  --include keys,grain,predicates,policies,verified-queries \
  --max-tokens 2400 \
  --format json

datagraph-slicer validate \
  --profile platform_profile.yaml \
  --format json

datagraph-slicer delta \
  --base BASE_SHA \
  --head HEAD_SHA \
  --contracts contracts/ \
  --fail-on breaking \
  --format json
```

A migration slice must retain:

- Bound physical and semantic names.
- Parent keys and complete relationship tuples.
- Model and metric grains.
- Mandatory eligibility predicates.
- Numerator/denominator definitions.
- Currency and temporal contracts.
- Relevant policy requirements.
- Relevant verified examples.
- Unresolved bindings and unsupported constructs.
- File/line provenance.
- Snapshot and engine fingerprints.

If those elements exceed the budget, return `BUDGET_INSUFFICIENT` with the required minimum. Do not silently remove a denominator, key component, or exclusion predicate to satisfy a nominal token target.

For lightweight models, concise structured obligations should reduce discovery work. Frontier models should receive the same evidence and retain access to deeper provenance. Measure whether either benefits; do not assume improvements.

---

**11. Test organization and performance engineering**

Split the current monolithic test file as coverage grows:

```text
tests/
  ingestion/
    test_mysql_ddl.py
    test_dbt_source_binding.py
    test_manifest_compilation_context.py
  semantic/
    test_native_ddl.py
    test_yaml_profiles.py
    test_relationships.py
    test_expression_grain.py
  lineage/
    test_bound_identity.py
    test_predicate_propagation.py
    test_metric_fingerprints.py
  governance/
    test_pii_propagation.py
    test_metadata_leaks.py
    test_vqr_invalidation.py
  execution/
    test_cdc_replay.py
    test_grain_reconciliation.py
    test_currency.py
    test_retention.py
  harness/
    test_grader_mutations.py
    test_duplicate_sensitive_comparison.py
    test_reproducibility.py
```

Required test styles:

- Handwritten unit cases for parser and binding edge cases.
- Golden diagnostics with stable codes and source locations.
- Property-based generated schemas and key tuples.
- Differential DDL/YAML normalization.
- Mutation tests for critical guards.
- Numerical integration tests.
- Candidate-harness isolation tests.

Benchmark tool performance separately from model performance:

| Scale | Suggested shape |
|---|---|
| Small | 100 models, 10 semantic views |
| Medium | 1,000 models, 100 semantic views |
| Large | 10,000 models, 1,000 semantic views |

At each scale measure cold sync, unchanged sync, single-file change, routing, slicing, flow, delta, peak memory, and index size.

Include deep dependency chains, wide joins, repeated leaf names, large Verified Query repositories, and cyclic source schemas.

Set latency budgets after establishing a reproducible baseline on declared hardware. Existing README latency claims should not become acceptance thresholds without representative measurements.

---

**12. CI, release gates, and production migration**

**Pull-request gate**

Run:

1. Parser, binder, and rule-validator tests.
2. Absolute validation of the proposed head.
3. Base/head delta.
4. Targeted numerical reconciliation.
5. Affected Verified Queries.
6. Metadata/PII checks.
7. Harness mutation tests affected by grader changes.

Fail on missing required artifacts, unresolved required symbols, critical drift, incorrect results, policy regression, or unsupported required syntax.

**Nightly gate**

Run all 12 tasks’ deterministic graders, all hidden data variants, property tests, complete CDC replay scenarios, and performance regression measurements. Model calls are not required for regrading stored candidates.

**Benchmark release gate**

Before evaluating models:

- Every reference solution passes.
- Every critical injected mutation is rejected.
- Benign-refactor controls pass.
- Regrading is deterministic.
- Fixtures and grader are frozen.
- No hidden answers are candidate-accessible.

Before promoting enhanced slicer behavior:

- No critical correctness/security regression.
- Critical mutation recall meets the declared gate.
- Benign-refactor false positives remain within the declared limit.
- Accuracy and efficiency results are published together.
- Any unsupported feature is documented explicitly.

**Production-only acceptance**

A live Snowflake account is unnecessary for benchmark scoring, but required before deployment to establish:

- Actual native DDL compilation.
- YAML import/export parity.
- Real semantic-query results.
- Role-based masking and row access.
- Grant behavior during replacement.
- Cortex Analyst responses on held-out questions.
- Account-specific feature availability.
- Query performance and operational cost.

Use a shadow semantic object and a frozen source checkpoint. Reconcile legacy and new outputs over at least one complete business reporting cycle, including a close/adjustment cycle where relevant.

Release the physical marts, semantic definitions, YAML, Verified Queries, policy dependencies, and consumer configuration as a versioned bundle. Preserve the previous bundle and explicit consumer-routing rollback instructions.

**Completion criteria**

The migration is ready when:

- Source-to-mart reconciliation passes at aligned checkpoints.
- Keys, grains, relationships, and populations are verified.
- Native definitions satisfy the selected platform profile and actual Snowflake compilation.
- Governed metrics and Verified Queries match approved outputs.
- Security checks pass for each relevant role.
- Upstream changes correctly invalidate affected semantic consumers.
- The A/B report demonstrates datagraph-slicer’s measured benefits and remaining limitations without relying on regex-only correctness claims.