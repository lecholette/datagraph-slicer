I couldn't write `docs/fable_5_2_datagraph_slicer_design.md`: this session has file read access only, so the full spec is below, ready to save at that path. `date` didn't run for the same reason; I used the environment date, 2026-11-10.

I read `store.py`, `slicer.py`, `pagerank.py`, `router.py`, `flow.py`, `delta.py` and `cli.py` in full. I didn't read `ast_extractor.py`, `flow_query.py`, the tests or `HELP.md`. Nothing here has been run. The sqlglot, dbt manifest and Snowflake DDL details are from memory and are flagged where they need checking against pinned versions.

The brief is wrong in six places that change the design:

1. **The mapping isn't 1:1.** Code extraction is file-local. Binding an unqualified column or a `SELECT *` needs the upstream model's output columns, so column binding has to move into the global bind pass.
2. **Raw dbt SQL isn't statically resolvable.** Jinja is a program. Raw mode gets relation-level edges always, and column-level facts only for models that render under a stub context.
3. **`flow` can't answer "why is revenue $1.2M lower."** It can list structural divergences in ranked order. Attributing dollars needs the warehouse. In your example the booking mart and NetSuite probably share no lineage, so the output is a side-by-side, with no path to diff.
4. **SQL doesn't declare join cardinality.** Grain comes from PK declarations, unique tests or GROUP BY, each with provenance. Fan-out is reported as a risk.
5. **"<2s sync" is unmeasured.** Cold sync runs pure-Python sqlglot over every model. The design protects warm sync and query latency; the cold number is unknown until it's measured.
6. **`_anchor` silently returns `rows[0]` on multiple matches** (`codegraph_slicer/slicer.py:216`). For metrics that is the silent-wrong-number failure, so ambiguity becomes an error.

One non-design flag: the brief says "the enterprise data warehouse" but the paths say `examples/acme_warehouse` and `acme-corp/data-warehouse`. If the `SV_FINANCE_*` names and formulas come from a real warehouse, the fixture needs to be synthetic before it's committed.

---

# datagraph-slicer: design spec

**Date:** 2026-11-10 · **Status:** design only, nothing executed · **Base:** `codegraph-slicer` v0.3.7 (`9d16fb5`)

## 0. Decisions

| # | Decision | Why |
|---|---|---|
| D1 | Keep `files / symbols / raw_edges / edges / diagnostics / metadata`. Add five raw-layer tables and two bound-layer tables. | Every query in `slicer.py`, `pagerank.py`, `router.py` and `delta.py` joins `edges` to `symbols`. Renaming buys nothing. |
| D2 | **Extract is file-local and cached by sha. Bind is global and runs on every sync that changed anything.** Column binding, star expansion, attribute patching, grain, PII taint and fingerprints all happen in bind. | Same split as `raw_edges` → `_rebind` (`store.py:673`). It is the only way a content-hash cache stays correct when a downstream `SELECT *` depends on an upstream column list. |
| D3 | **All SQL parsing happens at sync. Query commands never import sqlglot, yaml or jinja2.** | Importing sqlglot alone likely costs more than the 25 ms `route` budget. Normalized expressions and predicate conjuncts are stored precomputed. |
| D4 | Ambiguous anchors raise `AmbiguousAnchorError` with candidates. | See correction 6. |
| D5 | Atoms are never cut. A slice item is emitted whole, in a declared compact form, or omitted with a count. | A truncated verified query or formula is a wrong example. |
| D6 | Unknowns are diagnostics. Unresolved stars, opaque Jinja and UDTFs produce `complete=false` plus a boundary list; no guessed edges. | Port of `flow.py`'s refusal discipline to a setting where a partial trace is still useful. |
| D7 | `delta` refuses to compare databases with different `engine_sha`, and excludes nodes whose `ingest_mode` differs between base and head. | Normal forms change with the sqlglot version; compiled and raw SQL differ textually. Both produce false drift. |
| D8 | PageRank runs over relation and semantic nodes only. Column and CTE ordering comes from lineage distance. | The pure-Python iteration (`pagerank.py:68`) is fine at thousands of nodes and slow at tens of thousands. |
| D9 | Fork and strip: delete the Python/Java/TS extractors from this package and keep module names. | Two consumers isn't enough to design a shared core. Same file names keep upstream diffs readable. |

## 1. What carries over

| Module | Verdict | Notes |
|---|---|---|
| `store.py` transaction, snapshot and freshness | Keep | `_sync` skeleton, `read_snapshot`, `StaleSnapshotError`. Replace `SUPPORTED_EXTENSIONS` discovery (`store.py:164`) and the engine digest inputs (`store.py:392-410`). |
| `store.py::_rebind` | Replace body, keep contract | It still deletes and rebuilds `edges` and `diagnostics` (`store.py:839-840`). Import-alias logic goes; relation and column binding comes in. |
| `slicer.py` budgeting | Keep | `tokens_for_length`, `_with_output_tokens` (`slicer.py:82-104`), the admit-or-pop loop, `omitted`, `retrieve_details`. |
| `slicer.py::_anchor` | Replace | New typed grammar (§2.4). |
| `slicer.py::query_call_impact` | Generalize | Hard-wired to `CALLS` and function kinds (`slicer.py:331`). Needs direction, edge-kind set, result grouping. |
| `pagerank.py` | Keep | `build_repo_map` only reads `files.skeleton` (`pagerank.py:166-173`), so it works once skeletons are data-shaped. Change the edge-kind list and unseeded personalization. |
| `router.py` | Keep shape, replace signals and axes | §4.6. |
| `flow.py` | Replace | 1,446 lines of Python-AST CFG. Reusable: `_flow_reachable` (`flow.py:1391`), the token fixed point, the columnar compact projection (`flow.py:40`). |
| `delta.py` | Keep scaffolding | `_cycles` (`delta.py:41`), summary/priority projection, v2 filters. Rules are new (§6). |
| `cli.py` | Keep | Renderers dispatch on payload shape (`cli.py:200`); add branches. Add exit code 1 for gated findings. |

Edge-kind lists are hard-coded in at least four places (`pagerank.py:61`, `pagerank.py:376`, `slicer.py:515`, `delta.py:89`). First task: one `schema.py` with the kind sets, imported everywhere.

## 2. SQLite schema and anchors

### 2.1 Tables

```sql
-- Existing, with additions marked
CREATE TABLE files(
  path TEXT PRIMARY KEY, module TEXT NOT NULL, blob_sha TEXT NOT NULL,
  loc INTEGER NOT NULL, skeleton TEXT NOT NULL,
  kind TEXT NOT NULL,          -- + dbt_sql | dbt_yaml | semantic_ddl | semantic_yaml
  ingest_mode TEXT NOT NULL);  -- + compiled | rendered | opaque | na
CREATE TABLE symbols(          -- unchanged 11 columns, plus origin
  symbol_id TEXT PRIMARY KEY, file_path TEXT NOT NULL REFERENCES files(path) ON DELETE CASCADE,
  module TEXT NOT NULL, qualname TEXT NOT NULL, kind TEXT NOT NULL,
  start_line INTEGER NOT NULL, end_line INTEGER NOT NULL, signature TEXT NOT NULL,
  body TEXT NOT NULL, cx INTEGER NOT NULL, token_est INTEGER NOT NULL,
  origin TEXT NOT NULL DEFAULT 'extract');   -- + extract | bind
-- raw_edges, edges, metadata: unchanged
-- diagnostics: + code TEXT NOT NULL (stable machine code; reason stays human text)

-- Raw layer: written by extract, FK-cascaded on files(path), never touched by bind
-- except the bound_id column.
CREATE TABLE scopes(
  file_path TEXT NOT NULL REFERENCES files(path) ON DELETE CASCADE,
  scope_id TEXT NOT NULL,        -- same string as the owning symbol_id
  parent_scope TEXT NOT NULL,    -- '' for root
  kind TEXT NOT NULL,            -- root | cte | subquery | union_branch | vq
  ordinal INTEGER NOT NULL,      -- dependency order within file
  distinct_ INTEGER NOT NULL, group_keys TEXT NOT NULL,  -- JSON array of expr_norm
  set_op TEXT NOT NULL,          -- '' | UNION | UNION ALL | INTERSECT | EXCEPT
  has_limit INTEGER NOT NULL,
  opaque TEXT NOT NULL,          -- '' or diagnostic code
  start_line INTEGER NOT NULL, end_line INTEGER NOT NULL,
  PRIMARY KEY(file_path, scope_id));
CREATE TABLE scope_sources(      -- FROM and JOIN items; a join is a source with a join_type
  file_path TEXT NOT NULL REFERENCES files(path) ON DELETE CASCADE,
  scope_id TEXT NOT NULL, ordinal INTEGER NOT NULL, alias TEXT NOT NULL,
  ref_kind TEXT NOT NULL,        -- ref | source | relation | scope | table_function
  ref TEXT NOT NULL,             -- raw: 'stg_x' | 'stripe.charges' | 'db.sch.t' | scope_id
  join_type TEXT NOT NULL,       -- FROM | INNER | LEFT | RIGHT | FULL | CROSS | SEMI | ANTI | ASOF
  line INTEGER NOT NULL,
  bound_id TEXT,                 -- written by bind; NULL when unresolved
  PRIMARY KEY(file_path, scope_id, ordinal));
CREATE TABLE scope_cols(
  file_path TEXT NOT NULL REFERENCES files(path) ON DELETE CASCADE,
  scope_id TEXT NOT NULL, ordinal INTEGER NOT NULL,
  out_name TEXT NOT NULL,        -- '*' for a star item
  expr TEXT NOT NULL, expr_norm TEXT NOT NULL,
  transform TEXT NOT NULL,       -- passthrough | rename | expression | conditional | aggregate | window | literal | star
  agg TEXT NOT NULL,             -- '' | SUM | COUNT | COUNT_DISTINCT | AVG | MIN | MAX | other
  refs TEXT NOT NULL,            -- JSON [[qualifier|null, column], ...]
  star_mods TEXT NOT NULL,       -- JSON {exclude:[], rename:{}, replace:{}} or ''
  line INTEGER NOT NULL,
  PRIMARY KEY(file_path, scope_id, ordinal));
CREATE TABLE scope_preds(        -- one row per top-level AND conjunct
  file_path TEXT NOT NULL REFERENCES files(path) ON DELETE CASCADE,
  scope_id TEXT NOT NULL,
  clause TEXT NOT NULL,          -- WHERE | HAVING | QUALIFY | JOIN_ON
  source_ordinal INTEGER NOT NULL,   -- scope_sources.ordinal for JOIN_ON, else -1
  conjunct_norm TEXT NOT NULL, conjunct TEXT NOT NULL,
  refs TEXT NOT NULL, line INTEGER NOT NULL,
  PRIMARY KEY(file_path, scope_id, clause, source_ordinal, conjunct_norm));
CREATE TABLE raw_attrs(          -- YAML and DDL properties addressed to a node by raw name
  file_path TEXT NOT NULL REFERENCES files(path) ON DELETE CASCADE,
  target_ref TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, line INTEGER NOT NULL,
  PRIMARY KEY(file_path, target_ref, key, value));

-- Bound layer: deleted and rebuilt by bind, like edges.
CREATE TABLE node_attrs(
  symbol_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, source_file TEXT NOT NULL,
  PRIMARY KEY(symbol_id, key, value));
CREATE TABLE terms(              -- route lookup: names and synonyms, lowercased
  term TEXT NOT NULL, symbol_id TEXT NOT NULL, weight INTEGER NOT NULL,
  PRIMARY KEY(term, symbol_id));
CREATE INDEX na ON node_attrs(key, value);
```

`node_attrs` keys: `layer`, `materialized`, `domain`, `relation_name`, `data_type`, `description`, `grain` (JSON array), `grain_source` (`declared_pk | unique_test | group_by | distinct | unknown`), `formula_norm`, `additivity`, `invariant` (multi-valued, prefixed `declared:` or `derived:<rule>:`), `pii`, `masking_policy`, `question`, `verified_at`, `open_columns`, `local_hash`, `fp_data`, `fp_rows`.

New `metadata` keys: `dialect`, `dbt_project`, `static_profile`, `manifest_stat`, `manifest_sha`, `sqlglot_version`, `layer_rules`.

### 2.2 Node kinds and ids

`symbol_id = <module>:<qualname>` as today. `module` is a dbt-style unique id, so it is globally unique and familiar.

| Kind | module | qualname | Example id |
|---|---|---|---|
| `model` / `seed` / `snapshot` | `model.<project>.<name>` | `''` | `model.dbt_warehouse.fact_subscription_ledger_revenue:` |
| `source` | `source.<project>.<src>.<table>` | `''` | `source.dbt_warehouse.stripe.charges:` |
| `cte` | owning relation | `@<cte>` | `model.dbt_warehouse.fact_x:@filtered` |
| `column` | owning relation | `<col>` or `@<cte>.<col>` | `model.dbt_warehouse.fact_x:revenue_usd` |
| `semantic_view` | `semantic_view.<name>` | `''` | `semantic_view.sv_finance_ir:` |
| `logical_table` | view | `<alias>` | `semantic_view.sv_finance_ir:ir` |
| `fact` / `dimension` / `measure` | view | `<alias>.<name>` | `semantic_view.sv_finance_ir:ir.nrr` |
| `verified_query` | view | `vq/<slug>` | `semantic_view.sv_finance_ir:vq/may_2026_standalone_nrr` |
| `exposure` | `exposure.<project>.<name>` | `''` | `exposure.dbt_warehouse.finance_analyst_agent:` |
| `data_test` | `test.<project>.<name>` | `''` | |

Unquoted identifiers are lowercased in ids; the original case goes in `signature`. Quoted identifiers keep their quotes. `DEFINES` edges still derive from `qualname.rpartition(".")`, so `@cte.col` parents to `@cte` and `col` parents to the relation.

Field use: `body` holds compiled SQL for a relation, the defining expression for a column or measure, the SQL for a verified query. `signature` is a one-liner (`revenue_usd NUMBER := gross_booking_fee_usd * fx_rate`). `cx` is joins + CTEs + set-op branches for a relation, 0 elsewhere.

### 2.3 Edge kinds

Direction convention is unchanged: **source depends on target** (consumer → dependency).

| Level | Kind | From → To |
|---|---|---|
| Relation | `REFS` | relation → model |
| | `SOURCES` | relation → source |
| | `BASE_TABLE` | logical_table → relation |
| | `RELATES_TO` | logical_table (FK side) → logical_table (PK side) |
| | `EXPOSES` | exposure → relation / semantic_view / measure |
| | `TESTS_DATA` | data_test → relation / column |
| | `VERIFIES_METRIC` | verified_query → measure / dimension / fact |
| Scope | `READS` | scope → relation / scope (FROM item) |
| | `JOINS_TO` | scope → relation / scope (joined item) |
| Column | `PROJECTS_COLUMN` | output column → input column (non-aggregate) |
| | `AGGREGATES_COLUMN` | output column → input column (through aggregate or window) |
| | `FILTERS_COLUMN` | scope → column used in a predicate |
| Structure | `DEFINES` | parent → child |

`RANK_KINDS = {REFS, SOURCES, BASE_TABLE, RELATES_TO, EXPOSES, VERIFIES_METRIC}`, restricted to non-column, non-CTE nodes.

### 2.4 Anchor grammar

```
anchor      := typed | symbol_id | path_anchor
typed       := prefix ":" name
prefix      := "metric" | "measure" | "dim" | "fact" | "view" | "model" | "table"
             | "source" | "col" | "cte" | "vq" | "exposure"
name        := part ("." part)*          -- matched right-to-left against id segments
path_anchor := file_path [":" line | ":" qualname]      -- unchanged from codegraph
```

Flags are sugar: `--metric X` ≡ `metric:X`, `--view X` ≡ `view:X`, `--table X` ≡ `table:X` (model, source, seed or snapshot).

A typed prefix is tried first. It can't collide with a module because modules always contain a dot (`model.proj.name`) and prefixes never do.

Resolution, stopping at the first step that yields candidates:

1. Exact `symbol_id`.
2. Kind-filtered exact match on the full dotted name, case-insensitive (`metric:sv_finance_ir.ir.nrr`).
3. Kind-filtered suffix match (`metric:sv_finance_ir.nrr`, `metric:nrr`, `col:fact_order_fulfillment_revenue.revenue_usd`).
4. `terms` exact match (synonyms), same kind filter.

Exactly one candidate resolves. More than one raises `AmbiguousAnchorError` listing up to 8 fully qualified candidates, exit 2. Zero raises `AnchorNotFoundError` with the existing nearest-anchor hints. `metric:revenue_usd` in your workload is ambiguous by construction (it exists in both the booking and NetSuite views), which is why `flow` takes `--from` and `--to`.

## 3. Ingestion

### 3.1 Shape

```
discover files ──► classify ──► front-end per kind ──► FileAnalysis (raw, file-local)
                                                              │  cached by blob_sha
                                                              ▼
                                               bind (global, every changed sync)
```

`FileAnalysis` gains `scopes`, `scope_sources`, `scope_cols`, `scope_preds`, `raw_attrs` alongside `symbols` and `edges`.

Discovery replaces `SUPPORTED_EXTENSIONS` with `.sql`, `.yml`, `.yaml`. Classification:

| File | Kind |
|---|---|
| `.sql` under a `model-paths` / `snapshot-paths` dir from `dbt_project.yml` | `dbt_sql` |
| `.sql` whose first statement matches `CREATE [OR REPLACE] SEMANTIC VIEW` | `semantic_ddl` |
| `.yml` with top-level `models`, `sources`, `exposures`, `seeds`, `semantic_models`, `metrics` | `dbt_yaml` |
| `.yaml`/`.yml` with top-level `tables` and each table has `base_table` | `semantic_yaml` |
| `macros/`, `tests/` singular, `analyses/`, anything else | not indexed in v1 |

### 3.2 dbt SQL: three modes per model

| Mode | When | Column-level facts |
|---|---|---|
| `compiled` | `target/manifest.json` exists, the node's `checksum.checksum` equals sha256 of the working-tree file, and `compiled_code` is present | Yes |
| `rendered` | Otherwise, and the file renders under the stub context | Yes |
| `opaque` | Rendering raises | No. Relation edges from a regex scan for `ref(...)` / `source(...)`; diagnostic `jinja_opaque` |

The per-node checksum test is what lets a stale manifest coexist with uncommitted edits: unchanged models use compiled SQL, edited ones fall to `rendered`. Verify the checksum semantics against the dbt version you run; I'm recalling that it is sha256 of the raw file contents, and line-ending handling may matter.

Stub context for `rendered` mode, using `jinja2.sandbox.SandboxedEnvironment` with `StrictUndefined`:

| Name | Behavior |
|---|---|
| `ref('a')`, `ref('pkg','a')` | Emits identifier `__ref__.a`; recorded as `ref_kind='ref'` |
| `source('s','t')` | Emits `__source__.s.t` |
| `config(...)` | Returns `''`; kwargs captured (`materialized`, `alias`, `schema`, `unique_key`, `tags`, `meta`) |
| `this` | The model's own relation |
| `var('x', default)` | Project `vars:` value, else the default, else raise |
| `is_incremental()` | `False`; diagnostic `incremental_branch_elided` (info) |
| `target.name` | `'static'` |
| Any macro call, `adapter.*`, `run_query`, `dbt_utils.*` | Undefined, raises, model becomes `opaque` |

Project macros are not loaded in v1. This is the main limit of raw mode. Sandboxed rendering does evaluate template expressions, which is a step past codegraph's "no indexed code is executed"; the alternative is regex substitution, which mishandles `{% for %}` and `{% set %}`. I recommend the sandbox.

### 3.3 SQL extractor (file-local)

Input is one SQL string plus the dialect. Use `sqlglot.parse_one(sql, dialect="snowflake")` and walk scopes with sqlglot's scope builder. Don't call `sqlglot.lineage.lineage()` per column: it repeats work per output column and needs the schema up front, which extract doesn't have. The exact scope API should be checked against the pinned version.

Per scope, in dependency order:

1. **Sources.** Each FROM/JOIN item → `scope_sources` row with alias, raw ref, join type. CTE and subquery references use `ref_kind='scope'`. `LATERAL FLATTEN`, UDTFs and `TABLE(...)` use `table_function`.
2. **Projections.** Each select item → `scope_cols`. `refs` lists every column reference as `[qualifier, name]`. `transform` is classified from the AST root: bare column = `passthrough` or `rename`; contains an aggregate = `aggregate`; contains a window = `window`; root `CASE`/`IFF`/`COALESCE` = `conditional`; no column refs = `literal`; else `expression`.
3. **Predicates.** WHERE, HAVING, QUALIFY and each JOIN ON are split on top-level `AND`; one `scope_preds` row per conjunct. OR-trees stay whole.
4. **Shape.** `group_keys`, `distinct_`, `set_op`, `has_limit`. Each UNION branch is its own scope with `kind='union_branch'`.
5. **Symbols.** One `cte` symbol per CTE. One `column` symbol per explicit output column of the root scope and of each CTE (`origin='extract'`). Star items create no symbols here.

`expr_norm` and `conjunct_norm` are computed once here: lowercase unquoted identifiers, replace table qualifiers with the source ordinal (`$2.booking_status`), sort operands of commutative operators, uppercase functions, then render with fixed sqlglot generator settings. Qualifier replacement makes norms alias-independent, so renaming an alias isn't drift.

Scopes that hit unsupported constructs set `scopes.opaque` and emit a diagnostic: recursive CTEs, `PIVOT` with dynamic columns, `IDENTIFIER(...)`, `MATCH_RECOGNIZE`, table functions as the only source.

### 3.4 Semantic view DDL

I don't expect sqlglot to parse `CREATE SEMANTIC VIEW` into a typed AST. Plan for a small clause parser:

1. Tokenize with sqlglot's Snowflake tokenizer (handles strings, comments, quoted identifiers).
2. Split top-level clauses by keyword at paren depth 0: `TABLES`, `RELATIONSHIPS`, `FACTS`, `DIMENSIONS`, `METRICS`, `COMMENT`, and the AI clauses.
3. Split each clause body on commas at depth 1.
4. Parse each item head (`alias.name AS`), then hand the expression text to `sqlglot.parse_one`.

Mapping: `TABLES` → `logical_table` symbols, `BASE_TABLE` raw edge, `PRIMARY KEY` → `grain` raw attr with `grain_source=declared_pk`. `RELATIONSHIPS` → `RELATES_TO`. `FACTS`/`DIMENSIONS`/`METRICS` → symbols with one `scope_cols` row each. `WITH SYNONYMS` and `COMMENT` → raw attrs. Verified queries in the DDL, if present, → `verified_query` symbols with their SQL extracted as a `vq` scope.

The grammar has been extended several times (derived metrics, non-additive dimensions, verified queries in DDL). Check current Snowflake docs before writing the parser; treat my clause list as a starting point.

### 3.5 Cortex Analyst YAML

Load with `yaml.compose` and walk the node tree. That gives line numbers from node marks and constructs no Python objects.

| YAML | Node / fact |
|---|---|
| `tables[].name`, `base_table`, `primary_key.columns` | `logical_table`, `BASE_TABLE`, `grain` |
| `dimensions[]`, `time_dimensions[]` | `dimension` (`expr`, `data_type`, `synonyms`, `sample_values`) |
| `facts[]` / legacy `measures[]` | `fact`; with `default_aggregation` also a `measure` |
| `metrics[]` (table or model level) | `measure` |
| `filters[]` | named predicate attached to the logical table |
| `relationships[]` | `RELATES_TO` with `relationship_type`, `join_type` |
| `verified_queries[]` | `verified_query` (`question`, `sql`, `verified_at`) |
| `custom_instructions`, per-item `description` | `invariant` (`declared:`) on the view or item |

Field names are from memory; confirm against the current spec.

### 3.6 dbt YAML

Also via `yaml.compose`. Everything is emitted as `raw_attrs` addressed by raw name, plus symbols for nodes that exist only in YAML.

- `models[].columns[]`: `data_type`, `description`, `meta.*`, `tags`. `data_tests`/`tests`: `unique` and `not_null` on a column, `dbt_utils.unique_combination_of_columns` on a model → `data_test` symbols, `TESTS_DATA` edges, and `grain` candidates.
- `sources[].tables[]` → `source` symbols; declared `columns` → `column` symbols. A source with no declared columns is an open relation (`open_columns=1`).
- `exposures[]` → `exposure` symbols; `depends_on` → `EXPOSES`.
- Tool-owned convention, since dbt has no link from an exposure to a semantic view: `meta.datagraph.consumes: ["view:SV_LEDGER_REVENUE", "metric:..."]` on an exposure. That is how `FINANCE_ANALYST_AGENT` and liveboards attach to semantic views.
- MetricFlow `semantic_models` / `metrics`: same node kinds; defer to after v1.

### 3.7 Bind (global)

Runs inside the sync transaction whenever any file changed or was removed. Deletes `edges`, `diagnostics`, `node_attrs`, `terms`, and `symbols WHERE origin='bind'`, then:

1. **Relation names.** Build lookup tables: model name per project, `(source, table)`, physical name from manifest `relation_name`, semantic view name. In `rendered` mode the physical database and schema are unknown, so `BASE_TABLE` matches on table identifier alone and requires a unique match.
2. **Bind sources.** Resolve each `scope_sources.ref`, write `bound_id`, emit `READS`/`JOINS_TO` and the relation-level `REFS`/`SOURCES`. Unresolved → `unresolved_relation`.
3. **Order.** Topologically sort relations by `REFS`. Members of a cycle are marked opaque at column level.
4. **Bind columns**, per relation in topo order, per scope in `ordinal` order:
   - Output columns = explicit items plus star expansion from the bound source's outputs, applying `EXCLUDE`/`RENAME`/`REPLACE`. If the source is open, emit `star_unresolved` and mark this scope open.
   - For each ref `[q, c]`: with a qualifier, look in that source. Without one, the unique source whose outputs contain `c`. Then outer scopes for correlated subqueries. Then earlier select aliases in the same SELECT (Snowflake lateral alias; verify precedence).
   - Outcomes: one match → edge. Several → `ambiguous_column`, no edge. None with all sources closed → `unbound_column`. None with exactly one open source → attribute to that source's relation node with `column_via_open_star` (info).
   - Insert star-derived column symbols with `origin='bind'`. Emit `PROJECTS_COLUMN` / `AGGREGATES_COLUMN` / `FILTERS_COLUMN`.
5. **Semantic layer.** Fact and dimension refs bind to the base relation's columns. Measure refs bind to facts, dimensions and other measures in the same view. Verified-query scopes bind against the view's logical tables or physical relations; a bound reference emits `VERIFIES_METRIC`, an unbound one emits `broken_verified_query`.
6. **Attributes.** Resolve `raw_attrs.target_ref` into `node_attrs`. Then derive:
   - **Grain**, first that applies: declared PK → unique test or unique-combination test → root scope `group_keys` → `SELECT DISTINCT` column list → `unknown`.
   - **Additivity** from the formula AST: `SUM`/`COUNT` = `additive`; `MIN`/`MAX` = `semi_additive`; division between aggregates, `AVG`, `COUNT(DISTINCT)`, percentiles, window results, or any reference to a non-additive input = `non_additive`.
   - **Derived invariants**, fixed templates keyed by rule: `ratio_of_aggregates`, `distinct_count`, `average`. Stored as `derived:<rule>:<text>` so they're never confused with declared ones.
   - **PII taint**, forward in topo order: passthrough, rename, expression and conditional keep it; hash functions downgrade to `pseudonymized`; `COUNT`/`COUNT_DISTINCT` clear it. Seeds come from `meta.pii`, tags, and a configurable name regex.
   - **Fingerprints** (§6.2).
7. **Terms and skeletons.** Fill `terms` from names and synonyms. Rewrite `files.skeleton` for relation and view files (one-liners with layer, grain, column count, direct upstream and consumer counts).

### 3.8 Freshness and engine identity

`engine_sha` covers the extractor sources, Python minor version, and the versions of `sqlglot`, `PyYAML`, `jinja2`, plus the dialect and static profile. A sqlglot upgrade re-extracts everything.

`assert_fresh` keeps the existing rule: hash every indexed file, compare (`store.py:581`). `dbt_project.yml` is treated like `tsconfig.json`: its sha is recorded and a change forces a full re-extract.

The manifest regenerates on every dbt invocation, so it is handled differently. At sync, record its `(size, mtime_ns)` and sha256, and for each compiled node the sha256 of `compiled_code`. At query time, if the stat pair is unchanged the manifest is fresh; if changed, hash it, and a different sha raises `StaleSnapshotError`. Re-sync then compares per-node compiled shas so only nodes whose compiled SQL changed are re-extracted. The stat shortcut is a deliberate departure from always-hash, to avoid hashing a large manifest on every query.

`sync --revision` usually has no manifest because `target/` is gitignored, so it runs in `rendered` mode. That is what makes D7's mode guard necessary.

### 3.9 Diagnostic codes

`unresolved_relation`, `unbound_column`, `ambiguous_column`, `star_unresolved`, `column_via_open_star`, `jinja_opaque`, `incremental_branch_elided`, `manifest_stale_node`, `scope_opaque:<construct>`, `table_function_boundary`, `broken_verified_query`, `base_table_unmatched`, `base_table_ambiguous`, `ref_cycle`.

`unbound_column` is the closest thing this domain has to a compile error. Surface it in `sync` output as a count, as `unresolved_references` is today.

## 4. slice, map, route

### 4.1 Slice content

For a measure anchor, sections and what goes in them:

| Section | Content | Required |
|---|---|---|
| `target_measure` | name, view, logical table, formula, grain and its provenance, additivity, declared invariants, input columns | Yes |
| `relationships` | join paths from the measure's table to tables that own emitted dimensions; on-columns, cardinality, provenance | No |
| `dimensions` | dimensions on the measure's table and tables reachable through many-to-one relationships | No |
| `row_filters` | every predicate conjunct on the measure's backward lineage cone, with relation, clause, file and line | No |
| `upstream_dependencies` | relations on the cone with layer, grain, depth | No |
| `verified_queries` | queries with a `VERIFIES_METRIC` edge to the target, with bind status | No |
| `diagnostics` | boundaries inside the cone | When non-empty |

`relationships` and `row_filters` aren't in the brief. I added them because the brief's own failure modes are join-path hallucination and omitted canonical filters, and neither is addressed without them.

A model, column or view anchor produces the same envelope with `target_relation` (columns, grain, predicates) in place of `target_measure`, and adds `downstream_consumers`.

### 4.2 XML

```xml
<semantic_slice schema="datagraph-slice-v1" anchor="semantic_view.sv_finance_ir:ir.nrr"
                domain="investor_relations" tokens="431" complete="true">
  <target_measure name="nrr" view="SV_FINANCE_IR" table="ir"
                  grain="report_month, hierarchy" grain_source="declared_pk"
                  additivity="non_additive"
                  file="semantic_views/sv_finance_ir.sql" lines="41-43">
    <formula>SUM(p2_arr_usd) / NULLIF(SUM(p1_arr_usd), 0)</formula>
    <critical_invariant source="declared">Never sum Core Platform NRR + Add-On NRR for Consolidated; ratio of sums only.</critical_invariant>
    <critical_invariant source="derived" rule="ratio_of_aggregates">Recompute SUM(p2_arr_usd)/SUM(p1_arr_usd) at the query grain. Do not SUM or AVG this value.</critical_invariant>
    <inputs>
      <column name="p2_arr_usd" relation="base_nrr_cohorts" transform="passthrough"/>
      <column name="p1_arr_usd" relation="base_nrr_cohorts" transform="passthrough"/>
    </inputs>
  </target_measure>
  <relationships>
    <join from="ir" to="customer" on="dim_customer_id" cardinality="many_to_one" source="declared"/>
  </relationships>
  <dimensions>
    <dimension name="report_month" table="ir" type="DATE" expr="month_end_date" in_grain="true"/>
    <dimension name="hierarchy" table="ir" type="VARCHAR" expr="business_unit_hierarchy" in_grain="true"/>
  </dimensions>
  <row_filters>
    <filter relation="base_nrr_cohorts" clause="WHERE" file="models/marts/base_nrr_cohorts.sql" line="88">is_churn_excluded = FALSE</filter>
  </row_filters>
  <upstream_dependencies>
    <relation kind="model" name="base_nrr_cohorts" layer="mart" depth="1"
              grain="dim_customer_id, month_end_date" grain_source="unique_test"/>
  </upstream_dependencies>
  <verified_queries>
    <query name="may_2026_standalone_nrr" question="May 2026 Consolidated NRR"
           verified_at="2026-06-02" status="bound">SELECT SUM(p2_arr_usd) / NULLIF(SUM(p1_arr_usd), 0) AS standalone_nrr FROM SV_FINANCE_IR WHERE month_end_date = '2026-05-31' AND hierarchy = 'Standalone';</query>
  </verified_queries>
  <omitted dimensions="12" upstream_dependencies="3" verified_queries="2"
           retrieve="datagraph-slicer slice metric:sv_finance_ir.ir.nrr --db /tmp/warehouse.sqlite --snapshot --max-tokens 2100"/>
</semantic_slice>
```

Rules: element text is XML-escaped. Empty sections are not emitted. `omitted` appears only when a count is non-zero. `tokens` is the fixed-point estimate of the whole printed document. The row filter shown is illustrative; the brief doesn't name one for this model.

### 4.3 JSON and Markdown

JSON keeps the existing envelope so `_with_output_tokens` and the final budget check (`cli.py:963`) work unchanged:

```json
{"schema":"datagraph-slice-v1","tokens":431,"complete":true,
 "anchor":"semantic_view.sv_finance_ir:ir.nrr","domain":"investor_relations",
 "sections":{
   "target_measure":[{"symbol":"…:ir.nrr","name":"nrr","view":"SV_FINANCE_IR","table":"ir",
      "formula":"SUM(p2_arr_usd) / NULLIF(SUM(p1_arr_usd), 0)",
      "grain":["report_month","hierarchy"],"grain_source":"declared_pk",
      "additivity":"non_additive",
      "invariants":[{"source":"declared","text":"…"},{"source":"derived","rule":"ratio_of_aggregates","text":"…"}],
      "inputs":[{"name":"p2_arr_usd","relation":"base_nrr_cohorts","transform":"passthrough"}],
      "file":"semantic_views/sv_finance_ir.sql","lines":[41,43]}],
   "relationships":[{"from":"ir","to":"customer","on":["dim_customer_id"],"cardinality":"many_to_one","source":"declared"}],
   "dimensions":[{"name":"report_month","table":"ir","type":"DATE","expr":"month_end_date","in_grain":true}],
   "row_filters":[{"relation":"base_nrr_cohorts","clause":"WHERE","expr":"is_churn_excluded = FALSE","file":"…","line":88}],
   "upstream_dependencies":[{"kind":"model","name":"base_nrr_cohorts","layer":"mart","depth":1,"grain":["dim_customer_id","month_end_date"],"grain_source":"unique_test"}],
   "verified_queries":[{"name":"…","question":"…","verified_at":"2026-06-02","status":"bound","sql":"…"}]},
 "diagnostics":[],
 "omitted":{"dimensions":12,"upstream_dependencies":3,"verified_queries":2},
 "retrieve_details":"datagraph-slicer slice … --max-tokens 2100"}
```

Markdown: `# Semantic slice: nrr (SV_FINANCE_IR)`, an `Estimated context tokens: N` line, then one `##` per section in the same order. Formula and verified-query SQL go in ```` ```sql ```` fences. Dimensions, relationships, filters and upstream relations are one bullet each. Invariants are a bullet list directly under the formula, each prefixed `declared:` or `derived:`.

### 4.4 Token estimate and truncation

Estimate: unchanged `rendered_tokens(text)` = `(len(text)+1)//4 + 1`, evaluated on the actual rendered output for the chosen format through `render_estimator`.

One unknown: chars/4 probably underestimates SQL and snake_case identifiers. Measure against a real tokenizer on the fixture. If the error exceeds about 10%, change the divisor for this package.

Algorithm:

```
required = target_measure core (name, formula, grain, additivity, declared invariants, inputs)
if cost(required) > B: raise RequiredAnchorOverflow(needed = cost(required))

for item in candidates in priority order:
    for form in item.forms:              # [full, compact] or [full]
        if cost(selected + form) <= B: select(form); break
    else:
        omitted[item.section] += 1       # skip and keep going; later smaller items may fit

assert rendered_tokens(output) <= B
```

Priority order, each tier sorted by the key shown and then by `symbol_id`:

| Tier | Items | Sort key |
|---|---|---|
| 1 | Derived invariants | rule name |
| 2 | In-grain dimensions (compact) and the relationships they need | grain position |
| 3 | Row filters | lineage depth, relation, line |
| 4 | Best verified query | covers target, in-slice dimensions referenced (desc), `verified_at` (desc) |
| 5 | Upstream relations at depth 1 | personalized rank (desc) |
| 6 | Other dimensions on the measure's table (compact) | verified-query usage (desc), name |
| 7 | Upstream relations at depth ≥ 2 | depth, rank (desc) |
| 8 | Remaining verified queries | same as tier 4 |
| 9 | Dimensions through relationships (compact) and their joins | hop count, name |
| 10 | Compact → full upgrades for dimensions | same order as emitted |

Forms: a dimension's compact form is `name, table, type, expr, in_grain`; full adds `synonyms`, `description`, `sample_values`. Row filters, relationships, formulas and verified queries have one form.

Determinism: every sort ends in `symbol_id`; no timestamps or latencies in slice output; `retrieve_details` uses the fixed-point budget computation that `query_call_impact` already has (`slicer.py:447-467`).

Multi-anchor slices emit one `target_measure` per anchor, all required, and dedupe shared dimensions, filters and upstream relations.

### 4.5 map

`build_repo_map` and `build_repo_outline` work as they are once skeletons and ranks are right. Two changes:

- **Rank graph.** Nodes are relations, semantic views, logical tables, measures, verified queries and exposures. Edges are `RANK_KINDS`.
- **Unseeded personalization.** On a DAG with consumer → dependency edges, mass drains to raw sources, which is the wrong orientation for a map. Replace the namespace weighting (`pagerank.py:27`) with a layer prior: semantic view and measure 4, mart 4, intermediate 2, staging 1, source 0.5, normalized. Layer comes from `node_attrs.layer`, derived from the path segment or dbt `fqn`.

Seeded rank (`map --seed`, and slice ordering) keeps uniform personalization on the seeds. There the direction is right: it ranks what the seed depends on.

Skeleton examples:

```
model fact_subscription_ledger_revenue [mart, table] grain(ledger_entry_id) cols=42 ← 3 upstream → 2 semantic views, 15 exposures
semantic_view SV_FINANCE_IR tables=3 metrics: nrr, grr, arr_usd, logo_churn … (+9)
```

### 4.6 route

Output keeps the `route_prompt` shape (`router.py:556`) under `"schema":"datagraph-route-v1"`, adding `candidates`, `recommended_max_tokens` and `recommended_command`.

Signal extraction, all from `terms` and no parsing:

1. Explicit anchors in the prompt (`metric:…`, backticked names, `SV_*` identifiers).
2. N-gram lookup (1 to 4 words, lowercased) against `terms`. Declared synonyms give this a precision that keyword matching on code never had.
3. Intent words: reconcile (`vs`, `differs`, `variance`, `reconcile`, `why is … lower|higher`), impact (`what breaks`, `downstream`, `who uses`), breadth (`all metrics`, `every`, `across`).

Axes, each in [0, 1]:

| Axis | Inputs |
|---|---|
| `D_loc` | candidate count per resolved term, fallback flag |
| `D_coupling` | upstream relations in the cone (log, cap 64), joins in the cone (log, cap 32) |
| `D_width` | full-slice token cost (linear 400 to 6000), dimensions on the target view |
| `D_spec` | breadth and constraint word counts |

Workflow modes:

| Mode | When | Recommended command |
|---|---|---|
| `direct_read` | Project under about 3 relations and one semantic view | none |
| `metric_slice` | One measure resolved | `slice metric:… --max-tokens N` |
| `multi_metric_slice` | Several measures, same view or joinable | `slice` with all anchors |
| `reconcile_flow` | Reconcile intent and two endpoint relations resolved | `flow --metric … --from … --to …` |
| `impact_query` | Impact intent and a relation or column resolved | `impact …` |
| `view_fallback` | Nothing resolved | top 3 candidate views by term overlap |

`recommended_max_tokens` is the summed `token_est` of tiers 1 to 5 for the resolved anchors plus a fixed envelope allowance, rounded up to the next 100. Ambiguous terms are returned in `candidates`; route never picks one.

The 25 ms figure covers `route_prompt` only, as today. It excludes process start and `assert_fresh`. D3 exists to keep it reachable.

## 5. flow

### 5.1 Graphs

- **Column graph.** Nodes are column, fact, dimension and measure symbols. Edges are `PROJECTS_COLUMN` and `AGGREGATES_COLUMN`, labeled with the target's `transform`.
- **Row effects.** Each scope carries its predicate conjuncts, joined sources with type and ON conjuncts, `group_keys`, `distinct_`, `set_op`, `has_limit`. A row effect applies to every output column of its scope. This is the analog of `CONTROL_DEP`; `--data-only` omits it.

### 5.2 Single anchor

`flow <anchor> [--direction backward|forward] [--data-only] [--max-depth N]`

1. Resolve to one column or measure (D4).
2. BFS over column edges in the chosen direction, as `_flow_reachable` does.
3. Collect the defining scope of every visited column, plus scopes on the path between relations (a CTE whose column was traversed).
4. Attach each collected scope's row effects.
5. Forward only: a column used in a predicate influences the row set of that scope. Report that as a row-level effect on the scope's relation; don't fan it out to every output column.
6. Record boundaries: opaque scopes, open stars, table functions, unresolved relations. Any boundary sets `complete=false`.

Output `datagraph-flow-v1`: `nodes` (id, relation, scope, name, expr, transform, depth), `edges` (source, target, kind `DATA_DEP|ROW_DEP`, label), `row_effects` (scope, kind, expr, join_type, line, file), `boundaries`, `limitations`, `complete`, `tokens`. Over budget raises `FlowBudgetExceeded` with the needed size, as today; `--compact` gives the columnar form.

### 5.3 Pair mode

`flow --metric <m> --from <A> --to <B>`

**Endpoints.** `A` and `B` resolve as relation anchors. Bare words go through `terms` and must be unique, so `--to netsuite` errors with candidates if both `SV_ERP_GL` and `stg_netsuite_*` exist. `<m>` resolves by name or synonym inside each endpoint, giving columns `EA` and `EB`.

**Cones.** `CA` and `CB` are the backward column cones of `EA` and `EB`, with `SA` and `SB` their scope sets.

**Case selection.**

| Case | Condition | Report |
|---|---|---|
| `lineal` | `EB ∈ CA` or `EA ∈ CB` | Every transform and row effect on the paths between the two endpoints, in order |
| `forked` | `CA ∩ CB` non-empty, neither endpoint in the other's cone | Meet frontier `M` = shared columns with no shared consumer. Branch A = `CA − CB`, branch B = `CB − CA`. Diff the branches |
| `disjoint` | `CA ∩ CB` empty | `no_shared_lineage`: both source sets and both full chains side by side, diffed by name only |

**Diff.** Compare, per side:

- **Predicates.** Sets of `conjunct_norm`. In `forked`, column references are first rewritten to their nearest node in `M` where one exists, so `b.booking_status` and `status` compare equal when both trace to the same shared column. Output `only_in_from`, `only_in_to`, `common`, each tagged `match: lineage` or `match: name_only`. In `disjoint` everything is `name_only`.
- **Joins.** Keyed by bound right-hand relation. Report type differences (`INNER` on one side, `LEFT` on the other) and joins present on one side only.
- **Fan-out risk.** For each join, compare the right side's grain to the ON columns. Grain ⊆ ON columns → `none`. Grain known and not covered → `possible`. Grain unknown → `unknown`.
- **Transforms.** Per-step `expr_norm` on each branch. Flags a factor present on one side only, such as `* fx_rate`.
- **Aggregation.** Grain and aggregate function on each side. `non_additive_reaggregation` fires when an `AGGREGATES_COLUMN` edge's input is itself non-additive. That is the static detector for `SUM(nrr)`.

**Ranking.** Findings are ordered by fixed severity, then relation, then line: predicate on one side only → join type difference → fan-out `possible` → non-additive re-aggregation → transform difference → grain difference → fan-out `unknown` → boundaries.

**What it doesn't do.** It doesn't say which finding accounts for the variance, or how much. Each finding carries enough (relation, predicate text, file, line) to write the counting query by hand. Generating probe SQL automatically is worth considering later behind a flag; a wrong generated probe would be its own silent wrong number, so it isn't in v1.

**Partial results.** Boundaries are listed first in every format and set `complete=false`, exit 0. `--strict` turns any boundary into `UnsupportedFlowError`, exit 2, for CI.

For the brief's example I'd expect `disjoint`: bookings come from Stripe and card settlements, NetSuite from GL tables. The useful output is then the two predicate sets side by side (`booking_status != 'VOIDED' AND recognition_date IS NOT NULL` against `gl_account_type = 'REVENUE'`), marked `name_only`.

## 6. impact

Generalize `query_call_impact`:

- `--direction downstream|upstream|both` (default downstream).
- Relation anchor: walk `REFS`, `SOURCES`, `BASE_TABLE`, `EXPOSES`, `VERIFIES_METRIC`.
- Column anchor: walk column edges first, then lift to relation-level consumers. This is the precision win over dbt's model-level selectors: only consumers that read the column appear.
- Results grouped with counts: upstream models, downstream models, semantic views, measures and dimensions, verified queries, agents, exposures by `type`.
- Depth, node and token bounds, witness edges, and `unknown_boundaries` (now `star_unresolved` and `jinja_opaque` inside the walk) work as they do today.

Liveboards and agents appear only if they're declared as exposures. A ThoughtSpot liveboard nobody declared is invisible to this tool. The "14 liveboards" in the brief depends entirely on `exposures.yml` being kept current.

## 7. delta

### 7.1 Preconditions

- `engine_sha` must match between base and head, else `EngineMismatchError` (exit 2).
- Nodes are matched by `symbol_id`. A rename is a removal plus an addition; no rename detection in v1.
- A node whose file `ingest_mode` differs between base and head is listed under `mode_mismatch` and excluded from every rule.

### 7.2 Fingerprints

Computed in bind, in topo order, stored in `node_attrs`:

```
local_hash(col)   = H(transform, agg, expr_norm)
fp_data(col)      = H(local_hash(col), [fp_data(src) for src in refs, in ref order])
fp_data(leaf)     = H('source', symbol_id, data_type)

local_hash(scope) = H(sorted(conjunct_norm by clause),
                      sorted((join_type, bound_id, sorted(on conjuncts))),
                      group_keys, distinct_, set_op, has_limit)
fp_rows(scope)    = H(local_hash(scope), sorted(fp_rows(s) for s in bound sources))

fp(measure)       = H(formula_norm, [fp_data(input)], fp_rows(base scopes))
```

Because norms are alias-independent and hashes are structural, renaming a CTE or alias doesn't change a fingerprint. When `fp` differs between base and head, the change origin is found by descending into children whose `fp` differs until reaching nodes whose `local_hash` differs.

### 7.3 Rules

| Category | Fires when | Sub-kinds | Default severity |
|---|---|---|---|
| `metric_drift` | Measure in both; `formula_norm` differs, or equal with `fp` different | `numerator_changed`, `denominator_changed`, `aggregation_changed`, `null_guard_removed` (`NULLIF`/`DIV0`/`ZEROIFNULL` wrapper gone from a divisor), `additivity_changed`, `upstream_drift` (formula identical, lineage fingerprint changed; reports origin nodes) | review; `null_guard_removed` breaking |
| `grain_changes` | Relation or logical table in both; `grain` or `grain_source` differs; or a unique test on a grain column was removed | `grain_key_changed`, `grain_provenance_weakened`, `unique_test_removed` | review |
| `dropped_filters` | Scope in both; a `conjunct_norm` in base is absent in head | `filter_dropped`, `filter_added` (info), `join_widened` (INNER → LEFT/FULL), `join_narrowed`, `join_removed` | review |
| `missing_required_filter` | Head-only check against config: a relation reading a configured relation lacks a required conjunct anywhere on the path | | breaking |
| `pii_exposures` | A column tainted `pii` with no `masking_policy` is reachable in an exposed layer (mart, semantic view, exposure) in head and wasn't in base | `new_exposure`, `mask_removed` | breaking |
| `new_cycles` | Tarjan over relation `REFS` and over measure-to-measure references; cycles in head minus base | | breaking |
| `boundary_violations` | Head `REFS`/`SOURCES` edge from a layer to a forbidden layer | default rule: staging → mart or intermediate | breaking |
| `breaking_changes` | Diagnostics in head minus base with code `unbound_column`, `unresolved_relation` or `broken_verified_query`; or a removed column that had consumers in base | `column_removed_with_consumers`, `verified_query_broken` | breaking |
| `untested_modified_models` | Relation with changed `fp_data` or `fp_rows` and: no `TESTS_DATA` edge at all, or grain columns without both `unique` and `not_null`, or changed columns with no test | `no_tests`, `grain_untested`, `changed_column_untested` | info |
| `unverified_modified_measures` | Measure with changed `fp` and no bound verified query; or all its verified queries have `verified_at` earlier than the change can be shown to be | `no_verified_query`, `verified_query_stale` | review |

Rule mechanics worth stating:

- Formula sub-kinds come from comparing normalized ASTs: if the root is a division, compare left and right subtrees separately; else compare aggregate function names, then operands.
- `--forbid-ref SOURCE_LAYER TARGET_LAYER` is the direct port of `--forbid-import` (`delta.py:188`). Rules also load from `metadata.layer_rules`.
- Required filters and PII name patterns live in a `datagraph.yml` at the project root. Its sha goes into the engine digest inputs.
- Verified queries are this domain's tests. The `TESTS` reachability machinery maps onto `VERIFIES_METRIC` and `TESTS_DATA`, and the existing note that static reachability isn't execution applies unchanged.

### 7.4 Output and exit codes

```json
{"schema":"datagraph-delta-v1",
 "base":{"revision":"…","engine_sha":"…"},"head":{"revision":"…","engine_sha":"…"},
 "totals":{"metric_drift":1,"dropped_filters":2, "…":0},
 "max_severity":"breaking",
 "findings":{
   "metric_drift":[{"kind":"denominator_changed","severity":"review",
      "symbol":"semantic_view.sv_finance_ir:ir.nrr",
      "base":"SUM(p1_arr_usd)","head":"SUM(total_arr_usd)",
      "file":"semantic_views/sv_finance_ir.sql","line":42,
      "consumers":{"verified_queries":3,"exposures":2}}],
   "dropped_filters":[{"kind":"filter_dropped","severity":"review",
      "scope":"model.dbt_warehouse.fact_order_fulfillment_revenue:@recognized",
      "clause":"WHERE","conjunct":"booking_status != 'VOIDED'",
      "file":"…","base_line":31,"affects_measures":["…:revenue_usd"]}]},
 "mode_mismatch":[],
 "omitted":{"…":0},
 "note":"Static comparison only. No query was executed and no data was compared.",
 "serialized_tokens":0}
```

Summary-first projection, `--full`, `--anchor` and `--kind` filters, and the trim order all reuse `project_delta_v2`. Categories are admitted in the table's order above, breaking first.

Exit codes: 0 = ran, nothing at or above the gate. 1 = findings at or above `--fail-on {breaking|review|info}` (default: no gate, always 0). 2 = error, as today. Today's `delta` always returns 0 (`cli.py:975`), so the gate is new.

## 8. CLI

| Command | Changes from codegraph |
|---|---|
| `sync ROOT --db DB [--revision R] [--manifest PATH\|--no-manifest] [--dialect snowflake] [--skip-unparseable]` | Reports `compiled/rendered/opaque` counts and `unbound_column` count |
| `map --db DB [--seed A] [--outline] [--max-tokens N]` | Seeds accept typed anchors |
| `slice ANCHOR… \| --metric M \| --view V \| --table T` | Sections per §4; `--include-sample-values` off by default |
| `flow ANCHOR [--direction] [--data-only]` · `flow --metric M --from A --to B [--strict]` | §5 |
| `impact ANCHOR \| --table T [--direction] [--max-depth] [--max-nodes]` | §6 |
| `delta --base-db --head-db [--forbid-ref S T] [--fail-on LEVEL] [--full] [--anchor] [--kind]` | §7 |
| `route --db DB --prompt P` | §4.6 |

`--format json|markdown|xml`, `--snapshot` and `--max-tokens` behave as they do now.

## 9. Build order and acceptance

Each phase lands on its own branch with the check named. Every guard gets a mutation test: remove the guard and confirm a test fails.

| Phase | Scope | Acceptance |
|---|---|---|
| 0 | Strip language extractors; `schema.py` constants; new tables; `engine_sha` inputs | Budget, PageRank and delta-projection tests pass against a hand-built synthetic graph |
| 1 | dbt YAML + `rendered`-mode SQL at relation level; `sync`, `map`, relation-level `impact` | Fixture: `impact --table fact_subscription_ledger_revenue` returns the 3 staging models, 2 semantic views (once phase 3 lands), declared exposures. Warm no-op sync re-parses 0 files |
| 2 | Scope tables + bind; column symbols; `slice` on model and column anchors | Editing one upstream model's column list changes a downstream star-derived column with only 1 file re-parsed. `unbound_column` fires on a deliberately misspelled column |
| 2.5 | `compiled` mode from manifest; stat/sha freshness | Same fixture indexed both ways yields identical edges for macro-free models |
| 3 | Semantic DDL, Cortex YAML, verified queries; `slice --metric`; `route` | `slice --metric nrr --max-tokens 800` output is byte-identical across 3 runs and under budget. `metric:revenue_usd` raises `AmbiguousAnchorError` with 2 candidates |
| 4 | `flow` single and pair | One fixture per case (`lineal`, `forked`, `disjoint`). The booking-vs-NetSuite pair reports the predicate difference and the join type difference |
| 5 | `delta` rules, `--fail-on` | One base/head fixture pair per rule and per sub-kind, plus one negative pair per rule (alias rename, CTE rename, whitespace) that must report nothing |

Measure before committing to numbers:

- Cold sync time on the fixture and on one real project of a few hundred models.
- Opaque-model rate in `rendered` mode on a real project. If it's above roughly 20%, manifest mode is mandatory for real use and raw mode is only for fixtures and edited files.
- Token estimate error against a real tokenizer.
- `route` latency including process start.

## 10. Open decisions and unknowns

Decisions I'd like from you:

1. **Sandboxed Jinja rendering vs regex substitution for raw mode** (§3.2). I recommend the sandbox.
2. **Fork and strip vs shared core** (D9). I recommend fork and strip now.
3. **Default `--fail-on`.** I recommend no gate by default and `--fail-on breaking` in the CI recipe.
4. **Exposure-to-semantic-view convention** (`meta.datagraph.consumes`). It's tool-owned; if you already have a convention in `exposures.yml`, use that.

Unknowns I couldn't resolve by reading:

- Whether the pinned sqlglot parses any of `CREATE SEMANTIC VIEW`. I assumed it doesn't.
- The current Snowflake semantic view grammar and Cortex YAML field names. Both are from memory.
- dbt manifest checksum semantics across versions.
- Snowflake's precedence between a source column and a lateral select alias of the same name.
- What `ast_extractor.py` exports that `store.py` and `slicer.py` still need after the strip (`valid_path`, `is_test_path`, `CodeGraphError` at least). I didn't read it.
