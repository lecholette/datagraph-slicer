# Codex Astra Architectural Plan: Operationalizing 2024–2026 arXiv Advances in `datagraph-slicer`

**Baseline:** `1eebafc93065d35db100a028918acad58c2cbf36` (the clean checkout inspected).

**Audit date:** November 10, 2026, America/Los_Angeles.

**Deliverable:** implementation specification and research execution plan; no production implementation or paid model experiment is included. File/line references below refer to this baseline, not the older revision reviewed by the overview document. “MUST” denotes an acceptance requirement; benchmark improvements described as targets are not measured results.

The architecture should remain an offline Python/SQLGlot/SQLite toolkit. Its next investment is trustworthy relation binding and an independent execution oracle, followed by graph induction and grain-aware compilation. Reuse `DataNode`, `DataEdge`, `Diagnostic`, `DataGraphStore`, SQLGlot, and the existing CLI. Do not add a graph service, vector database, orchestration framework, or mandatory SMT dependency.

## 1. P0 Hardening Audit (Commit `1eebafc`)

### 1.1 Verification and verdict

The commit repairs the **literal regression examples** for all 15 probes in the [overview appendix](codex_astra_overview_strategic_next_steps.md). It does **not** close all 15 underlying bug classes. Several stronger variants still return false success, and probe 12's direction fix changes presentation order rather than graph traversal semantics.

Executed against the pinned checkout:

```text
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider
24 passed in 1.19s

PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m benchmarks.run_migration_suite_bench --verify-harness
6/6 gold submissions accepted; 6/6 supplied mutations rejected; exit 0
```

Environment: Python 3.14.0, SQLGlot 30.30.0, DuckDB 2.0.0, PyYAML 6.0.3, pytest 9.2.0. The external ACME DDL path is absent; harness verification used the embedded fallback. Separate temporary-workspace probes below were run without changing repository implementation or fixtures. An initial diagnostic script iterated a node dictionary incorrectly; it was corrected to iterate `.values()` before recording results. There were no failing repository tests. Document verification also executed the constrained section 3.2 fixture, both join variants, duplicate-count query, section 5.3 multi-fact lowering and section 3.3 EXCEPT ALL comparator with duplicate/NULL controls; all expected results matched. All 86 local file/line references resolved.

### 1.2 Fifteen-probe traceability matrix

“Regression covered” means the checked-in test passed. “Reproduced residual” means an additional local probe demonstrated the limitation. “Inspection” identifies an unexecuted edge case from the code.

| # | Original probe and change in `1eebafc` | Regression evidence | Remaining boundary / required acceptance test |
|---|---|---|---|
| 1 | Same-leaf DDL relations: count repeated leaf names and qualify IDs when a collision occurs **inside one DDL string**. [ingestor.py:1063](../datagraph_slicer/ingestor.py#L1063), [ingestor.py:1197](../datagraph_slicer/ingestor.py#L1197). | [test:608](../tests/test_datagraph_slicer.py#L608) preserves both relations and independent columns in one file. | **Reproduced:** put the two definitions in separate files; only `model:ORDERS`, qualified as `DB_B.S.ORDERS`, survives. Identity must never depend on file packing or the current collision population. Validator still selects first leaf-name match and can fall back to all file columns: [validator.py:169](../datagraph_slicer/validator.py#L169), [validator.py:185](../datagraph_slicer/validator.py#L185). |
| 2 | Qualified projection references carry a table qualifier; global binding attempts that qualifier before a leaf fallback. [ingestor.py:333](../datagraph_slicer/ingestor.py#L333), [ingestor.py:1733](../datagraph_slicer/ingestor.py#L1733). | Same [test:608](../tests/test_datagraph_slicer.py#L608) binds `b.amount` to `col:b.amount`. | **Reproduced:** `SELECT b.amount FROM a AS b WHERE EXISTS (SELECT 1 FROM c AS b)` records `c.amount`. Recursive `find_all(Table)` contaminates the outer alias map. Unqualified references still choose the first upstream match at [ingestor.py:1750](../datagraph_slicer/ingestor.py#L1750). Workstream E must remove both behaviors. |
| 3 | Measure metadata now retains `alias_map`; delta compares relation-bound metric expressions and emits `source_table_changed`. [ingestor.py:975](../datagraph_slicer/ingestor.py#L975), [delta.py:93](../datagraph_slicer/delta.py#L93), [delta.py:162](../datagraph_slicer/delta.py#L162). | [test:641](../tests/test_datagraph_slicer.py#L641); existing alias-rename control at [test:341](../tests/test_datagraph_slicer.py#L341). | **Inspection:** semantic aliases still retain leaf `table` separately from `qualified_table`, and normalization erases unknown qualifiers: [ingestor.py:782](../datagraph_slicer/ingestor.py#L782), [ingestor.py:233](../datagraph_slicer/ingestor.py#L233). Add same-leaf database swaps and self-join role swaps; unknown binding must produce incomplete analysis, not equivalence. |
| 4 | Delta traverses incoming `AGGREGATES_COLUMN` / `PROJECTS_COLUMN` edges and compares upstream normalized formulas. [delta.py:67](../datagraph_slicer/delta.py#L67), [delta.py:184](../datagraph_slicer/delta.py#L184). | [test:677](../tests/test_datagraph_slicer.py#L677) detects changing a mart amount by a factor of 100. | **Reproduced:** switch mart input from `ref('a')` to `ref('b')`, keeping `SELECT x.amount` and semantic `SUM(m.amount)` unchanged; every delta count is zero. The comparison uses only the intersection of upstream column IDs at [delta.py:187](../datagraph_slicer/delta.py#L187), and upstream normalization drops binding. Compare entire dependency signatures, including added/removed sources and row effects. |
| 5 | Freshness rescans supported files and detects additions as well as modifications/removals. [store.py:412](../datagraph_slicer/store.py#L412). | [test:691](../tests/test_datagraph_slicer.py#L691). | **Inspection:** a missing workspace root returns success at [store.py:410](../datagraph_slicer/store.py#L410). No parser/config fingerprint participates in the no-op condition at [store.py:216](../datagraph_slicer/store.py#L216). Test root disappearance, engine-version changes, and matching discovery rules for working-tree/git snapshots. |
| 6 | `read_snapshot` creates a read-only connection, starts a transaction, pins it with a read, and routes `rows()` to the active snapshot. [store.py:191](../datagraph_slicer/store.py#L191), [store.py:378](../datagraph_slicer/store.py#L378). | [test:705](../tests/test_datagraph_slicer.py#L705) observes one model throughout a concurrent sync, then two after exit. | **Inspection:** freshness runs before pinning; nested contexts create a newer independent snapshot; direct `.db` access bypasses routing. The connection stack is not a cross-thread abstraction. Define one-thread ownership, reuse the outer connection for nesting, pin before freshness, and test exception cleanup plus an independent writer connection. Filesystem consistency still requires an immutable input manifest, not SQLite alone. |
| 7 | Duplicate-key SafeLoader rejects duplicates; missing/empty `tables` is an error. [validator.py:58](../datagraph_slicer/validator.py#L58), [validator.py:466](../datagraph_slicer/validator.py#L466), [validator.py:482](../datagraph_slicer/validator.py#L482). | [test:756](../tests/test_datagraph_slicer.py#L756). | **Reproduced:** `base_table: 1` raises `AttributeError`; `dimensions: 1` raises `TypeError`. Nested shapes are unvalidated at [validator.py:495](../datagraph_slicer/validator.py#L495), [validator.py:530](../datagraph_slicer/validator.py#L530). Expression parse failures are swallowed at [validator.py:561](../datagraph_slicer/validator.py#L561). Malformed input MUST return structured invalid/unsupported results without aborting a run. |
| 8 | Comments no longer satisfy the specific predicate test; malformed relationship entries are retained and diagnosed. [ingestor.py:819](../datagraph_slicer/ingestor.py#L819), [validator.py:150](../datagraph_slicer/validator.py#L150), [validator.py:409](../datagraph_slicer/validator.py#L409). | [test:771](../tests/test_datagraph_slicer.py#L771). | **Reproduced:** an unused conditional FACT satisfies a required predicate while the metric counts unfiltered rows. The validator searches concatenated strings including raw SQL at [validator.py:412](../datagraph_slicer/validator.py#L412). `_strip_sql_comments` also corrupts `SELECT 'a--b' AS x` despite its docstring, [validator.py:36](../datagraph_slicer/validator.py#L36). Require token-safe parsing and metric-reachable, relation-bound predicate obligations. |
| 9 | M06 rejects missing tables and requires the first VQ text to contain `fact_retention_cohorts` and `sum(`. [run_migration_suite_bench.py:1011](../benchmarks/run_migration_suite_bench.py#L1011), [runner:1031](../benchmarks/run_migration_suite_bench.py#L1031). | [test:858](../tests/test_datagraph_slicer.py#L858). | **Reproduced:** retain gold YAML tables and replace its VQ with `SELECT CAST(0.96 AS DOUBLE) AS net_revenue_retention /* FACT_RETENTION_COHORTS SUM( */`; result is `passed=true`, no issues. Any-cell acceptance remains at [runner:1044](../benchmarks/run_migration_suite_bench.py#L1044). Workstream B must bind and execute every required output/query. |
| 10 | Exact requested metric lookup replaces first-measure fallback; target view leaf name is checked. [runner:901](../benchmarks/run_migration_suite_bench.py#L901), [runner:912](../benchmarks/run_migration_suite_bench.py#L912). | [test:876](../tests/test_datagraph_slicer.py#L876). | **Reproduced:** remove M01's `DIMENSIONS` block; grader still passes. Only one expected metric is modeled. View parser strips namespaces at [ingestor.py:756](../datagraph_slicer/ingestor.py#L756). Enforce full target identity, unique required symbols, all metrics and dimensions, and grouped result schema. |
| 11 | SQLGlot normalizes `!=` / `<>`; textual fallback also rewrites them. [validator.py:42](../datagraph_slicer/validator.py#L42). | [test:788](../tests/test_datagraph_slicer.py#L788); separate full M04 `!=` → `<>` run passed. | **Inspection:** lowercasing rendered SQL changes case-sensitive literals; stripping qualifiers conflates account and order predicates; regex splitting on `AND` breaks literals and `BETWEEN`, [validator.py:420](../datagraph_slicer/validator.py#L420). Normalize AST operators while preserving literal values, scope, clause phase, NULL semantics, and relation identity. |
| 12 | Flow includes model-level filters/joins; backward mode reverses `steps`; join-risk check collects columns qualified by the joined alias. [flow.py:277](../datagraph_slicer/flow.py#L277), [flow.py:442](../datagraph_slicer/flow.py#L442), [flow.py:115](../datagraph_slicer/flow.py#L115). | [test:806](../tests/test_datagraph_slicer.py#L806). | **Reproduced:** `o.tenant_id=a.tenant_id AND o.account_id>a.account_id`, and the two equalities joined with `OR`, both yield risk `none`. No equality/conjunction proof exists. Both directions still traverse upstream and downstream at [flow.py:164](../datagraph_slicer/flow.py#L164), [flow.py:182](../datagraph_slicer/flow.py#L182). Direction must select edges; it must not merely reverse output. |
| 13 | Masking now requires an AST function matching a name pattern or a nonempty policy string. [ingestor.py:155](../datagraph_slicer/ingestor.py#L155), [ingestor.py:161](../datagraph_slicer/ingestor.py#L161). | [test:724](../tests/test_datagraph_slicer.py#L724) retains taint for `customer_email || 'hash'`. | **Reproduced:** both `SHA2(customer_email,256) || customer_email` and `customer_email || SHA2(account_id,256)` return masked. Any matching subtree with any column suffices. Broad `mask_*` naming and arbitrary policy strings are not trusted sanitizers. Transfer evidence must cover each sensitive value path. |
| 14 | Scaffold checks whether parent already reaches child before adding each FK, omitting self/cycle-closing edges. [validator.py:690](../datagraph_slicer/validator.py#L690). | [test:801](../tests/test_datagraph_slicer.py#L801) asserts one edge remains for A ↔ B. | **Inspection:** omitted edges are silent, alternative roles are not identified, and “verified” edges are not fully validated against ordered catalog keys. Selection is order-dependent. Assert DAG plus required path coverage; report omitted edges and reject unsupported mandatory cycles instead of inventing directions. |
| 15 | Voided retention row moves from account 101 to account 103, whose parent dimension row was added. [runner:760](../benchmarks/run_migration_suite_bench.py#L760), [runner:838](../benchmarks/run_migration_suite_bench.py#L838). | [test:851](../tests/test_datagraph_slicer.py#L851) confirms retention PK uniqueness. | **Inspection:** DuckDB fixture DDL declares no PK/FK constraints, [runner:745](../benchmarks/run_migration_suite_bench.py#L745). One tenant/segment and missing deletion/NULL cases still hide semantic mutations. Check every declared key, FK, nullability and supported domain constraint on every generated fixture. |

Additional commit changes are useful but not substitutes for the matrix: self-dependency edges now survive delta's graph construction ([delta.py:55](../datagraph_slicer/delta.py#L55)); CLI aliases and empty-validation rejection were added ([cli.py:123](../datagraph_slicer/cli.py#L123), [cli.py:310](../datagraph_slicer/cli.py#L310)); metadata leak diagnostics redact sample literals ([validator.py:569](../datagraph_slicer/validator.py#L569)). Diagnostics can still echo sensitive names, malformed SQL, and parser exception text elsewhere. Redaction needs to cover every outward diagnostic boundary.

### 1.3 Additional implementation prerequisites

- **Legacy discovery is still lexical.** `build_migration_slice` scans raw SQL for target-name substrings ([validator.py:615](../datagraph_slicer/validator.py#L615)). It fixes the old prefilter omission, but can include comment-only/unrelated names and miss transitive views. The inspected M01 legacy view has **no incoming `DEPENDS_ON` edges**: extraction emits these for dbt refs/sources at [ingestor.py:1658](../datagraph_slicer/ingestor.py#L1658), not all physical `FROM` bindings. Workstream A therefore requires a binding prerequisite, not just a graph algorithm.
- **Context rendering loses evidence.** XML does not serialize the payload's dimensions/additivity/derived invariants; multi-target Markdown does not traverse the `slices` envelope. Budget pruning can discard required expressions ([slicer.py:72](../datagraph_slicer/slicer.py#L72), [slicer.py:268](../datagraph_slicer/slicer.py#L268)). These are acceptance dependencies for A/C.
- **The A/B confound remains unchanged.** Baseline and assisted task text differ, only assistance gets repair, and repair receives hidden sentinel errors ([runner:1223](../benchmarks/run_migration_suite_bench.py#L1223), [runner:1242](../benchmarks/run_migration_suite_bench.py#L1242), [runner:1251](../benchmarks/run_migration_suite_bench.py#L1251)). Existing scores cannot be reinterpreted as a controlled context ablation.
- **Scope and compatibility:** identity changes reach ingestion, store anchors/cache, validator/scaffold, slice/rendering, flow, delta, impact/router consumers, CLI tests, fixtures and benchmark task records. Rebuild old SQLite graphs under a new extractor fingerprint; never silently compare old/new identity schemes. Keep current public exports unless a new public exception is necessary; do not add public planner APIs merely for convenience.


**Bounded predicate-enforcement contract for PR03:** represent each required predicate as `(bound_relation_role, clause_phase, canonical_AST, affected_metric_terms, source_location)`. For a governed upstream filter, require that it dominates the relevant input path and is applied before the affected aggregate; a predicate on another table/view cannot discharge it. For conditional aggregates, resolve fact references to the actual metric argument, then check every value-producing branch. Its path condition must structurally imply the required predicate under SQL three-valued logic. Initially prove implication only for canonical equality/inequality/IN/IS NULL atoms and AND-conjunction containment; an OR requires proof for every contributing branch. Preserve literal case and complete relation binding. A required atom in a comment, dimension, unused fact, opposite CASE branch, or unrelated metric never counts. Check numerator and denominator separately for ratio metrics.

An ineligible CASE branch may contribute only the neutral result authorized by that aggregate contract: e.g. zero for the specified conditional SUM, NULL for COUNT(expr), with empty/all-NULL behavior kept explicit. A non-neutral ELSE or `required_predicate OR TRUE` fails this proof. More sophisticated but potentially equivalent predicates return a structured unproven/unsupported obligation for execution or bounded verification; do not call substring containment equivalence. Add explicit controls for equivalent operators, conjunct order and parentheses, plus counterexamples for OR weakening, branch swapping, CASE outside versus inside aggregation, and ON-versus-WHERE movement.

## 2. Workstream A — Steiner-Tree & Shortest-Path Subgraph Induction

### 2.1 Research basis and limits

[SteinerSQL, §3.3.4](https://arxiv.org/html/2509.19623v1) uses a Kou–Markowsky–Berman approximation, not a general exact polynomial-time minimum-Steiner solver. [SchemaGraphSQL, §3.2](https://arxiv.org/html/2505.18363v1) studies shortest-path unions, which favor recall and need not form a tree. [LinkAlign](https://arxiv.org/abs/2503.18596) motivates separating database retrieval from schema-item grounding; it does not establish correctness of this repository's relation binder. The exact-small-instance algorithm below is a project design decision. Connectivity guarantees are conditional on correct terminals and trusted edges, not proof of SQL semantics.

### 2.2 Shared representation and function changes

Keep a single graph-induction implementation in `slicer.py`, reused by `validator.py`; there is no need for NetworkX. Build it once per pinned `read_snapshot`. Use integer-indexed adjacency for the solver and canonical string IDs at boundaries:

```python
@dataclass(frozen=True)
class RelationLink:
    edge_id: str
    u: str                       # canonical relation ID
    v: str
    kind: Literal['FK', 'DEPENDS_ON']
    child_id: str | None          # FK semantics only
    parent_id: str | None
    column_pairs: tuple[tuple[str, str], ...]  # ordered FK -> PK
    origin: tuple[str, int]       # source file, source location

@dataclass(frozen=True)
class InducedContext:
    terminals: frozenset[str]
    relation_ids: frozenset[str]
    connector_edge_ids: tuple[str, ...]
    required_dependency_edge_ids: tuple[str, ...]
    legacy_view_ids: tuple[str, ...]
    algorithm: Literal['exact_dp', 'kmb']
    optimality: Literal['proven', 'approximate']
    complete: bool
    diagnostics: tuple[Diagnostic, ...]

# Snapshot-local data, no global mutable cache:
relation_by_id: dict[str, DataNode]
links_by_id: dict[str, RelationLink]
adj: list[list[tuple[int, int, str]]]  # neighbor, positive cost, edge_id
upstreams: dict[str, set[str]]        # consumer -> producers
consumers: dict[str, set[str]]        # producer -> consumers
required_columns: dict[str, set[str]]
```

`_induce_relation_context(store, anchor_nodes, *, required_columns, legacy_view_ids)` returns `InducedContext`. `build_migration_slice` resolves `target_tables` strictly, invokes it, then serializes the physical/legacy/relationship contract. Add optional `target_metrics`, `required_dimensions`, `legacy_views`, `max_tokens`, `check_freshness` keyword arguments; old calls remain accepted, but ambiguous targets now fail rather than bind arbitrarily. Add corresponding repeatable scaffold `--metric`, `--dimension`, `--legacy-view` arguments and `--max-tokens`/`--snapshot` behavior.

`slice_semantic_context` resolves **all targets together** before induction. Measure-expression inputs, required dimensions, and their value/control dependencies supply terminals. Replace the fixed two-hop traversal at [slicer.py:206](../datagraph_slicer/slicer.py#L206) with the shared result. Preserve per-measure presentation, but deduplicate shared graph evidence. Do not shorten composite grain to its first column as currently done at [slicer.py:118](../datagraph_slicer/slicer.py#L118).

### 2.3 Identity and terminal construction

1. Canonicalize qualified relation names using dialect-aware identifier rules, preserving quoted case. dbt model identity includes project/package/version or manifest `unique_id`; physical identity includes database/schema/name. Maintain leaf-name **candidate lists**, never a last-writer-wins map. Full names that do not resolve must not fall back to a different database's leaf name.
2. Extract physical `FROM`/`JOIN` dependencies from bound scopes, including ordinary `CREATE VIEW` SQL. Stored `DEPENDS_ON` direction remains **producer → consumer**. Do not create physical edges for CTE names, comments, or strings.
3. Expand terminal requirements from requested metric formulas, conditional predicates, dimension expressions and approved legacy contracts. A legacy expression can make FX or payment tables mandatory even when absent from `--table`.
4. Discover connected legacy views through downstream `DEPENDS_ON` reachability from requested relations, then traverse upstream from selected views. Include their definitions and intermediate dependencies with provenance. Candidate discovery MUST be separate from adoption of mandatory business predicates: several views over the same fact may define incompatible metrics.
5. Resolve adopted legacy views by explicit `--legacy-view`, a versioned target-view-to-source contract, or an unambiguous metric/output binding. If only tables are provided, expose connected views as candidates and mark semantic selection incomplete when ambiguous. Do not invent a mapping from the new view's name alone. Bound an overlarge candidate set by a reported error, not silent truncation.
6. Build the undirected **retrieval graph** from trusted FK links plus bound dependency links. Keep each edge's type and original direction. Collapse parallel endpoint pairs only for distance calculation; retain their distinct relationship roles and column pairs for validation. A dependency edge is evidence of required context, never proof that two tables can be joined.

**The requested example needs this distinction:** the fixture already has `FACT_ORDERS → DIM_ACCOUNTS` directly. A minimum tree over only those two terminals contains no payment attempts and no FX rates. `FACT_PAYMENT_ATTEMPTS` is a child of orders, not a bridge between these terminals. The current M02 legacy SQL does not reference it either ([runner:296](../benchmarks/run_migration_suite_bench.py#L296)). Add a governed `successful_gateway_fees_usd` contract before expecting automatic retrieval. For M03, binding `net_billed_usd` to the legacy currency conversion makes `DIM_FX_RATES` required. A topology-only algorithm cannot infer either business requirement.

### 2.4 Exact minimum tree and bounded approximation

Initial cost is **one per edge**. The objective is minimum connector edge count on the frozen undirected graph, not minimum tokens, latency, or a semantic optimum. Positive costs make shortest paths well-defined. Apply the solver to the connected component containing the terminals; disconnected required terminals produce `SLICE_DISCONNECTED_TERMINALS` with component witnesses. Do not synthesize joins.

For `k <= 8` terminals and `(2**k) * |V| <= 250_000`, use subset dynamic programming with Dijkstra closure. These are declared resource limits, not claims about a benchmarked latency target:

- Sort canonical terminal IDs and assign bit positions. `D[mask][v]` is the minimum cost of a tree containing terminal subset `mask` and vertex `v`.
- Initialize singleton masks by shortest paths from each terminal; initialize all other states to infinity.
- For each non-singleton mask in increasing population count, merge proper subsets at a common vertex:

  `M[mask,v] = min(D[sub,v] + D[mask ^ sub,v])`.

  Enumerate each unordered split once, e.g. require the least-significant mask bit in `sub`.
- Run multi-source Dijkstra initialized with all `M[mask,v]`; this computes `D[mask,v] = min_u(M[mask,u] + dist(u,v))` without storing all-pairs distances.
- Store reconstruction choices `('split', sub)` or `('edge', predecessor_v, edge_id)` for every winning state. Select the full-mask root of minimum cost; break ties by canonical vertex/edge order. Positive edges prevent predecessor cycles. Reconstruct the union, remove duplicate edges, take a deterministic MST if needed, and prune nonterminal leaves. Validate coverage and recompute the final cost against the DP optimum.
- Special cases: zero anchors is an input error unless the API explicitly requests the complete catalog; one terminal returns that terminal plus mandatory semantic closure. Retain self-dependency diagnostics but exclude self-loops from the retrieval solver.

Complexity is `O(3**k * |V| + 2**k * (|E| + |V| log |V|))` time and `O(2**k * |V|)` state. Store distances/predecessors in indexed lists; use `heapq`, `collections.deque` and a small disjoint-set implementation for Kruskal. Test exact costs against exhaustive edge-subset search on tiny graphs.

Above the limit, run KMB: shortest paths from terminals; MST of their distance metric; expand MST edges to original paths; MST of that union; prune nonterminal leaves. Report `algorithm='kmb', optimality='approximate'`; never label the result minimum. The usual approximation bound concerns this nonnegative weighted undirected graph only. If exactness is mandatory for a caller, return `SLICE_EXACT_LIMIT_EXCEEDED` instead of silently switching.

Mandatory lineage closure is unioned with the connector tree **after** optimization and never pruned. The final context may therefore contain more edges/nodes than a minimum tree. Report `connector_cost` separately from total context size. An all-shortest-path union is a separate research comparison, not a hidden change to the tree algorithm; count/enumeration caps must report incomplete alternatives.

### 2.5 Strict directed relationship emission

Construct a separate FK-only planning graph over required physical logical-table roles. For each proposed relationship, verify both endpoint IDs, all columns, matching arity, ordered correspondence, compatible types and a declared parent unique/primary key. `verified` means verified against catalog declarations; only fixture constraints or warehouse checks establish actual data uniqueness. Unknown cardinality is not many-to-one.

The undirected connector's FK edges retain the catalog's **child FK → parent PK** direction. Never orient an FK to match a traversal or reverse it to satisfy a topological sort. For additional required FK paths, process mandatory edges before optional edges, with deterministic role-aware ordering. Before adding `child → parent`, test reachability `parent → child`; run Kahn's algorithm on the final result as an independent assertion. Include omitted optional edges with reasons. If a mandatory role/path would create a cycle, emit `SV_RELATIONSHIP_CYCLE` and `complete=false`; require an explicit governed projection/role design. Never silently drop a required edge.

Dependency-only connectivity does not establish SQL join connectivity. Recheck each required expression's physical owners on the FK-only graph; require an unambiguous approved path or return `SV_JOIN_PATH_UNPROVEN`. Parallel billing/shipping paths need an explicit relationship role; deterministic lexical choice alone is not semantic disambiguation.

Serialize `<verified_relationships>`, `<lineage_dependencies>`, `<legacy_reporting_views_to_migrate>`, mandatory columns, full key tuples, invariant provenance, omissions and completeness separately. Budget only optional examples/descriptions/unreferenced columns. If the mandatory contract exceeds the budget, raise the existing `InvalidBudgetError` with the measured serialized-size estimate. XML/JSON/Markdown MUST preserve the same mandatory facts.

**Acceptance:** unique-path bridge recovery; FX semantic-terminal recovery; explicit payment-fee recovery; ordinary/transitive legacy-view dependencies; no comment-induced edges; disconnected and ambiguous roles fail closed; two/three-node FK cycles; deterministic ties; exact versus exhaustive optimum; bounded approximation labeling; all required composite columns survive budget pressure; all renderers agree.

## 3. Workstream B — Constraint-Aware Counterexample Sentinel Synthesis & Multiset Equivalence

### 3.1 Evidence model and interfaces

[SpotIt](https://arxiv.org/abs/2510.26840) searches for databases that distinguish generated and reference queries; [SpotIt+](https://arxiv.org/abs/2603.04334) adds best-effort constraint mining. [VeriEQL](https://arxiv.org/abs/2403.03193) supports bounded equivalence verification with integrity constraints. Adopt their distinction between a counterexample and bounded verification. Passing finite fixtures is **tested equivalence**, not proof over all databases. Inferred constraints remain hypotheses until reviewed; otherwise a false constraint can remove the very counterexample needed to detect a defect.

Replace the single `expected_metric` / `sentinel_expected_value` oracle with typed benchmark contracts, serialized only at the result boundary:

```python
@dataclass(frozen=True)
class OutputColumn:
    name: str
    logical_type: str
    nullable: bool

@dataclass(frozen=True)
class QueryExpectation:
    query_id: str
    dimensions: tuple[str, ...]   # ordered output schema
    metrics: tuple[str, ...]
    columns: tuple[OutputColumn, ...]
    reference_sql: str           # evaluator-private, independently authored

@dataclass(frozen=True)
class FixtureVariant:
    variant_id: str
    seed: int
    constraint_digest: str
    setup_sql: str

@dataclass(frozen=True)
class EquivalenceResult:
    status: Literal['tested_equal', 'counterexample', 'bounded_equal',
                    'unsupported', 'timeout', 'invalid_candidate', 'fixture_error']
    query_id: str
    variant_id: str
    missing_rows: tuple[tuple[object, ...], ...]
    extra_rows: tuple[tuple[object, ...], ...]
```

Add `_validate_fixture_constraints`, `_execute_readonly_query`, `_compare_result_bags` and `_grade_query_expectations` in the migration runner. `_init_duckdb_sentinel(variant)` MUST close on initialization failure; all successful connections use `try/finally` or a context manager. `_evaluate_semantic_view_on_duckdb` becomes a lowering/execution adapter returning named result relations, not a scalar. `grade_migration_submission` validates structure first, then runs every `QueryExpectation` on every required variant. A separate result status records unsupported compilation; it is never counted as pass.

M02's contract MUST require `recognized_order_revenue_usd` **and** `successful_gateway_fees_usd`, plus `segment` and `tenant_id`. M01/M03/M04/M05 must explicitly enumerate dimensions and metrics. M06 remains a separately reported Cortex-YAML track: each required VQ has a stable ID, expected columns and reference query; extra VQs are validated/executed too, not ignored. Single-query success cannot hide another invalid query.

### 3.2 Executable differentiating fixture

The following compact DuckDB fixture is a **new v2 fixture**, not the current runner's schema. It isolates the three requested distinctions. Preserve these columns/rows when adding the existing status/deletion/date fields; all new rows then receive explicitly eligible values. This SQL is also the standalone acceptance fixture for the comparison engine.

```sql
CREATE SCHEMA audit_sentinel;
CREATE TABLE audit_sentinel.dim_accounts (
    tenant_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    segment VARCHAR NOT NULL,
    PRIMARY KEY (tenant_id, account_id)
);
CREATE TABLE audit_sentinel.fact_orders (
    tenant_id BIGINT NOT NULL,
    order_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    amount DECIMAL(18,2) NOT NULL,
    PRIMARY KEY (tenant_id, order_id),
    FOREIGN KEY (tenant_id, account_id)
        REFERENCES audit_sentinel.dim_accounts (tenant_id, account_id)
);
CREATE TABLE audit_sentinel.fact_payment_attempts (
    tenant_id BIGINT NOT NULL,
    attempt_id BIGINT NOT NULL,
    order_id BIGINT NOT NULL,
    status VARCHAR NOT NULL CHECK (status IN ('FAILED', 'SUCCEEDED')),
    fee DECIMAL(18,2) NOT NULL,
    PRIMARY KEY (tenant_id, attempt_id),
    FOREIGN KEY (tenant_id, order_id)
        REFERENCES audit_sentinel.fact_orders (tenant_id, order_id)
);
INSERT INTO audit_sentinel.dim_accounts VALUES
    (1, 101, 'ENTERPRISE'), (1, 102, 'ENTERPRISE'),
    (2, 101, 'SMB'),        (2, 102, 'ENTERPRISE');
INSERT INTO audit_sentinel.fact_orders VALUES
    (1, 1001, 101, 100.00), (1, 1002, 101, 100.00),
    (1, 1003, 102,  50.00),
    (2, 1001, 101, 300.00), (2, 1002, 102,  70.00);
INSERT INTO audit_sentinel.fact_payment_attempts VALUES
    (1, 5001, 1001, 'FAILED',     0.00),
    (1, 5002, 1001, 'SUCCEEDED',  3.00),
    (1, 5003, 1002, 'FAILED',     0.00),
    (1, 5004, 1002, 'SUCCEEDED',  4.00),
    (2, 5001, 1001, 'SUCCEEDED',  9.00),
    (2, 5002, 1002, 'SUCCEEDED',  2.00);
```

**(a) Cross-tenant collisions:** `(1,101)` and `(2,101)` are distinct legal accounts. The correct query is:

```sql
SELECT a.segment, o.tenant_id, SUM(o.amount) AS revenue
FROM audit_sentinel.fact_orders o
JOIN audit_sentinel.dim_accounts a
  ON o.tenant_id = a.tenant_id AND o.account_id = a.account_id
GROUP BY a.segment, o.tenant_id;
```

Expected bag: `('ENTERPRISE',1,250.00)`, `('ENTERPRISE',2,70.00)`, `('SMB',2,300.00)`. Removing the tenant equality produces an extra `('SMB',1,200.00)` group and incorrect sums. It doubles the overall total from 620 to 1240. Check the numerical engine directly with this mutation even if static validation also rejects it; one layer's rejection must not conceal another layer's inability to distinguish results.

**(b) Duplicate values without violating a primary key:** payment attempts have distinct attempt IDs but repeat order IDs. Let the counted `id` be the referenced business identifier, not the row PK:

```sql
WITH attempts AS (
    SELECT tenant_id, order_id AS id
    FROM audit_sentinel.fact_payment_attempts
)
SELECT a.segment, p.tenant_id,
       COUNT(DISTINCT p.id) AS distinct_order_ids,
       COUNT(p.id) AS attempt_order_ids
FROM attempts p
JOIN audit_sentinel.fact_orders o
  ON p.tenant_id = o.tenant_id AND p.id = o.order_id
JOIN audit_sentinel.dim_accounts a
  ON o.tenant_id = a.tenant_id AND o.account_id = a.account_id
GROUP BY a.segment, p.tenant_id;
```

Expected counts: ENTERPRISE/1 = `(2,4)`; ENTERPRISE/2 = `(1,1)`; SMB/2 = `(1,1)`. Do not insert duplicate row PKs to manufacture this test. If `id` is a non-null unique PK at the query's grain and no join duplicates it, `COUNT(DISTINCT id)` and `COUNT(id)` are legitimately equivalent. Also test `SUM(amount)` versus `SUM(DISTINCT amount)` using the two separate 100.00 orders: tenant 1 total is 250.00 versus 150.00. Nullable non-key counted values belong in a separate fixture variant to distinguish `COUNT(*)` from `COUNT(value)`.

**(c) Grouped multiset output:** the expected relation above is keyed by `(segment, tenant_id)`. Require both dimension columns, exact names/types, and all three rows. Add mutations dropping `tenant_id`, swapping segment labels, returning an extra group, and duplicating every result row using `UNION ALL`. A scalar total or set-only comparator must fail these tests.

### 3.3 Duplicate-sensitive comparator

1. Validate output metadata **before** value coercion: ordered column names, unique aliases, logical types, required dimensions/metrics and allowed nullability. A documented projection order can normalize order; never search arbitrary cells for expected numbers. Handle compatible numeric type mappings explicitly.
2. Materialize candidate/reference outputs once per variant to avoid volatile re-execution. Compare cardinality and NULL positions. Treat NULLs as equal for result-bag comparison, consistent with SQL set-operation semantics; this does not change three-valued predicate evaluation.
3. For exact types, use bidirectional `EXCEPT ALL`, which preserves duplicate differences ([DuckDB set operations](https://duckdb.org/docs/current/sql/query_syntax/setops)):

```sql
SELECT 'missing' AS side, d.*
FROM (SELECT * FROM expected_result EXCEPT ALL SELECT * FROM actual_result) d
UNION ALL
SELECT 'extra' AS side, d.*
FROM (SELECT * FROM actual_result EXCEPT ALL SELECT * FROM expected_result) d;
```

4. Prefer `DECIMAL(18,2)` for amounts and `DECIMAL(18,6)` for rates; round only where the contract requires it. Keep reference currency/ratio semantics independent of the candidate compiler. Ratios returning floating point use a declared `atol + rtol * abs(expected)` bound, after rejecting NaN/infinity. Initial ratio thresholds: `atol=1e-9`, `rtol=1e-9`; record them in the contract.
5. Grouped results MUST have at most one row per complete dimension key, including NULL-key handling. Compare key bags exactly, then numeric cells per key. For a general non-unique bag containing floats, partition by exact cells and NULL patterns, then require a **perfect bipartite matching** between candidate and expected row occurrences under cell tolerances. Do not use rounding buckets or greedy matching: tolerance is not transitive. Sentinel sizes are intentionally small, so an augmenting-path matcher suffices. Duplicate multiplicities remain visible.
6. Return bounded missing/extra row samples and total mismatch counts to the private evaluator. Public diagnostics MUST omit hidden rows and gold values. Stored artifacts here contain synthetic data only; never generalize this to raw production query logging.

### 3.4 Constraint-aware generation and independent oracle

Use deterministic small templates first. Catalog constraints are typed, ordered PK/unique/FK tuples, NOT NULL and supported CHECK expressions. Preserve constraints in DuckDB DDL where supported and independently verify them: duplicate/NULL keys; anti-joins for invalid FKs using the proper nullable-FK semantics; supported domain checks. A violation is `fixture_error`, not candidate failure. Do not infer `UNIQUE(account_id)` from a one-tenant sample.

Maintain a mutation-to-witness registry with at least these families: omitted tenant equality; reversed FK column pairing; retry fan-out; duplicate measure values; NULL counted fields; NULL comparison/NOT IN; zero ratio denominator; no eligible facts; no payment child; account/order deletion flags independently; test-account flags; missing FX where permitted; dated FX with declared composite rate keys; wrong grouping; extra/duplicate rows; constant/comment bypass; ignored metric; literal-case change; OR/CASE predicate placement. Missing-parent variants are only valid under an explicitly unenforced/nullable contract; otherwise classify them as constraint-rejection tests.

For each query pair, try the frozen hand-authored witness followed by seeded small legal variations. Require each intended non-equivalent mutation to produce at least one legal witness; minimize successful witnesses by deleting FK-dependent rows together and rechecking both constraints and disagreement. Freeze witness SQL, seed, constraint digest and mutation ID. Keep development witnesses separate from hidden final variants.

Author gold SQL independently of the Semantic View lowering implementation, and lock expected small-fixture rows by review plus direct execution. A shared bug in two invocations of the same compiler is not an oracle. Reconcile current fixture/contract contradictions first: M01 legacy CASE tests account deletion while current gold omits it; M02 currently grades no payment-fee metric. Introduce versioned v2 expectations rather than silently rewriting historical scores.

An optional later VeriEQL/SpotIt adapter may return `bounded_equal(bound=n, constraints_digest=...)`, a model-derived legal counterexample, `unsupported`, or `timeout`. Timeout and absence of a found witness do not establish equivalence. The initial PRs need no solver dependency.

### 3.5 Safe and reproducible candidate execution

Candidate VQs are untrusted programs. Parse exactly one read-only query; allow SELECT/WITH and approved relational/expression nodes only. Bind every table and function to the fixture allowlist. Reject DDL/DML, `COPY`, `ATTACH`, `INSTALL`, `LOAD`, file/URL table functions, external scans and unapproved UDFs, including inside CTEs. Disable DuckDB external access at connection creation. Run evaluation in a separate process with no credentials/network, a 10-second query deadline, 256 MiB engine memory limit, one thread and a 10,000-row result cap; record configuration. The parent must terminate and reap a timed-out worker. Resource failure is an explicit status, never an empty successful result.

**Acceptance:** all original gold controls preserved under v1; all v2 gold relations pass every legal fixture; every listed non-equivalent mutation killed by a relevant witness; equivalent alias renames, `!=`/`<>`, AND-order permutations and harmless CTE rewrites pass; malformed candidates cannot crash the suite; Decimal, NULL, duplicate and nonfinite cases tested directly.

## 4. Workstream C — 4-Arm Context-Layer Ablation & Prompt-Contamination Decoupling

### 4.1 Experimental question

The [context-layer ablation paper](https://arxiv.org/abs/2609.22259) distinguishes semantic content from delivery scaffolding and precomputed views. Its experiment is motivation, not a result for this repository. [Context Engineering for AI Agents in Open-Source Software](https://arxiv.org/abs/2510.21413) studies context-file adoption; it is not evidence that a particular SQL prompt treatment causes an accuracy gain. It also motivates checking ambient `AGENTS.md` and tool instructions as possible contamination sources.

The requested four arms answer: **with an identical output request and model budget, how does the supplied context package change migration correctness?** They are not a full factorial isolation of every semantic fact, representation, retrieval and token-count effect. In particular, raw legacy SQL contains business knowledge absent from schema-only. Report that information-availability difference explicitly.

### 4.2 Exact CLI and arm construction

Add `--ablation-arms` as `nargs='+'`, `type=int`, `choices=(0,1,2,3)`, default `[0,1,2,3]`, rejecting duplicates and recording the chosen order. Example:

```bash
python -m benchmarks.run_migration_suite_bench \
  --ablation-arms 0 1 2 3 --models <explicit-model-id> \
  --output benchmarks/results/migration_context_ablation_v2.json
```

Replace v1 `run_ab_benchmark` internals with a four-arm loop; keep a compatibility wrapper if any existing caller imports it. Use a new result schema and new default output filename; never overwrite `migration_suite_ab_summary.json`. `--verify-harness` remains offline and MUST verify every enabled v2 query expectation before model calls.

Construct the task prompt exactly once from frozen task metadata, with no table selection, key, join, predicate, formula, golden value, or compiler advice:

```text
Create Semantic View SV_ORDER_PAYMENTS.
Expose metrics: recognized_order_revenue_usd, successful_gateway_fees_usd.
Include dimensions: segment, tenant_id.
```

Use canonical symbol ordering from the contract, not arm-dependent ordering. For other tasks change only target/metric/dimension names. A shared system message can require the artifact format and supported grammar, but MUST be byte-identical across the four arms and contain no domain/compiler invariants. Do not reuse `task['prompt']`, `required_predicates`, or gold SQL in prompt assembly. Required predicate records remain private oracle inputs, or are independently extracted from legitimate source artifacts into an eligible context arm.

| Arm | Exact context payload | Explicit exclusions |
|---|---|---|
| **0: Schema-Only** | Frozen normalized physical schema: qualified table/column names, types, nullability, declared PK/unique/FK constraints. | No legacy SQL, inferred semantic rules, compiler advice, example/VQ outputs or repair feedback. |
| **1: Schema + Raw Legacy View SQL** | Byte-identical Arm-0 schema plus complete relevant source view SQL in deterministic file order. | No extracted compiler-invariant section or precomputed answers. Raw SQL naturally carries formulas, joins and predicates. |
| **2: Schema + Compiler Invariants Only** | Byte-identical Arm-0 schema plus the same standalone `<compiler_invariants>` section used by Arm 3. | No legacy SQL, extracted legacy predicates, task-specific formulas, VQs or expected results. Rules are generic: legal clause placement, complete keys, child-to-parent relationships, DAG, valid aggregation/grain. |
| **3: Full `<migration_slice>`** | Arm-0 schema facts preserved within the structured package, verified relationship evidence, generic invariants, adopted legacy expression/predicate/grain contracts with provenance, graph-completion diagnostics. | No hand-added task advice, gold submissions, hidden fixtures or gold numerical outputs. Exclude VQs from this primary migration experiment; a VQ treatment belongs in a separately declared experiment. |

**Schema-only includes declared keys and FKs.** Removing them would turn it into column-list-only, a different experiment. All PKs/relationships remain in the **context**, never in the natural-language task. Learned/derived rules are separated from catalog declarations.

For this content ablation, freeze the same automatically selected schema universe `U` for all four arms; extraction of `U` is done once from legitimate source assets, without gold-query access. Arm 3 may reorganize but MUST NOT silently omit tables/columns present in Arm 0. This avoids conflating content with retrieval selection. Evaluate full-catalog versus induced-subgraph context separately after the four-arm pilot. Preserve a source-to-section provenance ledger so extracted semantics cannot originate in task gold or hand-authored detailed prompts.

M06 targets Cortex YAML rather than a Semantic View DDL. Keep it as an explicitly separate artifact-kind stratum with an analogous three-line request, common YAML formatting instruction, and required VQ names in the shared artifact contract. Do not mislabel that target as a Semantic View or pool it silently with the primary SQL results.

### 4.3 Equal opportunity and contamination controls

- Primary outcome is **first-pass** correctness: one generation, no repair or tools, all arms. Optional secondary study allows one repair for every arm, same deadline/token cap and public syntax/binding diagnostics only. Include the prior artifact in repair input. No hidden fixture/grading result enters repair.
- Reject generated model-tool activity in the primary no-tools protocol. Use explicit provider model/version/settings; the current Codex branch does not pass an explicit model at [runner:1121](../benchmarks/run_migration_suite_bench.py#L1121). Capture resolved model identity rather than trusting a display label.
- Give the generator only the serialized prompt in an isolated environment. Read-only host access is insufficient: it can expose this repository's gold fixtures and `AGENTS.md`. No benchmark source, oracle files, user home/config, credentials, persistent session memory or sibling task artifacts may be accessible. If a CLI cannot guarantee this, use a stateless API adapter or declare that arm invalid for causal comparison.
- Build `task_prompt_bytes` once and assert one SHA-256 across all four arms for a task. Also hash shared system instructions, model settings, allowed tools and output schema. Hash context separately; audit every prompt artifact before the first paid run.
- Equal maximum output tokens and total generation timeout (initially 180 seconds); choose a model/context limit that fits every arm's mandatory content. No silent truncation or padding. Context size differences are measured treatment properties. Count complete input, including system/task/context/repair, using the provider's tokenizer/usage where available; retain character estimates under an explicit estimate field.
- Block-randomize arm order within `(task, model, repetition)` with a stored seed; use fresh sessions. Keep provider, reasoning setting, temperature and seed policy identical within the block. Log cache/read/write usage separately; never add overlapping usage fields without documented semantics.

### 4.4 Records, statistics and execution gates

Persist `run_id`, repository SHA, extractor/SQLGlot/DuckDB versions, source/constraint/fixture digests, target contract, model requested/resolved, generation settings, arm, repetition, order seed, prompt/context hashes and redacted full prompt, each candidate artifact, exit/timeout status, all public diagnostics, private final grade, token usage and phase timings. Include preparation and evaluation time in end-to-end latency. A candidate must be regradable with zero model calls.

Pilot: five SQL task families × four arms × three repetitions × one explicit model = **60 calls**. M06 separately adds 12. Use it to validate orchestration, failure classification and variance, not claim generalization. After all gates pass, freeze 12 independent SQL migration families × four arms × ten repetitions × two model configurations = **960 primary calls**. Create task families before inspecting model results; reserve entire schema/metric families for holdout, not just paraphrases. Repetitions are not independent task families.

Primary outcome: joint pass of all required metrics/dimensions on all hidden legal variants. Report parse/bind pass, supported-lowering coverage, mutation kill rate, first-pass joint accuracy, repair-assisted accuracy separately, complete input/output usage, latency and cost. Separate infrastructure failure from semantic failure, but publish all-attempt success too.

Pre-register paired contrasts Arm1−Arm0 (raw semantics), Arm2−Arm0 (compiler rules), Arm3−Arm1 (structured full package) and Arm3−Arm2 (legacy semantic package). Report per-task paired effects and 95% confidence intervals clustered by task family; use Holm correction for confirmatory multiple comparisons. Avoid significance claims from five-family pilots. Report accuracy on all attempts and costs on all attempts plus jointly successful pairs. No percentage-point improvement is promised in advance.

**Acceptance:** prompt bytes identical; all arm constructors pure and deterministic; no forbidden fields leak; identical generation/repair opportunities; source provenance complete; hidden fixture cannot be fetched or exposed through diagnostics; deterministic offline regrade; task/arm order reproducible; malformed one-task output cannot abort the matrix.

## 5. Workstream D — Multi-Fact Semantic View Lowering via Pre-Aggregated Grain CTEs

### 5.1 Research correction and compiler boundary

The [semantic-layer-mediated agent paper](https://arxiv.org/abs/2606.31041) supports separating semantic intent from deterministic SQL compilation. The requested [arXiv:2602.07855](https://arxiv.org/abs/2602.07855) is **Spectral Graph Analysis for Predicting QoE Fairness Sensitivity in Wireless Communication Networks**, not a SQL or warehouse compilation paper. It supplies no evidence for this workstream. Retain that correction in the research ledger; do not substitute invented findings. The lowering below is a project specification based on relational grain analysis, not a claimed algorithm reproduced from that citation.

The current lowerer selects one metric, substitutes facts by regex, chooses one base alias and traverses relationships once in declaration order ([runner:922](../benchmarks/run_migration_suite_bench.py#L922), [runner:952](../benchmarks/run_migration_suite_bench.py#L952), [runner:969](../benchmarks/run_migration_suite_bench.py#L969)). Replace that block. A valid child-to-parent DAG by itself does not prevent duplication when measures from different grains are aggregated together.

The DuckDB adapter verifies a **declared supported subset**; native Snowflake compilation remains a separate gate. Snowflake distinguishes table metrics from derived metrics and supports relationship selection; the parser must retain metric ownership instead of dropping the alias from names at [ingestor.py:924](../datagraph_slicer/ingestor.py#L924). Native derived metrics combining table metrics omit a table-alias prefix ([CREATE SEMANTIC VIEW](https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view)). Do not accept unsupported native constructs merely because translated SQL executes.

### 5.2 Bound expression and grain plan

Extend `parse_semantic_view_sql` to return/store bound facts, dimensions and metric definitions with: full symbol ID, owner logical-table role or derived-metric marker, parsed expression AST, referenced symbols, ordered key tuples and source location. Resolve same-name physical/semantic references according to the supported Snowflake profile. Build an expression dependency DAG; reject cycles, duplicates, unknown symbols and unconsumed grammar. Recursively inline logical facts by AST substitution with memoization; never substitute inside literals/comments.

Introduce `_build_metric_grain_plan(bound_view, requested_metrics, requested_dimensions)` in `validator.py`, used by both validation and the benchmark lowerer. Keep plan objects typed:

```python
@dataclass(frozen=True)
class AggregateTerm:
    term_id: str
    owner_role: str
    function: str
    argument_ast: exp.Expression | None
    distinct: bool
    eligibility_ast: exp.Expression | None

@dataclass(frozen=True)
class FactGrainPlan:
    owner_role: str
    source_key: tuple[str, ...]
    alignment_key: tuple[str, ...]
    join_path_ids: tuple[str, ...]
    aggregate_terms: tuple[AggregateTerm, ...]

@dataclass(frozen=True)
class MetricGrainPlan:
    dimensions: tuple[str, ...]
    alignment_key: tuple[str, ...]
    facts: tuple[FactGrainPlan, ...]
    final_expressions: tuple[tuple[str, exp.Expression], ...]
    population: Literal['observed_union', 'declared_dimension_spine']
```

A fact owner comes from semantic metric/fact ownership and bound aggregate inputs, **not** the `FACT_` name prefix. A dimension column used inside an aggregate does not automatically create another fact stream: it is allowed when a proven many-to-one path makes it a function of the owner's row key. Conversely, `SUM(o.amount)` must keep order ownership even if payment attempts are also requested. Do not choose its grain from the first referenced alias.

Compilation rule for a jointly requested metric expression `F(A1,...,An)`:

1. Resolve every aggregate term `Ai` to one row-grain owner. The argument and eligibility may reference only that owner or functionally determined many-to-one ancestors. Bind shared dimensions and verify that every owner can reach them by approved, unambiguous paths using complete key pairs.
2. Choose alignment grain `G` as the complete key of the common parent role that determines every requested dimension. For orders/payments, `(tenant_id, order_id)` is a valid common grain; `(tenant_id, account_id)` is a coarser valid choice when only account-level dimensions are requested. Pick the coarsest proven common ancestor satisfying all required dimensions and metric contracts; retain all tenant components. If several incomparable choices remain, require an explicit contract; no arbitrary selection.
3. If dimensions span independent conformed parents, `G` is their joint ordered key tuple and each owner must determine the entire tuple. If this proof fails, return unsupported. An order date and an attempt timestamp are not automatically the same time role. Slowly changing dimensions need the effective-date/key rule in the contract.
4. For each owner, form its own branch from raw rows with only cardinality-preserving joins to required ancestors. Evaluate its bound row expressions/eligibility there. Aggregate its terms to `G` **before joining another fact's aggregate output**. No raw-to-raw join across independent fact streams is permitted.
5. Each branch emits at most one row per `G`. Build a distinct key spine from the union of participating fact keys, or an explicitly declared dimension population. Join the branch outputs on every key of `G`; nullable alignment keys use explicitly modeled NULL groups and null-safe equality, or are unsupported in the initial non-null-PK profile. Do not use a Cartesian join or an incomplete tenant key.
6. Roll aggregate states up from `G` to requested dimensions `D`, then evaluate cross-fact arithmetic. For `SUM(x)/SUM(y)`, sum numerator/denominator separately at `D` and divide once with the declared zero rule. Never sum or average per-`G` ratios.
7. Check result uniqueness at `D`, exact output contract and branch key uniqueness before comparing with the independent oracle. Planning is invariant to declaration order and harmless alias renames.

Supported state rules: SUM carries sum plus non-null count; COUNT carries count; MIN/MAX carry their extrema; AVG carries `(sum, count)` and is finalized after rollup. Empty-input and all-NULL semantics must be preserved. Default COUNT of an absent stream is zero; SUM is NULL unless the business contract explicitly defines zero. Do not blanket-COALESCE every aggregate.

`COUNT(DISTINCT x)` is not generally additive across `G`. Compute it directly at final `D` in an isolated owner branch and join on `D`, or prove disjointness of distinct domains using declared keys. The first implementation may return `SV_UNSUPPORTED_DISTINCT_ROLLUP` for cross-grain distinct aggregates; never sum partial distinct counts. Holistic aggregates, window metrics and unsupported LOD constructs also return explicit unsupported outcomes.

Do not rewrite `SUM(o.amount * p.fee)` into `SUM(o.amount) * SUM(p.fee)`. These are different computations. A raw aggregate expression that mixes independent grains requires an explicit row-domain/bridge contract and a separate proven rule. The initial implementation rejects it. In contrast, separate owner metrics combined as `order_revenue - successful_gateway_fees` are valid aggregate-level composition.

### 5.3 Executable orders/payments lowering

On the §3.2 fixture, the following SQL implements account-grain branches and final `GROUP BY segment, tenant_id`. All fixture orders are eligible. The example explicitly defines an absent successful-fee contribution as zero; production lowering must preserve the original contract's row predicates in each branch.

```sql
WITH orders_by_account AS (
    SELECT tenant_id, account_id, SUM(amount) AS order_revenue
    FROM audit_sentinel.fact_orders
    GROUP BY tenant_id, account_id
), fees_by_account AS (
    SELECT o.tenant_id, o.account_id,
           SUM(CASE WHEN p.status = 'SUCCEEDED' THEN p.fee ELSE 0 END)
               AS successful_fees
    FROM audit_sentinel.fact_payment_attempts p
    JOIN audit_sentinel.fact_orders o
      ON p.tenant_id = o.tenant_id AND p.order_id = o.order_id
    GROUP BY o.tenant_id, o.account_id
), grain_keys AS (
    SELECT tenant_id, account_id FROM orders_by_account
    UNION
    SELECT tenant_id, account_id FROM fees_by_account
), aligned AS (
    SELECT k.tenant_id, a.segment,
           r.order_revenue, COALESCE(f.successful_fees, 0) AS successful_fees
    FROM grain_keys k
    JOIN audit_sentinel.dim_accounts a
      ON k.tenant_id = a.tenant_id AND k.account_id = a.account_id
    LEFT JOIN orders_by_account r
      ON k.tenant_id = r.tenant_id AND k.account_id = r.account_id
    LEFT JOIN fees_by_account f
      ON k.tenant_id = f.tenant_id AND k.account_id = f.account_id
)
SELECT segment, tenant_id,
       SUM(order_revenue) AS recognized_order_revenue_usd,
       SUM(successful_fees) AS successful_gateway_fees_usd
FROM aligned
GROUP BY segment, tenant_id;
```

Expected rows: ENTERPRISE/1 = `(250.00,7.00)`; ENTERPRISE/2 = `(70.00,2.00)`; SMB/2 = `(300.00,9.00)`. The no-attempt order contributes its 50.00 revenue. A raw orders-to-attempts LEFT JOIN makes tenant-1 revenue 450.00; an INNER JOIN loses the no-attempt order and makes it 400.00. Filtering out failed attempts is not a general fix: retry multiplicity and multiple eligible children must remain separate from revenue grain.

The payment branch's join to orders is valid because each payment maps to exactly one order on the full composite PK; it aggregates **only payment-owned values**. It must not also sum order revenue. In the existing warehouse names, map `amount → net_order_amount_usd`, `attempt_id → payment_attempt_id`, `status → attempt_status`, `fee → gateway_fee_usd`. M01/M02 eligibility, account deletion and other governed predicates are inserted from the frozen semantic contract, never inferred from these simplified example rows.

### 5.4 `SV_MULTI_FACT_FANOUT_RISK`

Add this error rule to `validate_semantic_view_ddl`, using the shared grain planner. It triggers when a requested aggregate or joint metric set requires multiple fact grains and no valid branch/alignment plan exists. Conditions include:

- one aggregate argument mixes values from non-functionally-determined grains;
- a branch needs a one-to-many/many-to-many traversal before its aggregate;
- no common grain determines the requested dimensions;
- a missing/partial/unknown parent key invalidates the cardinality proof;
- a multi-path relationship is unresolved;
- a planned raw join would duplicate another owner's aggregate state.

Do **not** reject a Semantic View simply because it declares multiple fact tables. Separate table metrics with a proven pre-aggregate plan pass. Standalone DDL validation checks each metric and reports supported joint-query capability; invocation with requested metrics/dimensions checks the actual joint plan. Without query dimensions, return capability/limitations rather than asserting all future queries are safe.

Return diagnostics with metric IDs, owner keys, failing path and remedy: “aggregate payment attempts to `(tenant_id, order_id)` or the approved account grain before combining with order revenue.” Suggested remedies must not rewrite metric semantics automatically. `SV_MULTI_FACT_FANOUT_RISK` is this tool's rule code, not a claimed native Snowflake error code.

**Acceptance:** revenue and fees jointly correct; separate scalar requests also correct; order/payment declaration permutations; equal order amounts; multiple attempts; no-attempt order; tenant key collisions; common-dimension grouping; unrelated time roles rejected; cross-fact row products rejected; average/ratio state merged correctly; DISTINCT handled exactly or unsupported. A native Snowflake acceptance job must verify supported DDL and result parity before claiming warehouse-compatible lowering. Snowflake's current expression/granularity/relationship rules remain the target specification, not this adapter's implementation ([validation rules](https://docs.snowflake.com/en/user-guide/views-semantic/validation-rules)).

## 6. Workstream E — Two-Pass Scope-Resolved Column Lineage & Taint Verification

### 6.1 Research grounding and supported subset

[LINEAGEX](https://arxiv.org/html/2505.23133v1) motivates AST traversal, resolving intermediate outputs, and catalog-assisted ambiguity handling. The precise two-pass scope architecture below is our implementation choice, not a claim that the paper specifies these Python classes. [TaintRadar](https://arxiv.org/abs/2607.16456) motivates compositional, context-sensitive sanitizer guarantees and propagation across persistence; it is not certification that a SQL hash anonymizes PII.

Use SQLGlot's existing scope machinery (`build_scope` / `traverse_scope`, `Scope.selected_sources`) instead of another SQL parser; its guidance explicitly distinguishes scope-tree traversal from walking every descendant AST node ([SQLGlot AST primer](https://github.com/tobymao/sqlglot/blob/main/posts/ast_primer.md)). Verify behavior against the installed supported SQLGlot version and lock that version for benchmark reproducibility. An API/version mismatch is an extraction error requiring rebuild, not a silent fallback to regex confidence.

Initial supported subset: ordinary nonrecursive SELECT/CREATE VIEW, nonrecursive CTEs/subqueries, joins with explicit conditions/USING, supported scalar/aggregate expressions, positional set-operation column alignment, stars with catalog-known schemas, and the bounded QUALIFY patterns below. Dynamic SQL, unknown table-function schemas, recursive CTE semantics and unsupported dialect constructs produce diagnostics and incomplete lineage. Preserve whatever conservative relation dependencies are known without inventing column bindings.

### 6.2 Concrete scope and binding data

Add internal typed structures in `ingestor.py`, adjacent to `DataNode`/`DataEdge`. Serialize only their stable evidence to existing node metadata/edge records; do not persist SQLGlot object pointers.

```python
@dataclass(frozen=True)
class ColumnRef:
    relation_id: str
    role_id: str                  # distinguishes self-join roles
    column_name: str              # dialect-normalized, quoted case preserved

@dataclass
class ScopeFrame:
    scope_id: str
    parent_id: str | None
    kind: Literal['select', 'cte', 'derived', 'set_operation']
    sources: dict[str, str]       # visible alias -> relation/scope output ID
    ctes: dict[str, str]          # lexical CTE binding
    outputs: list['BoundOutput'] # ordered, permits duplicate names until checked
    outer_visible: bool          # correlated/lateral visibility only

@dataclass(frozen=True)
class BoundOutput:
    ordinal: int
    name: str
    expression_sql: str
    value_inputs: frozenset[ColumnRef]
    control_inputs: frozenset[ColumnRef]
    data_type: str | None
    nullable: bool | None
    complete: bool

@dataclass(frozen=True)
class GrainEvidence:
    key: tuple[ColumnRef, ...]
    uniqueness: Literal['declared', 'derived', 'unknown']
    nullable: bool
    deterministic_selection: bool
    reason: str
```

Pass 1 is catalog/declaration and scope construction; pass 2 is expression binding and output inference, run in dependency order. It is not “walk the same AST twice and hope upstream columns exist.” Register all relation identities/DDL schemas first, then resolve acyclic view/model outputs in dependency order. Maintain a queue for models waiting on an upstream schema; an unresolved cycle becomes an explicit unsupported SCC, not arbitrary file-order inference. Use manifest-resolved physical identities/compiled code when available and trusted; raw Jinja remains a clearly labeled partial-analysis path.

### 6.3 Pass 1 — declarations and lexical scope

1. Parse each statement and register fully qualified catalog objects and ordered column schemas. Detect duplicate declarations. Register relation dependencies from bound physical sources, not every syntactic `Table` occurrence. Record parser profile and source digest.
2. Build frames for each SELECT, CTE, derived table and set-operation arm with lexical parent links. Give nested CTEs distinct scoped IDs; replace current `cte:<model>.<name>` identities when nested shadowing would collide. Keep public display names independent from identity.
3. Register WITH names in the scope where they are visible. Process nonrecursive CTE definitions in dependency order and honor explicit CTE column lists by **ordinal**. Do not expose sibling or inner aliases to an outer query. Recursive WITH is diagnosed before ordinary binding.
4. Populate direct FROM/JOIN source aliases using `selected_sources`. A source resolves either to a physical relation schema or to a child scope's outputs. No `select_expr.find_all(Table)` over nested query scopes. Role IDs distinguish `orders billing` from `orders shipping` even when physical relation IDs match.
5. Record outer references only where the dialect permits correlation/LATERAL. Resolve unqualified names locally first; only a genuinely correlated unresolved reference can search the lexical parent. Ambiguity in the local frame is an error, not permission to choose an outer column.
6. Keep duplicate output names as ordinals until a name reference requires uniqueness. Do not silently collapse them into a dict. Resolve SELECT aliases in ORDER BY/QUALIFY according to the dialect; do not allow projection aliases in phases where the dialect forbids them.

### 6.4 Pass 2 — projection, star and predicate binding

For a qualified column, resolve its visible relation role then exact column; for an unqualified column, collect matching visible source outputs. Exactly one binds; zero yields `COLUMN_UNRESOLVED`; more than one yields `COLUMN_AMBIGUOUS`. Never erase an unknown qualifier or scan the global catalog to make it disappear. Propagate incompleteness to dependent measures/slices/validation.

Expand stars using **ordered source schemas**, not all CTEs visited previously:

- `t.*` expands only role `t`; `*` follows the dialect's source ordering and USING-column coalescing behavior.
- Support BigQuery `* EXCEPT (...) REPLACE (...)` and Snowflake `* EXCLUDE (...) REPLACE (...)` under explicitly selected input dialects. Do not treat BigQuery-only syntax as Snowflake without recording translation.
- Apply exclusions to the expanded output names, validating membership/ambiguity. Apply replacement expressions in the original input scope and preserve each replaced column's output position/name. Later REPLACE expressions must not accidentally see an earlier replacement's output unless the input dialect defines that behavior.
- Removed outputs produce no value lineage edges. Replacements carry their replacement value inputs and relevant control inputs. Unknown schemas make expansion incomplete; never emit a wildcard as if it were a resolved sensitive-column set.
- Resolve set-operation outputs by ordinal across arms; UNION ALL preserves multiplicity. Keep row-set operation and deduplication in the row-semantic fingerprint. Do not infer unique keys from UNION ALL.

For `CASE`, all possible THEN/ELSE branches contribute value lineage, and conditions contribute control lineage. WHERE, JOIN ON, HAVING, QUALIFY, GROUP BY and window partition/order inputs retain their **phase** and scope. A post-aggregation HAVING predicate is not a row-eligibility WHERE; an outer-join ON predicate is not interchangeable with a WHERE predicate. This distinction is also required by P0 predicate validation.

Use existing `PROJECTS_COLUMN` for value dependencies and `AGGREGATES_COLUMN` for measure inputs. Add explicit control-dependency edge kinds such as `FILTERS_ON_COLUMN`, `JOINS_ON_COLUMN`, `GROUPS_BY_COLUMN`, `WINDOW_ORDERS_BY_COLUMN`; each targets the affected output/scope and records clause evidence. Keep `DEPENDS_ON` producer → consumer for relation topology. Update consumers that require all semantic dependencies, but do not pretend control influence is direct raw-value disclosure.

### 6.5 QUALIFY and grain inference

For either an inline window expression or a resolved window alias:

```sql
SELECT tenant_id, account_id, updated_at, event_id, amount,
       ROW_NUMBER() OVER (
         PARTITION BY tenant_id, account_id
         ORDER BY updated_at DESC, event_id DESC
       ) AS rn
FROM events
QUALIFY rn = 1;
```

Infer **at most one row per `(tenant_id, account_id)`** after QUALIFY. Record `uniqueness='derived'`, exact partition columns and the QUALIFY scope. A conjunction containing `rn=1` or `rn<=1` supports the same bound; `rn=1 OR another_condition` does not. Without PARTITION BY, the result has at most one row globally, not a fabricated column PK.

Uniqueness is separate from deterministic winner selection. If ORDER BY does not prove a total order within each partition, retain the at-most-one-row guarantee but set `deterministic_selection=false`; changing tie order can change values. Do not make a nullable partition key into a declared non-null PK. Later one-to-many joins or UNION ALL invalidate/preserve keys according to relational rules. `RANK()=1`, `DENSE_RANK()=1`, `ROW_NUMBER()<=2`, nested windows and unsupported Boolean forms do not imply one row per partition.

GROUP BY ordinals and aliases must resolve to bound expressions; a string such as `'1, 2'` is not a useful physical key. Track candidate uniqueness separately from the semantic output grain and from declared warehouse constraints.

### 6.6 Sanitizer allowlists and path-sensitive taint

Replace `is_ast_pii_masked`'s existential “some matching function contains some column” test with a transfer analysis over bound expressions. Maintain source-sensitive labels per output:

- `raw_sensitive`: a sensitive value can reach output without approved transformation;
- `pseudonymized`: transformation evidence exists but the value remains linkable/sensitive;
- `redacted`: approved literal/irreversible removal under the declared policy;
- `unknown`: unsupported operation or unproven policy.

Use a small exact allowlist keyed by resolved built-in/UDF identity, accepted argument positions, parameter requirements and resulting guarantee. For example, a policy may recognize Snowflake built-in SHA2 on its data argument with a literal approved bit length as **pseudonymization**, not anonymity. MD5/HASH do not automatically mean safe PII release. A UDF whose name starts with `mask_` gets no privilege. Namespaced UDF identity and policy version must be explicitly approved. A nonempty `masking_policy` string is declaration metadata, not proof that every role sees masked data.

Evaluate each sensitive value path separately. Concatenation/arithmetic/COALESCE union their unsanitized input labels; CASE unions all reachable value branches; casting or aliasing does not sanitize. Applying an approved sanitizer to one argument only transforms the labels in that argument, not its siblings. If the analyzer cannot prove a branch unreachable, retain it. Thus:

| Expression | Required result |
|---|---|
| `customer_email || 'hash'` | raw-sensitive |
| `SHA2(customer_email,256) || customer_email` | raw-sensitive, with partial pseudonymization evidence |
| `customer_email || SHA2(account_id,256)` | raw-sensitive |
| `CASE WHEN flag THEN SHA2(customer_email,256) ELSE customer_email END` | raw-sensitive |
| approved `SHA2(customer_email,256)` | pseudonymized, not anonymous |
| unapproved `mask_custom(customer_email)` | unknown/raw-sensitive; no allowlist match |
| unconditional approved redaction literal | no raw value path; retain provenance and control influence separately |

Preserve `unmasked_pii` for compatibility as “an unsanitized raw value path exists **or analysis is unknown**,” and add structured `taint_state` / sanitizer evidence in metadata. Do not reinterpret `unmasked_pii=false` as a disclosure authorization. Sensitive source identity and control-dependency labels survive transformations. A condition on an email can leak membership even when output values are constants; report that as control influence rather than claiming raw email output.

Propagation uses a monotone worklist across bound edges. Stop sanitizer transfer only on the covered path; downstream renames still carry taint. Cycles cannot oscillate between safe/unsafe states. Restrict diagnostic output to source symbol locations and redacted expression summaries when literals may contain PII; do not echo original parser exception SQL into repair prompts.

### 6.7 `flow.py` and `delta.py` consumption

**Flow:** traverse incoming value/control edges for `direction='backward'` and outgoing edges for `forward`, rooted at the selected scoped column/metric. Require a directionally reachable `to_target` when supplied; reject incompatible endpoint/direction combinations instead of silently returning a whole warehouse neighborhood. The comparative RCA mode can explicitly compute two backward cones; record this mode separately. Topologically order the visited induced graph, exposing SCC/unknown boundaries rather than reversing an arbitrary list. Report witnesses distinguishing value transformations, row eligibility, joins and window selection.

Replace `_assess_join_fan_out_risk` with bound AST analysis. A proven many-to-one join requires an AND-conjunction that binds every parent-key column by equality to a child-side expression or constant independent of the parent row. Additional conjuncts cannot increase matches; OR, inequalities, incomplete keys and self-referential parent expressions cannot establish uniqueness. Do not accept mere key-name occurrence, `parent.id=parent.id`, or an unbound qualified token. Catalog proof remains conditional on actual uniqueness.

**Delta:** compute two memoized signatures per bound output:

```text
value_signature = H(canonical bound expression, output type/nullability,
                    ordered value dependencies and their signatures,
                    sanitizer identity/parameters/policy version)
row_signature   = H(scope operator, JOIN type and bound predicate,
                    WHERE/HAVING/QUALIFY at their phases, GROUP/DISTINCT,
                    set-operation multiplicity, window partition/order,
                    declared/derived keys and relevant upstream row signatures)
```

Canonicalization retains literal case, NULL semantics, qualified relation and role identity. Alias spellings/source locations are excluded; dependency IDs and semantic structure are included. Normalize `!=`/`<>` and safe Boolean-conjunct ordering only; avoid unproved arithmetic reassociation or volatile-function rewrites. Single-table semantic aliases must also receive a real binding map: currently [ingestor.py:943](../datagraph_slicer/ingestor.py#L943) sets it to `None` for one-table views.

Compare full dependency sets, not just intersection IDs; source additions/removals, changed FK correspondence, type/scale weakening, window tie-break changes and row-filter movement can invalidate a metric even if its text is unchanged. Emit `lineage_source_changed`, `upstream_formula_changed`, `eligibility_changed`, `grain_changed` or `sanitizer_changed` with the changed origin and affected consumers. Detect SCCs before recursive hashing; unsupported recursive semantics yield an incomplete comparison, not an equal hash. Store extractor/profile fingerprints and reject incompatible snapshots.

Reuse these edges in `impact.py` for affected consumers and in slice terminal construction. Audit `route_data_prompt` and all ownership queries for canonical IDs; do not broaden this work into a new router. Regression-check exported `compute_data_delta`, `trace_flow`, `compute_impact` and `slice_semantic_context` plus CLI aliases.

**Acceptance:** nested alias shadowing; same CTE name in nested scopes; correlated/LATERAL boundaries; ambiguous unqualified columns; ordinal CTE columns; stars from physical tables and CTEs; EXCEPT/EXCLUDE/REPLACE with PII removal/replacement; UNION ALL versus UNION; QUALIFY uniqueness and nondeterministic ties; all sanitizer cases above; forward/backward reachability; alias-only rename = no semantic delta; source swap/filter phase/key/taint change = detected drift.

## 7. Prioritized Implementation Sequence (PR-by-PR Execution Plan)

### 7.1 Scope, ownership and execution rules

The primary architect owns contracts, decomposition, review and final verification. Delegate implementation to one coding worker per coherent PR with explicit file ownership and tests; workers must preserve other contributors' changes. Use the available Terra-tier model for identity/binding, privacy, concurrency/snapshot changes, query execution isolation and compiler planning; use the available Luna-tier model for bounded documentation/fixture/serialization work after its design is fixed. User-specified runtime model names take precedence; do not silently substitute an unavailable exact model ID.

Use branches. Keep commits independently reviewable and keep historical result files unchanged. No PR may reduce a failing case to “unsupported” merely to improve a pass rate: report supported coverage separately and require the supported cases promised here. Add only tests that establish meaningful semantic contracts, not snapshots mirroring implementation text. Workers run narrow tests; the primary runs the integrated regression gate once per changed integration state.

| Order / PR | Concrete implementation checklist and owned surface | Acceptance gate | Expected benchmark delta (target, not observed result) |
|---|---|---|---|
| **PR 01 — Freeze v2 contracts and evidence** | Reconcile M01 deletion semantics; specify both M02 metrics and all dimensions; split M06 artifact track; freeze reference SQL and source/constraint manifests. Correct the literature synthesis's misattribution/overclaims. Preserve v1 fixtures/results. Files: benchmark task definitions, fixture manifests, research docs, focused tests. | Exact output contracts reviewed; all gold/reference disagreement resolved before new scores; fixture provenance and paper/version ledger present. | No model-score claim. Establish a trustworthy denominator and immutable baseline. |
| **PR 02 — Stable identity and scope foundation** | Implement E pass 1 + core pass 2: global catalog, qualified identities, direct physical dependencies, role-aware alias/CTE binding, explicit ambiguity. Update store anchor resolution and ownership lookups used by validator/slicer. Add extractor fingerprint and force rebuild of incompatible graphs. | Original probes 1–4 remain covered; split-file collision and nested-alias residuals fail before/pass after; plain legacy `CREATE VIEW` has bound dependencies; one-table source swaps retain identity. Update affected callers, fixture IDs and package/CLI tests together. | Wrong binding count becomes zero on the frozen adversarial suite. This can lower apparent historical accuracy by exposing invalid candidates; that is expected. |
| **PR 03 — Fail-closed P0 contracts and snapshots** | Token-safe SV clause accounting; nested YAML type/schema validation; bound predicate obligations reachable from requested metrics; full target/output checks; structured errors/redaction. Tighten snapshot/freshness behavior and engine compatibility, apply it to scaffold/validate CLI. Files: ingestor/validator/store/cli and tests. | Comment/string/unused-fact bypasses rejected; malformed YAML never crashes; literal-case and `!=`/`<>` controls pass; mandatory grammar never disappears; two-connection and nested snapshot tests pass; missing root/changed engine rejected. | Zero false passes for the reproduced P0 validator variants. No paid experiments yet. |
| **PR 04 — Multiset oracle and constrained witnesses** | Implement B typed contracts, fixture checks, exact/tolerant bag comparator, read-only isolated query executor, every-VQ checks, deterministic witness registry/minimizer. Save private candidate/reference artifacts. Files: migration runner plus new focused benchmark test module and fixtures. | Cross-tenant/count/grouped/duplicate/NULL/Decimal/nonfinite cases pass; constant-comment M06 fails; process deadline and external-access controls tested; all supported golds pass; every registered non-equivalent mutant has a legal witness. | Original 6/6 mutation gate preserved; expanded-suite mutation kill target 100%, equivalent-control rejection target 0%. Publish exact counts, not only percentages. |
| **PR 05 — Complete lineage, flow, delta and taint** | Implement E star modifiers, QUALIFY evidence, phase-aware control edges, sanitizer transfer, directed flow and full dependency signatures. Integrate `impact.py`/renderers with new evidence. | All §6 acceptance cases; source-swap zero-delta residual eliminated; OR/inequality join-risk false assurances eliminated; partial sanitizers retain raw taint; no sensitive diagnostic literals emitted. | Zero false-negative drift/taint results on declared supported adversarial cases; explicit unknown coverage for unsupported syntax. No claim of universal privacy verification. |
| **PR 06 — Shared graph induction and faithful rendering** | Implement A exact DP/KMB graph helper, semantic terminal closure, legacy selection provenance, FK-only planning verification, mandatory-budget contract and renderer parity. Wire `slice`/`scaffold` and both benchmark slice callers. | Tiny exhaustive optimum checks; bridge/FX/payment semantic dependencies present; deterministic output; disconnected/ambiguous/cyclic mandatory paths fail honestly; all format/budget tests. | Required-table/column recall target 100% on known terminals; omission-related mutations eliminated. Measure context reduction versus full catalog—do not promise >90%. Record p50/p95 solver time and memory by `|V|,|E|,k`. |
| **PR 07 — Grain-safe multi-fact lowering** | Implement D expression DAG, aggregate ownership, shared-parent plans, isolated fact CTEs, state rollup and `SV_MULTI_FACT_FANOUT_RISK`. Replace first-alias/one-pass lowering. Files: ingestor/validator/migration runner plus compiler tests. | Joint M02 revenue/fees with no-attempt orders, duplicate amounts, retries and tenant collisions; declaration-order invariance; ratios/AVG correct; unsupported raw cross-fact products/distinct rollups classified; reference SQL independent. | Joint multi-fact correctness target 100% on supported golden fixtures; all raw-fanout mutants rejected. Legacy scalar success alone no longer counts as M02 success. |
| **PR 08 — Four-arm runner and contamination audit** | Implement C arm constructors/CLI, identical task bytes, explicit models, isolated sessions, equal budgets, randomization, attempt artifacts, full usage and offline regrade. New v2 result path. | Stub-model tests assert prompt hashes, arm inclusions/exclusions, equal call counts/repair opportunities, deterministic ordering, no hidden feedback and complete failure records. Run 60-call SQL pilot only after offline gates. | Target zero prompt/feedback contamination findings; estimate paired arm differences with intervals. No guaranteed accuracy gain or cost reduction. |
| **PR 09 — Native parity and research holdout** | Add separately invoked Snowflake compile/result acceptance for the supported subset; add optional bounded-verifier adapter after deterministic oracle is trusted. Freeze 12-family holdout and then execute the 960-call primary matrix under a separately approved experiment budget. | Native accepted subset/results agree with the independent oracle; unsupported native features declared; bounded statuses include limits; hidden variants unseen during prompt tuning; saved candidates deterministically regrade. | Measure native-parity gap, bounded-verifier extra witness yield, holdout joint accuracy and paired cost/latency. A successful local DuckDB run alone is not deployment readiness. |

Dependencies: PR01 → PR02 → PR03; PR04 relies on the frozen contracts and can start with standalone SQL comparator tests; PR05 builds on scope binding; PR06 requires bound physical dependencies and protected rendering; PR07 requires binding plus the independent multiset oracle; PR08 requires all offline oracle/compiler gates; PR09 follows the pilot. Parallelize only genuinely disjoint write sets—these core files overlap heavily, so serial coherent PRs are safer than four simultaneous editors.

### 7.2 Required verification commands and artifacts

Retain the baseline commands and add focused suites as their modules are introduced:

```bash
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m benchmarks.run_migration_suite_bench --verify-harness
```

New test modules may separate scope/lineage, graph induction, multiset oracle, compiler lowering and ablation protocol from the currently monolithic `tests/test_datagraph_slicer.py`. Do not rename the existing regression IDs without a traceability mapping. Benchmark-only DuckDB/pytest versions belong in a reproducible test/benchmark environment; avoid forcing DuckDB or an SMT solver into the core library merely for benchmark use.

Each PR returns: changed files, semantic decisions, exact test commands/results, unresolved supported/unsupported cases, and risk/rollback notes. Root review checks callers/exports/CLI, runs the integrated gate and inspects generated artifacts. An identity/profile change invalidates caches and starts a new measurement series. Rollback is code plus graph rebuild; never reinterpret a new graph with an old extractor.

Publish these evaluator-owned artifacts for every release candidate:

- immutable source/fixture/constraint/engine manifest and benchmark-contract version;
- all 15 original regressions, named residual regressions and equivalent controls;
- mutation registry with witness IDs, constraint validity and per-mutation result;
- graph extraction/terminal/path completeness metrics, costs and algorithm labels;
- candidate artifacts, lowered SQL, expected/actual schemas and private bag diffs;
- per-arm prompt hashes/provenance, model settings, attempts, statuses and usage;
- explicit separation of offline checks, native warehouse checks, bounded proof and unsupported analysis.

### 7.3 Research execution and stopping criteria

1. **Literature ledger:** retain verified arXiv titles/versions, accessible algorithm sections and what is actually adopted. Correct `2602.07855`; label the E two-pass binder and D grain planner as proposed adaptations. Do not repeat the synthesis's broad “proves correctness” claims or transfer published accuracy figures to this repository.
2. **Oracle first:** hold all model experiments until new bypasses are rejected, equivalent controls accepted, constraints checked and all mandatory metrics jointly graded. Use mutation adequacy and independently reviewed golds to test the evaluator itself.
3. **Algorithm comparisons:** on frozen known terminals compare current two-hop behavior, all-shortest-path union, exact-small Steiner and KMB. Measure required table/column recall, join-path sufficiency, semantic completeness, serialized context size, time and memory. On small graphs compare exact/KMB costs to an exhaustive optimum. On inferred terminals report routing accuracy separately; graph completion cannot repair a missing semantic objective automatically.
4. **Lineage/taint comparisons:** use gold bound-column/control sets and metamorphic rewrites. Score precision/recall separately for value and control edges; track unknowns. For sanitizers evaluate raw-value leak detection and transformation evidence, not an unqualified “PII-safe” rate.
5. **Experiment freeze:** audit prompt bytes and isolation with stub calls, execute the pilot, investigate every infrastructure error, then freeze the held-out family definitions, primary contrasts and analysis script. Do not tune prompts against hidden witnesses.
6. **Expansion gate:** proceed to the larger matrix only if deterministic regrade, source provenance, native supported-subset checks and cost instrumentation work. Stop on newly discovered oracle false passes or hidden-feedback leakage; fix and version the benchmark before continuing. If a command/test fails twice without a new hypothesis, narrow the failure packet rather than repeatedly rerunning the suite.

Completion means a wrong binding, missing key, fan-out, dropped predicate or bag mismatch has a concrete witness or an explicit unsupported boundary; passing results state exactly what was checked. It does not mean every SQL dialect, recursive query or warehouse policy is formally verified.

**Not performed:** implementation of these workstreams, paid-model runs, live Snowflake/Cortex execution, SMT proof or large-catalog performance measurements.

**Principal risk:** the current green suite still permits incorrect migrations; this specification's performance/accuracy deltas are acceptance targets until the new oracle and controlled experiments measure them.
