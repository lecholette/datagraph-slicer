# Copyright 2026 Chris Cholette
# SPDX-License-Identifier: Apache-2.0

"""Multi-format static parser & global binder for dbt manifests, SQL ASTs (sqlglot), schema/exposure YAMLs, Cortex Analyst YAMLs, and Snowflake Semantic Views."""

from __future__ import annotations

import contextlib
import csv
from dataclasses import dataclass, field, replace
import hashlib
import io
import json
import logging
from pathlib import Path
import re
from typing import Any

from jinja2 import StrictUndefined, TemplateError
from jinja2.sandbox import SandboxedEnvironment
import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
import yaml

from .dialects import detect_sql_dialect
from .dialects.mysql import MysqlTableState, apply_mysql_ddl_to_tables, find_unindexed_foreign_keys


class DataGraphError(Exception):
    """Base error for datagraph-slicer."""


class DataGraphParseError(DataGraphError):
    """Raised when a SQL, YAML, or manifest file cannot be parsed."""


class AnchorNotFoundError(DataGraphError):
    """Raised when a requested metric, table, view, or column anchor does not exist."""

    def __init__(
        self,
        anchor: str,
        hints: list[str] | None = None,
        *,
        exact_leaf_match: str = "",
        snapshot_revision: str = "",
    ):
        self.anchor = anchor
        self.hints = hints or []
        self.exact_leaf_match = exact_leaf_match
        self.snapshot_revision = snapshot_revision
        msg = f"anchor not found: {anchor}"
        if self.exact_leaf_match:
            msg += f"\nhint: did you mean: {self.exact_leaf_match}"
        if self.hints:
            msg += f"\nhint: nearest anchors: {', '.join(self.hints[:6])}"
        super().__init__(msg)


class AmbiguousAnchorError(DataGraphError):
    """Raised when an unqualified anchor matches multiple distinct nodes."""

    def __init__(self, anchor: str, candidates: list[str]):
        self.anchor = anchor
        self.candidates = candidates
        msg = (
            f"ambiguous anchor '{anchor}' matches {len(candidates)} nodes: "
            f"{', '.join(candidates[:8])}"
        )
        super().__init__(msg)


class InvalidBudgetError(DataGraphError):
    """Raised when --max-tokens is invalid or too small for required slice metadata."""


class StaleSnapshotError(DataGraphError):
    """Raised when workspace files changed since the last sync."""


@dataclass(frozen=True)
class DataNode:
    node_id: str
    kind: str  # 'source' | 'model' | 'cte' | 'column' | 'semantic_view' | 'measure' | 'dimension' | 'exposure' | 'data_test'
    name: str
    qualified_name: str
    domain: str = ""
    layer: str = ""  # 'source' | 'staging' | 'intermediate' | 'marts' | 'semantic' | 'exposure'
    file_path: str = ""
    grain: str = ""
    primary_key: str = ""
    formula: str = ""
    critical_invariant: str = ""
    data_type: str = ""
    pii_tag: str = ""
    unmasked_pii: bool = False
    sql_text: str = ""
    filters: tuple[str, ...] = ()
    joins: tuple[str, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DataEdge:
    source_id: str  # upstream / producer or parent
    target_id: str  # downstream / consumer or child
    kind: str  # 'DEPENDS_ON' | 'JOINS_TO' | 'CONTAINS_CTE' | 'HAS_COLUMN' | 'AGGREGATES_COLUMN' | 'PROJECTS_COLUMN' | 'FILTERS_COLUMN' | 'EXPOSES' | 'DEFINES_MEASURE' | 'DEFINES_DIMENSION' | 'TESTS_DATA'
    expression: str = ""
    join_type: str = ""
    join_condition: str = ""
    predicate: str = ""
    line: int = 1


@dataclass(frozen=True)
class VerifiedQuery:
    query_id: str
    view_id: str
    metric_name: str
    question: str
    sql_query: str


@dataclass(frozen=True)
class Diagnostic:
    code: str
    file_path: str
    node_id: str
    message: str
    line: int = 1


@dataclass
class WorkspaceExtraction:
    project_name: str
    files: dict[str, tuple[str, str, int]]  # rel_path -> (sha256, kind, loc)
    nodes: dict[str, DataNode]
    edges: list[DataEdge]
    verified_queries: list[VerifiedQuery]
    diagnostics: list[Diagnostic] = field(default_factory=list)


_JINJA_CONFIG_RE = re.compile(r"\{\{\s*config\((.*?)\)\s*\}\}", re.DOTALL)
_JINJA_REF_RE = re.compile(
    r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"](?:\s*,\s*['\"]([^'\"]+)['\"])?\s*\)\s*\}\}"
)
_JINJA_SOURCE_RE = re.compile(
    r"\{\{\s*source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}"
)
_KV_RE = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*['\"]([^'\"]+)['\"]")

_PII_COLUMN_PATTERNS = re.compile(
    r"(?:\b|_)(ssn|social_security|tax_id|tin|raw_pan|card_pan|credit_card_number|"
    r"cardholder_email|personal_email|customer_email|user_email|passport_number|driver_license|bank_account_number)(?:\b|_)",
    re.IGNORECASE,
)

_SEMANTIC_VIEW_HEADER_RE = re.compile(
    r"CREATE\s+(?:OR\s+REPLACE\s+)?SEMANTIC\s+VIEW\s+([A-Za-z0-9_.]+)",
    re.IGNORECASE,
)
_AT_ANNOTATION_RE = re.compile(r"--\s*@([a-zA-Z_]+):\s*(.+)")
_AT_VQR_RE = re.compile(
    r'--\s*@verified_query\s+question="([^"]+)"(?:\s+metric="([^"]+)")?\s*\n--\s*(SELECT\s+.+)',
    re.IGNORECASE,
)


def is_pii_column_name(col_name: str) -> tuple[bool, str]:
    m = _PII_COLUMN_PATTERNS.search(col_name)
    if m:
        return True, m.group(1).lower()
    return False, ""


_APPROVED_MASK_FUNCS = frozenset(
    {
        "sha2",
        "sha256",
        "sha512",
        "md5",
        "hash",
        "hmac_sha256",
        "mask_pii",
        "mask_email",
        "mask_ssn",
        "redact_pii",
        "tokenize_pii",
        "anonymize",
    }
)
_QUALIFIED_MASKING_POLICY_RE = re.compile(
    r"^(?:MASKING\s+POLICY\s+)?[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)+$",
    re.IGNORECASE,
)


def _is_masking_func_node(node: exp.Expression) -> bool:
    if isinstance(node, exp.Anonymous):
        fn_name = str(node.name or "").strip().lower()
        return fn_name in _APPROVED_MASK_FUNCS
    if isinstance(node, exp.Func):
        fn_name = str(node.sql_name() or getattr(node, "name", "") or type(node).__name__).strip().lower()
        return fn_name in _APPROVED_MASK_FUNCS
    return False


def is_ast_pii_masked(expr_sql: str, masking_policy: str = "") -> bool:
    """Verify path-sensitively whether every PII column occurrence in expr_sql is enclosed inside an approved AST hash/mask function call or governed by a qualified Snowflake masking policy."""
    if isinstance(masking_policy, str) and _QUALIFIED_MASKING_POLICY_RE.match(masking_policy.strip()):
        return True
    try:
        ast = sqlglot.parse_one(expr_sql, read="snowflake")
    except SqlglotError:
        return False
    if ast is None:
        return False

    all_cols = [c for c in ast.find_all(exp.Column) if c.name]
    if not all_cols:
        return False

    pii_cols = [c for c in all_cols if is_pii_column_name(c.name)[0]]
    target_cols = pii_cols if pii_cols else all_cols

    for col_node in target_cols:
        enclosed_by_sanitizer = False
        curr: exp.Expression | None = col_node.parent
        while curr is not None:
            if _is_masking_func_node(curr):
                enclosed_by_sanitizer = True
                break
            curr = curr.parent
        if not enclosed_by_sanitizer:
            return False
    return True


def classify_formula_additivity(formula: str) -> tuple[str, list[str]]:
    """Classify measure additivity ('additive', 'semi_additive', 'non_additive') and derive invariants."""
    try:
        ast = sqlglot.parse_one(formula, read="snowflake")
    except SqlglotError:
        return "unknown", []

    derived_invariants: list[str] = []
    has_div = isinstance(ast, exp.Div) or any(isinstance(n, exp.Div) for n in ast.walk())
    aggs = [
        n
        for n in ast.walk()
        if isinstance(n, (exp.AggFunc, exp.Sum, exp.Avg, exp.Count, exp.Min, exp.Max))
    ]
    has_avg = any(isinstance(n, exp.Avg) for n in aggs)
    has_distinct = any(
        isinstance(n, exp.Count) and isinstance(n.this, exp.Distinct) for n in aggs
    ) or "count(distinct" in formula.lower()
    has_min_max = any(isinstance(n, (exp.Min, exp.Max)) for n in aggs)

    if has_div and len(aggs) >= 2:
        derived_invariants.append(
            f"derived:ratio_of_aggregates:Recompute {formula} at the query grain; never SUM or AVG pre-aggregated ratios."
        )
        return "non_additive", derived_invariants
    if has_distinct:
        derived_invariants.append(
            "derived:distinct_count:COUNT(DISTINCT) is non-additive across dimensions; recompute over raw entity keys."
        )
        return "non_additive", derived_invariants
    if has_avg:
        derived_invariants.append(
            "derived:average:AVG is non-additive across unequal cohorts; weight by denominator or recompute SUM/COUNT."
        )
        return "non_additive", derived_invariants
    if has_min_max:
        return "semi_additive", derived_invariants
    if aggs:
        return "additive", derived_invariants
    return "unknown", derived_invariants


def normalize_sql_expr_alias_independent(
    sql_expr: str,
    alias_map: dict[str, str] | None = None,
) -> str:
    """Normalize a SQL expression or predicate, binding table aliases to canonical relation names when known."""
    try:
        ast = sqlglot.parse_one(sql_expr, read="snowflake")
        for col in ast.find_all(exp.Column):
            if col.table and alias_map:
                bound_tbl = alias_map.get(col.table.lower())
                if bound_tbl:
                    col.set("table", exp.to_identifier(bound_tbl))
                else:
                    col.set("table", None)
            else:
                col.set("table", None)
        return ast.sql(dialect="snowflake")
    except SqlglotError:
        return " ".join(sql_expr.split())


def _render_dbt_sql_sandboxed(
    sql_text: str,
    model_name: str = "this_model",
    project_vars: dict[str, Any] | None = None,
    semantic_context: bool = False,
) -> tuple[str, list[str], list[tuple[str, str]], dict[str, str], str]:
    """Render dbt SQL using Jinja2 SandboxedEnvironment with regex fallback if opaque macros appear."""
    cfg: dict[str, str] = {}
    refs: list[str] = []
    sources: list[tuple[str, str]] = []
    p_vars = project_vars or {}

    def _ref(*args: str) -> str:
        target = args[-1] if args else ""
        if target and target not in refs:
            refs.append(target)
        return target

    def _source(src_name: str, tbl_name: str) -> str:
        pair = (str(src_name), str(tbl_name))
        if pair not in sources:
            sources.append(pair)
        return f"{src_name}__{tbl_name}"

    def _config(**kwargs: Any) -> str:
        for k, v in kwargs.items():
            cfg[str(k)] = str(v) if not isinstance(v, (list, dict)) else json.dumps(v)
        return ""

    def _var(name: str, default: Any = "") -> Any:
        return p_vars.get(name, default)

    env = SandboxedEnvironment(undefined=StrictUndefined)
    try:
        tmpl = env.from_string(sql_text)
        semantic_globals = ({
            "ai_assets_location": lambda *_args, **_kwargs: ("__TARGET_DB__", "__TARGET_SCHEMA__"),
            # Only the grant-generation macro is omitted; it does not define the view.
            "ai_assets_grants": lambda *_args, **_kwargs: "",
        } if semantic_context else {})
        rendered = tmpl.render(
            ref=_ref,
            source=_source,
            config=_config,
            var=_var,
            is_incremental=lambda: False,
            this=model_name,
            target=({"name": "static", "schema": "__TARGET_SCHEMA__", "database": "__TARGET_DB__"}
                    if semantic_context else {"name": "static", "schema": "public"}),
            **semantic_globals,
        )
        return rendered.strip(), refs, sources, cfg, "rendered"
    except (TemplateError, ValueError, TypeError):
        # Fallback regex extraction for opaque Jinja templates
        for match in _JINJA_CONFIG_RE.finditer(sql_text):
            for k, v in _KV_RE.findall(match.group(1)):
                cfg[k] = v

        def _repl_ref(m: re.Match[str]) -> str:
            t = m.group(2) or m.group(1)
            if t not in refs:
                refs.append(t)
            return t

        def _repl_src(m: re.Match[str]) -> str:
            s, t = m.group(1), m.group(2)
            if (s, t) not in sources:
                sources.append((s, t))
            return f"{s}__{t}"

        cleaned = _JINJA_CONFIG_RE.sub("", sql_text)
        cleaned = _JINJA_REF_RE.sub(_repl_ref, cleaned)
        cleaned = _JINJA_SOURCE_RE.sub(_repl_src, cleaned)
        cleaned = re.sub(r"\{\{.*?\}\}", "1", cleaned, flags=re.DOTALL)
        cleaned = re.sub(r"\{%.*?%\}", "", cleaned, flags=re.DOTALL)
        return cleaned.strip(), refs, sources, cfg, "opaque"


def _infer_layer(rel_path: str, schema: str = "", config_schema: str = "") -> str:
    combined = f"{rel_path} {schema} {config_schema}".lower()
    if "semantic" in combined or "sv_" in combined:
        return "semantic"
    if "staging" in combined or "stg_" in combined:
        return "staging"
    if "intermediate" in combined or "int_" in combined:
        return "intermediate"
    if "mart" in combined or "fact_" in combined or "dim_" in combined or "base_" in combined:
        return "marts"
    return "marts"


def _extract_select_ast_details(
    select_expr: exp.Expression,
) -> tuple[list[tuple[str, str, list[str], bool]], list[str], list[tuple[str, str, str]], str, bool]:
    """Extract (projections, where_filters, joins, group_by_grain, has_star) from a SELECT AST."""
    alias_to_table: dict[str, str] = {}
    direct_tables: list[exp.Table] = []
    from_clause = select_expr.args.get("from") or select_expr.args.get("from_")
    if from_clause is not None and isinstance(from_clause.this, exp.Table):
        direct_tables.append(from_clause.this)
    for j_node in select_expr.args.get("joins") or []:
        if isinstance(j_node.this, exp.Table):
            direct_tables.append(j_node.this)
    if not direct_tables:
        for tbl_node in select_expr.find_all(exp.Table):
            if tbl_node.find_ancestor(exp.Select) is select_expr:
                direct_tables.append(tbl_node)

    for tbl_node in direct_tables:
        t_name = str(tbl_node.name or "").strip()
        t_alias = str(tbl_node.alias or "").strip()
        if t_name:
            alias_to_table[t_name.lower()] = t_name
            if t_alias:
                alias_to_table[t_alias.lower()] = t_name

    projections: list[tuple[str, str, list[str], bool]] = []
    has_star = False
    for proj in select_expr.expressions:
        if isinstance(proj, exp.Star) or (isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star)):
            has_star = True
            projections.append(("*", "*", [], False))
            continue
        alias = proj.alias_or_name
        if not alias:
            continue
        expr_sql = (
            proj.this.sql(dialect="snowflake")
            if isinstance(proj, exp.Alias)
            else proj.sql(dialect="snowflake")
        )
        referenced_cols: list[str] = []
        for col in proj.find_all(exp.Column):
            col_name = col.name
            if not col_name:
                continue
            col_tbl = str(col.table or "").strip()
            if col_tbl:
                resolved_tbl = alias_to_table.get(col_tbl.lower(), col_tbl)
                qual_ref = f"{resolved_tbl}.{col_name}"
            else:
                qual_ref = col_name
            if qual_ref not in referenced_cols:
                referenced_cols.append(qual_ref)
        is_agg = any(
            isinstance(node, (exp.AggFunc, exp.Sum, exp.Avg, exp.Count, exp.Min, exp.Max))
            for node in proj.walk()
        )
        projections.append((alias, expr_sql, referenced_cols, is_agg))

    where_filters: list[str] = []
    for clause_key in ("where", "having", "qualify"):
        clause_node = select_expr.args.get(clause_key)
        if clause_node is not None and getattr(clause_node, "this", None) is not None:
            stack = [clause_node.this]
            clauses: list[exp.Expression] = []
            while stack:
                curr = stack.pop()
                if isinstance(curr, exp.And):
                    if curr.right is not None:
                        stack.append(curr.right)
                    if curr.left is not None:
                        stack.append(curr.left)
                else:
                    clauses.append(curr)
            for clause in clauses:
                where_filters.append(clause.sql(dialect="snowflake"))

    joins: list[tuple[str, str, str]] = []
    for join_node in select_expr.find_all(exp.Join):
        join_kind = " ".join(p for p in (join_node.side, join_node.kind, "JOIN") if p).strip()
        target_tbl = join_node.this.sql(dialect="snowflake") if join_node.this else ""
        on_cond = join_node.args.get("on")
        on_sql = on_cond.sql(dialect="snowflake") if on_cond is not None else ""
        joins.append((join_kind, target_tbl, on_sql))

    group_node = select_expr.args.get("group")
    grain_cols: list[str] = []
    if isinstance(group_node, exp.Group):
        for g_expr in group_node.expressions:
            grain_cols.append(normalize_sql_expr_alias_independent(g_expr.sql(dialect="snowflake")))

    return projections, where_filters, joins, ", ".join(grain_cols), has_star


_CTE_DECL_RE = re.compile(r"(?:\bwith|,)\s*([A-Za-z_]\w*)\s+as\s*\(", re.IGNORECASE)
_JINJA_PROJECTION_RE = re.compile(r"\}\}[^\n]*?\bas\s+[\"`]?([A-Za-z_]\w*)", re.IGNORECASE)


def _outer_selects(parsed: exp.Expr) -> list[exp.Select]:
    """The SELECTs whose projections form the query's output (both sides of a UNION)."""
    if isinstance(parsed, exp.Select):
        return [parsed]
    if isinstance(parsed, exp.SetOperation):
        return [*_outer_selects(parsed.left), *_outer_selects(parsed.right)]
    found = parsed.find(exp.Select)
    return [found] if isinstance(found, exp.Select) else []


def _wildcard_output_sources(parsed: exp.Expr, cte_selects: dict[str, exp.Select]) -> list[str]:
    """External relations whose columns reach the model output only through ``SELECT *``.

    Follows stars from the outer projection through local CTEs; a star over an external
    relation means its columns are unknown at parse time.
    """
    memo: dict[str, list[str]] = {}

    def roots(select: exp.Select, seen: frozenset[str]) -> list[str]:
        # Only relations in this SELECT's own FROM/JOINs (not those inside its WITH clause).
        sources = [select.args.get("from_") or select.args.get("from"), *(select.args.get("joins") or [])]
        tables = [t for src in sources if src is not None for t in src.find_all(exp.Table) if t.name]
        by_alias = {t.alias_or_name.lower(): t.name for t in tables}
        out: list[str] = []
        for proj in select.expressions:
            if isinstance(proj, exp.Star):
                targets = [t.name for t in tables]
            elif isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star):
                qual = str(proj.table or "").lower()
                targets = [by_alias.get(qual, qual)] if qual else []
            else:
                continue
            for name in targets:
                key = name.lower()
                if key in cte_selects:
                    if key in seen:
                        continue
                    if key not in memo:
                        memo[key] = roots(cte_selects[key], seen | {key})
                    out.extend(memo[key])
                else:
                    out.append(name)
        return out

    result: list[str] = []
    for sel in _outer_selects(parsed):
        result.extend(roots(sel, frozenset()))
    return list(dict.fromkeys(result))


def parse_sql_model_ast(
    model_id: str,
    model_name: str,
    rel_path: str,
    raw_sql: str,
    project_name: str,
    default_grain: str = "",
    default_pk: str = "",
    schema_meta: dict[str, Any] | None = None,
) -> tuple[DataNode, list[DataNode], list[DataEdge], list[str], list[tuple[str, str]], list[Diagnostic]]:
    """Parse a dbt/SQL model into a model DataNode, CTE/column DataNodes, DataEdges, and Diagnostics."""
    clean_sql, refs, sources, cfg, ingest_mode = _render_dbt_sql_sandboxed(raw_sql, model_name=model_name)
    layer = _infer_layer(rel_path, cfg.get("schema", ""), (schema_meta or {}).get("layer", ""))

    grain_source = "unknown"
    grain = default_grain or cfg.get("grain", "") or (schema_meta or {}).get("grain", "")
    pk = default_pk or cfg.get("unique_key", "") or (schema_meta or {}).get("primary_key", "")
    if pk or grain:
        grain_source = "declared_pk"

    cte_nodes: list[DataNode] = []
    col_nodes: list[DataNode] = []
    edges: list[DataEdge] = []
    diagnostics: list[Diagnostic] = []
    all_filters: list[str] = []
    scoped_filters: list[str] = []
    all_joins: list[str] = []
    cte_columns_map: dict[str, list[tuple[str, str, list[str], bool]]] = {}

    if ingest_mode == "opaque":
        diagnostics.append(
            Diagnostic(
                code="jinja_opaque",
                file_path=rel_path,
                node_id=model_id,
                message=f"Model {model_name} uses unresolvable Jinja macros; extracted fallback regex lineage.",
            )
        )

    try:
        parsed = sqlglot.parse_one(clean_sql, read="snowflake")
    except SqlglotError as exc:
        parsed = None
        diagnostics.append(
            Diagnostic(
                code="sql_parse_error",
                file_path=rel_path,
                node_id=model_id,
                message=str(exc),
            )
        )

    if parsed is not None:
        for cte in parsed.find_all(exp.CTE):
            cte_name = cte.alias_or_name
            if not cte_name:
                continue
            cte_id = f"cte:{model_name}.{cte_name}"
            cte_select = cte.this if isinstance(cte.this, exp.Select) else cte.this.find(exp.Select)
            if not isinstance(cte_select, exp.Select):
                continue
            projs, w_filters, j_list, g_grain, has_star = _extract_select_ast_details(cte_select)
            # Expand SELECT * from earlier CTEs in the same model (e.g. unioned_ledger)
            expanded_projs: list[tuple[str, str, list[str], bool]] = []
            for alias, expr_sql, ref_cols, is_agg in projs:
                if alias == "*":
                    for tbl_node in cte.this.find_all(exp.Table):
                        t_name = tbl_node.name.lower()
                        if t_name in cte_columns_map:
                            for p_alias, p_expr, p_refs, p_agg in cte_columns_map[t_name]:
                                if not any(x[0] == p_alias for x in expanded_projs):
                                    expanded_projs.append((p_alias, p_expr, p_refs, p_agg))
                else:
                    expanded_projs.append((alias, expr_sql, ref_cols, is_agg))
            cte_columns_map[cte_name.lower()] = expanded_projs

            for wf in w_filters:
                if wf not in all_filters:
                    all_filters.append(wf)
                scoped_wf = f"[{cte_name}] {wf}"
                if scoped_wf not in scoped_filters:
                    scoped_filters.append(scoped_wf)
            join_strs = [f"{jk} {jt} ON {jc}".strip() for jk, jt, jc in j_list]
            for js in join_strs:
                if js not in all_joins:
                    all_joins.append(js)

            norm_preds = sorted(normalize_sql_expr_alias_independent(wf) for wf in w_filters)
            cte_fp = hashlib.sha256(
                json.dumps({"preds": norm_preds, "grain": g_grain}, sort_keys=True).encode("utf-8")
            ).hexdigest()[:16]

            cte_node = DataNode(
                node_id=cte_id,
                kind="cte",
                name=cte_name,
                qualified_name=f"{model_name}.{cte_name}",
                layer=layer,
                file_path=rel_path,
                grain=g_grain,
                sql_text=cte.this.sql(dialect="snowflake"),
                filters=tuple(w_filters),
                joins=tuple(join_strs),
                metadata={
                    "parent_model": model_id,
                    "projections": expanded_projs,
                    "has_star": has_star,
                    "fp_rows": cte_fp,
                },
            )
            cte_nodes.append(cte_node)
            edges.append(
                DataEdge(
                    source_id=cte_id,
                    target_id=model_id,
                    kind="CONTAINS_CTE",
                    predicate="; ".join(w_filters),
                    join_condition="; ".join(join_strs),
                )
            )
            for jk, jt, jc in j_list:
                edges.append(
                    DataEdge(
                        source_id=cte_id,
                        target_id=f"table_ref:{jt.split()[0]}",
                        kind="JOINS_TO",
                        join_type=jk,
                        join_condition=jc,
                    )
                )

        top_select = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
        if isinstance(top_select, exp.Select):
            projs, w_filters, j_list, g_grain, has_star = _extract_select_ast_details(top_select)
            if not grain and g_grain:
                grain = g_grain
                grain_source = "group_by"
            for wf in w_filters:
                if wf not in all_filters:
                    all_filters.append(wf)
                if wf not in scoped_filters:
                    scoped_filters.append(wf)
            for jk, jt, jc in j_list:
                js = f"{jk} {jt} ON {jc}".strip()
                if js not in all_joins:
                    all_joins.append(js)

            # Expand SELECT * if top-level SELECT reads from a local CTE, and resolve CTE pass-throughs
            final_projs: list[tuple[str, str, list[str], bool]] = []
            for alias, expr_sql, ref_cols, is_agg in projs:
                if alias == "*":
                    for tbl_node in top_select.find_all(exp.Table):
                        t_name = tbl_node.name.lower()
                        if t_name in cte_columns_map:
                            for p_alias, p_expr, p_refs, p_agg in cte_columns_map[t_name]:
                                if not any(x[0] == p_alias for x in final_projs):
                                    final_projs.append((p_alias, p_expr, p_refs, p_agg))
                else:
                    resolved_expr = expr_sql
                    resolved_refs = list(ref_cols)
                    resolved_agg = is_agg
                    if expr_sql.split(".")[-1].lower() == alias.lower():
                        for cte_projs in reversed(list(cte_columns_map.values())):
                            matched = next(
                                (cp for cp in cte_projs if cp[0].lower() == alias.lower()),
                                None,
                            )
                            if matched:
                                if matched[1].split(".")[-1].lower() != alias.lower():
                                    resolved_expr = matched[1]
                                for r_c in matched[2]:
                                    if r_c not in resolved_refs:
                                        resolved_refs.append(r_c)
                                resolved_agg = resolved_agg or matched[3]
                                break
                    # Strip local CTE qualifiers from resolved_refs and drop self-references when upstream refs exist
                    cleaned_refs: list[str] = []
                    for r_c in resolved_refs:
                        if "." in r_c and r_c.split(".", 1)[0].lower() in cte_columns_map:
                            stripped = r_c.split(".", 1)[1]
                        else:
                            stripped = r_c
                        if stripped not in cleaned_refs:
                            cleaned_refs.append(stripped)
                    non_self_refs = [r_c for r_c in cleaned_refs if r_c.lower() != alias.lower()]
                    resolved_refs = non_self_refs if non_self_refs else cleaned_refs
                    final_projs.append((alias, resolved_expr, resolved_refs, resolved_agg))

            cols_meta = (schema_meta or {}).get("columns_meta", {})
            for alias, expr_sql, ref_cols, is_agg in final_projs:
                if alias == "*":
                    continue
                col_id = f"col:{model_name}.{alias}"
                c_meta = cols_meta.get(alias, {}) if isinstance(cols_meta, dict) else {}
                declared_pii = bool((c_meta.get("meta") or {}).get("pii"))
                mask_policy = str((c_meta.get("meta") or {}).get("masking_policy") or "")
                is_pii, pii_tag = is_pii_column_name(alias)
                if not is_pii:
                    for rc in ref_cols:
                        rc_pii, rc_tag = is_pii_column_name(rc.split(".")[-1])
                        if rc_pii:
                            is_pii = True
                            pii_tag = rc_tag
                            break
                if declared_pii and not is_pii:
                    is_pii = True
                    pii_tag = str((c_meta.get("meta") or {}).get("pii_type") or "declared_pii")
                is_masked = is_ast_pii_masked(expr_sql, mask_policy)
                norm_expr = normalize_sql_expr_alias_independent(expr_sql)
                col_fp = hashlib.sha256(
                    f"{norm_expr}|{is_agg}".encode("utf-8")
                ).hexdigest()[:16]

                col_node = DataNode(
                    node_id=col_id,
                    kind="column",
                    name=alias,
                    qualified_name=f"{model_name}.{alias}",
                    layer=layer,
                    file_path=rel_path,
                    formula=expr_sql,
                    data_type=str(c_meta.get("data_type", "")),
                    pii_tag=pii_tag if is_pii else "",
                    unmasked_pii=bool(is_pii and not is_masked),
                    filters=tuple(all_filters),
                    joins=tuple(all_joins),
                    metadata={
                        "parent_model": model_id,
                        "referenced_columns": ref_cols,
                        "is_agg": is_agg,
                        "expr_norm": norm_expr,
                        "local_hash": col_fp,
                        "masking_policy": mask_policy,
                    },
                )
                col_nodes.append(col_node)
                edges.append(
                    DataEdge(
                        source_id=model_id,
                        target_id=col_id,
                        kind="HAS_COLUMN",
                        expression=expr_sql,
                        predicate="; ".join(all_filters),
                    )
                )
                for src_col in ref_cols:
                    edges.append(
                        DataEdge(
                            source_id=f"col_ref:{src_col}",
                            target_id=col_id,
                            kind="AGGREGATES_COLUMN" if is_agg else "PROJECTS_COLUMN",
                            expression=expr_sql,
                            predicate="; ".join(all_filters),
                        )
                    )

    norm_all_preds = sorted(normalize_sql_expr_alias_independent(wf) for wf in all_filters)
    model_fp_rows = hashlib.sha256(
        json.dumps({"preds": norm_all_preds, "grain": grain}, sort_keys=True).encode("utf-8")
    ).hexdigest()[:16]

    limit_invariants = _detect_nondeterministic_limit_invariants(parsed, model_name, pk)
    meta_out = dict(schema_meta or {})
    meta_out["ingest_mode"] = ingest_mode
    if parsed is not None:
        cte_selects: dict[str, exp.Select] = {}
        for cte in parsed.find_all(exp.CTE):
            sel = cte.this if isinstance(cte.this, exp.Select) else cte.this.find(exp.Select)
            if cte.alias_or_name and isinstance(sel, exp.Select):
                cte_selects[cte.alias_or_name.lower()] = sel
        meta_out["wildcard_sources"] = _wildcard_output_sources(parsed, cte_selects)
        # Relations named directly in SQL (not via ref()/source()); bound or reported at global bind.
        accounted = (
            {r.lower() for r in refs}
            | {f"{a}__{b}".lower() for a, b in sources}
            | {model_name.lower()}
            | {c.alias_or_name.lower() for c in parsed.find_all(exp.CTE) if c.alias_or_name}
            # CTEs whose body was Jinja do not always survive the fallback parse as exp.CTE.
            | {m.lower() for m in _CTE_DECL_RE.findall(raw_sql)}
        )
        table_aliases = {str(t.alias).lower() for t in parsed.find_all(exp.Table) if t.alias}
        physical: list[str] = []
        for tbl in parsed.find_all(exp.Table):
            leaf = str(tbl.name or "").strip()
            if not leaf or leaf.lower() in cte_selects or leaf.lower() in accounted:
                continue
            # `FROM t, t.array_col` (implicit UNNEST) qualifies by a local alias, not a schema.
            if str(tbl.db or "").lower() in accounted | table_aliases and not tbl.catalog:
                continue
            qualified = ".".join(p for p in (str(tbl.catalog or ""), str(tbl.db or ""), leaf) if p)
            if qualified not in physical:
                physical.append(qualified)
        meta_out["physical_relations"] = physical
    if ingest_mode == "opaque":
        projected = {c.name.lower() for c in col_nodes}
        meta_out["jinja_columns"] = [
            a for a in dict.fromkeys(_JINJA_PROJECTION_RE.findall(raw_sql)) if a.lower() in projected
        ]
    # A fallback render or wildcard can yield useful columns, but not a complete schema.
    selects = list(parsed.find_all(exp.Select)) if parsed is not None else []
    meta_out["schema_complete"] = bool(selects) and ingest_mode == "rendered" and all(
        not isinstance(p, exp.Star)
        and not (isinstance(p, exp.Column) and isinstance(p.this, exp.Star))
        and bool(p.alias_or_name)
        for select in selects for p in select.expressions
    )
    meta_out["grain_source"] = grain_source
    meta_out["fp_rows"] = model_fp_rows
    meta_out["norm_filters"] = norm_all_preds
    if scoped_filters:
        meta_out["scoped_filters"] = scoped_filters
    if limit_invariants:
        meta_out["has_limit_clause"] = True
        existing_invs = list(meta_out.get("derived_invariants") or [])
        meta_out["derived_invariants"] = existing_invs + limit_invariants

    model_node = DataNode(
        node_id=model_id,
        kind="model",
        name=model_name,
        qualified_name=f"{project_name}.{model_name}",
        layer=layer,
        file_path=rel_path,
        grain=grain,
        primary_key=pk,
        sql_text=raw_sql,
        filters=tuple(all_filters),
        joins=tuple(all_joins),
        metadata=meta_out,
    )
    return model_node, [*cte_nodes, *col_nodes], edges, refs, sources, diagnostics


def _detect_nondeterministic_limit_invariants(
    parsed: exp.Expression | None,
    model_name: str,
    pk: str,
) -> list[str]:
    """Detect SELECT/CTE clauses with ORDER BY ... LIMIT N that lack a unique tie-breaker column."""
    if parsed is None:
        return []
    pk_tokens = {c.strip().lower() for c in pk.split(",") if c.strip()}
    invariants: list[str] = []
    for sel in parsed.find_all(exp.Select):
        limit_node = sel.args.get("limit")
        order_node = sel.args.get("order")
        if not (isinstance(limit_node, exp.Limit) and isinstance(order_node, exp.Order)):
            continue
        order_cols = [c.name.lower() for c in order_node.find_all(exp.Column) if c.name]
        has_unique_tiebreaker = any(
            oc.endswith("_id") or oc in pk_tokens for oc in order_cols
        )
        if not has_unique_tiebreaker:
            order_sql = order_node.sql(dialect="snowflake")
            limit_sql = limit_node.sql(dialect="snowflake")
            invariants.append(
                f"derived:nondeterministic_limit:Model {model_name} uses {order_sql} {limit_sql} without a unique tie-breaker column."
            )
    return invariants


def _split_top_level_commas(section_body: str) -> list[str]:
    items: list[str] = []
    buf: list[str] = []
    depth = 0
    in_quote = False
    i = 0
    while i < len(section_body):
        ch = section_body[i]
        if ch == "'" and (i == 0 or section_body[i - 1] != "\\"):
            in_quote = not in_quote
            buf.append(ch)
        elif not in_quote:
            if ch == "(":
                depth += 1
                buf.append(ch)
            elif ch == ")":
                depth = max(0, depth - 1)
                buf.append(ch)
            elif ch == "," and depth == 0:
                item = "".join(buf).strip()
                if item:
                    items.append(item)
                buf = []
            else:
                buf.append(ch)
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        items.append(tail)
    return items


def _extract_balanced_block(text: str, keyword: str) -> str:
    pattern = re.compile(rf"\b{keyword}\s*\(", re.IGNORECASE)
    m = pattern.search(text)
    if not m:
        return ""
    start = m.end()
    depth = 1
    in_quote = False
    i = start
    while i < len(text) and depth > 0:
        ch = text[i]
        if ch == "'" and (i == 0 or text[i - 1] != "\\"):
            in_quote = not in_quote
        elif not in_quote:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return text[start:i]
        i += 1
    return text[start:]


def _sql_code_mask(text: str) -> str:
    """Mask comments and quoted strings, preserving positions and statement delimiters."""
    out = list(text)
    i = 0
    state = "code"
    while i < len(text):
        ch = text[i]
        pair = text[i:i + 2]
        if state == "code":
            if pair == "$$":
                state = "dollar"
                out[i:i + 2] = "  "
                i += 2
                continue
            if pair in ("--", "/*"):
                state = "line" if pair == "--" else "block"
                out[i:i + 2] = "  "
                i += 2
                continue
            if ch == "'":
                state = "string"
                out[i] = " "
        elif state == "dollar":
            if pair == "$$":
                out[i:i + 2] = "  "
                state = "code"
                i += 2
                continue
            if ch != "\n":
                out[i] = " "
        elif state == "line":
            if ch == "\n":
                state = "code"
            else:
                out[i] = " "
        elif state == "block":
            if pair == "*/":
                out[i:i + 2] = "  "
                state = "code"
                i += 2
                continue
            if ch != "\n":
                out[i] = " "
        else:
            out[i] = " "
            if pair == "''":
                out[i:i + 2] = "  "
                i += 2
                continue
            if ch == "'":
                state = "code"
        i += 1
    return "".join(out)


def _native_verified_queries(sql: str) -> tuple[list[tuple[str, str]], int]:
    """Read native AI_VERIFIED_QUERIES without interpreting SQL inside literals."""
    mask = _sql_code_mask(sql)
    match = re.search(r"\bAI_VERIFIED_QUERIES\s*\(", mask, re.IGNORECASE)
    if not match:
        return [], 0
    start = match.end()
    depth = 1
    boundaries = [start]
    end = None
    for pos in range(start, len(mask)):
        char = mask[pos]
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                end = pos
                break
        elif char == "," and depth == 1:
            boundaries.append(pos + 1)
    if end is None:
        return [], 1
    boundaries.append(end + 1)
    queries: list[tuple[str, str]] = []
    incomplete = 0
    literal = re.compile(r"\s*(?:'((?:[^']|'')*)'|\$\$(.*?)\$\$)", re.DOTALL)
    for left, right in zip(boundaries, boundaries[1:]):
        entry = sql[left:right].rstrip(", ")
        entry_mask = _sql_code_mask(entry)
        if not entry_mask.strip():
            continue
        fields = {}
        for field in ("QUESTION", "SQL"):
            field_match = re.search(rf"\b{field}\b", entry_mask, re.IGNORECASE)
            value = literal.match(entry, field_match.end()) if field_match else None
            if value:
                fields[field] = (value.group(1).replace("''", "'") if value.group(1) is not None else value.group(2))
        if fields.get("QUESTION") and fields.get("SQL"):
            queries.append((fields["QUESTION"].strip(), fields["SQL"].strip()))
        else:
            incomplete += 1
    return queries, incomplete


def semantic_view_statements(raw_sql: str) -> tuple[list[str], str]:
    """Extract real semantic statements, rendering supported dbt templates conservatively.

    Symbolic target locations are not deployment resolution. Opaque Jinja is not
    guessed: callers must report it rather than indexing fabricated identifiers.
    """
    templated = "{{" in raw_sql or "{%" in raw_sql
    if templated:
        rendered, _, _, _, mode = _render_dbt_sql_sandboxed(raw_sql, semantic_context=True)
        if mode != "rendered":
            return [], "opaque"
    else:
        rendered, mode = raw_sql, "literal"
    mask = _sql_code_mask(rendered)
    statements = []
    for match in _SEMANTIC_VIEW_HEADER_RE.finditer(mask):
        # A header in a prior statement's text or string cannot create a view.
        end = mask.find(";", match.end())
        statements.append(rendered[match.start():end if end >= 0 else len(rendered)])
    return statements, mode


def helper_view_statements(raw_sql: str) -> list[tuple[str, str]]:
    """Extract ordinary CREATE VIEW ... AS queries in a semantic-view file.

    Locations and refs are rendered with the same bounded static context as the
    semantic view. Opaque templates are deliberately not guessed.
    """
    if "{{" in raw_sql or "{%" in raw_sql:
        rendered, _, _, _, mode = _render_dbt_sql_sandboxed(raw_sql, semantic_context=True)
        if mode != "rendered":
            return []
    else:
        rendered = raw_sql
    mask = _sql_code_mask(rendered)
    pattern = re.compile(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+([A-Za-z0-9_.]+)\s+AS\s+", re.IGNORECASE)
    results = []
    for match in pattern.finditer(mask):
        end = mask.find(";", match.end())
        results.append((match.group(1), rendered[match.end():end if end >= 0 else len(rendered)].strip()))
    return results


def parse_semantic_view_sql(
    rel_path: str,
    raw_sql: str,
) -> tuple[DataNode | None, list[DataNode], list[DataEdge], list[VerifiedQuery]]:
    """Parse a Snowflake CREATE SEMANTIC VIEW .sql file into nodes, edges, and verified queries."""
    original_sql = raw_sql
    statements, _ = semantic_view_statements(raw_sql)
    if not statements:
        return None, [], [], []
    # The public parser returns one view; indexing handles each statement separately.
    raw_sql = statements[0]
    header_match = _SEMANTIC_VIEW_HEADER_RE.search(_sql_code_mask(raw_sql))
    if not header_match:
        return None, [], [], []

    view_name = header_match.group(1).split(".")[-1]
    view_id = f"semantic_view:{view_name}"

    annotations: dict[str, list[str]] = {}
    for k, v in _AT_ANNOTATION_RE.findall(original_sql if len(statements) == 1 else raw_sql):
        annotations.setdefault(k.lower(), []).append(v.strip())

    domain = (annotations.get("domain") or ["general"])[0]
    grain = (annotations.get("grain") or [""])[0]

    upstream_tables: list[tuple[str, str]] = []
    for up_spec in annotations.get("upstream_table", []):
        m_up = re.match(r"([A-Za-z0-9_.]+)(?:\s*\(key:\s*([^)]+)\))?", up_spec)
        if m_up:
            upstream_tables.append((m_up.group(1).split(".")[-1], (m_up.group(2) or "").strip()))

    tables_block = _extract_balanced_block(raw_sql, "TABLES")
    table_aliases: dict[str, dict[str, Any]] = {}
    for entry in _split_top_level_commas(tables_block):
        m_tbl = re.search(
            r"([A-Za-z0-9_]+)\s+AS\s+([A-Za-z0-9_.]+)(?:.*?PRIMARY\s+KEY\s*\(([^)]+)\))?",
            entry,
            re.IGNORECASE | re.DOTALL,
        )
        if m_tbl:
            alias, full_tbl, pk_cols = m_tbl.group(1).strip(), m_tbl.group(2).strip(), (m_tbl.group(3) or "").strip()
            short_tbl = full_tbl.split(".")[-1]
            pk_list = [re.sub(r"\b(?:ASC|DESC)\b", "", c, flags=re.IGNORECASE).strip() for c in pk_cols.split(",") if c.strip()]
            pk_clean = ", ".join(pk_list)
            table_aliases[alias.lower()] = {
                "alias": alias,
                "table": short_tbl,
                "qualified_table": full_tbl,
                "pk_cols": pk_list,
            }
            if not any(t.lower() == short_tbl.lower() for t, _ in upstream_tables):
                upstream_tables.append((short_tbl, pk_clean))
            if not grain and pk_clean:
                grain = pk_clean
        else:
            # Also support bare table name with PRIMARY KEY: `table_name PRIMARY KEY (col)`
            m_bare = re.search(
                r"^([A-Za-z0-9_.]+)(?:.*?PRIMARY\s+KEY\s*\(([^)]+)\))?",
                entry.strip(),
                re.IGNORECASE | re.DOTALL,
            )
            if m_bare:
                full_tbl = m_bare.group(1).strip()
                short_tbl = full_tbl.split(".")[-1]
                pk_cols = (m_bare.group(2) or "").strip()
                pk_list = [re.sub(r"\b(?:ASC|DESC)\b", "", c, flags=re.IGNORECASE).strip() for c in pk_cols.split(",") if c.strip()]
                pk_clean = ", ".join(pk_list)
                table_aliases[short_tbl.lower()] = {
                    "alias": short_tbl,
                    "table": short_tbl,
                    "qualified_table": full_tbl,
                    "pk_cols": pk_list,
                }
                if not any(t.lower() == short_tbl.lower() for t, _ in upstream_tables):
                    upstream_tables.append((short_tbl, pk_clean))

    # A multi-table semantic view has no single inferred grain. In particular,
    # assigning the first table's key to metrics from another table is false.
    if len(table_aliases) > 1 and not (annotations.get("grain") or []):
        grain = ""

    relationships_block = _extract_balanced_block(raw_sql, "RELATIONSHIPS")
    relationships: list[dict[str, Any]] = []
    invalid_relationships: list[str] = []
    for entry in _split_top_level_commas(relationships_block):
        clean_entry = re.sub(r"--[^\n]*", "", entry)
        clean_entry = re.sub(r"/\*[\s\S]*?\*/", "", clean_entry).strip()
        if not clean_entry:
            continue
        m_rel = re.search(
            r"^([A-Za-z0-9_]+)\s+AS\s+([A-Za-z0-9_]+)\s*\(([^)]+)\)\s*REFERENCES\s+([A-Za-z0-9_]+)(?:\s*\(([^)]+)\))?$",
            clean_entry,
            re.IGNORECASE | re.DOTALL,
        )
        if m_rel:
            rel_name = m_rel.group(1).strip()
            child_alias = m_rel.group(2).strip()
            fk_cols = [c.strip() for c in m_rel.group(3).split(",") if c.strip()]
            parent_alias = m_rel.group(4).strip()
            pk_cols = [c.strip() for c in (m_rel.group(5) or "").split(",") if c.strip()]
            relationships.append(
                {
                    "name": rel_name,
                    "child_alias": child_alias,
                    "fk_cols": fk_cols,
                    "parent_alias": parent_alias,
                    "pk_cols": pk_cols,
                }
            )
        else:
            invalid_relationships.append(clean_entry)

    facts_block = _extract_balanced_block(raw_sql, "FACTS")
    facts_list: list[dict[str, str]] = []
    for entry in _split_top_level_commas(facts_block):
        m_fact = re.search(
            r"([A-Za-z0-9_.]+)\s+AS\s+(.+?)(?=\s+WITH\s+SYNONYMS|\s+COMMENT\s*=|$)",
            entry,
            re.IGNORECASE | re.DOTALL,
        )
        if m_fact:
            raw_lhs = m_fact.group(1).strip()
            fact_alias = raw_lhs.split(".")[0] if "." in raw_lhs else ""
            fact_name = raw_lhs.split(".")[-1]
            fact_expr = " ".join(m_fact.group(2).strip().split())
            facts_list.append({"alias": fact_alias, "name": fact_name, "expr": fact_expr})

    child_nodes: list[DataNode] = []
    edges: list[DataEdge] = []

    for tbl_name, pk_cols in upstream_tables:
        edges.append(
            DataEdge(
                source_id=f"model:{tbl_name}",
                target_id=view_id,
                kind="DEPENDS_ON",
                join_condition=pk_cols,
            )
        )

    dims_block = _extract_balanced_block(raw_sql, "DIMENSIONS")
    dim_names: list[str] = []
    expr_col_to_dim_name: dict[str, str] = {}
    for entry in _split_top_level_commas(dims_block):
        m_dim = re.search(
            r"([A-Za-z0-9_.]+)\s+AS\s+(.+?)(?=\s+WITH\s+SYNONYMS|\s+COMMENT\s*=|$)",
            entry,
            re.IGNORECASE | re.DOTALL,
        )
        if not m_dim:
            continue
        raw_dim_name = m_dim.group(1).split(".")[-1].strip()
        dim_expr = m_dim.group(2).strip()
        dim_names.append(raw_dim_name)
        for m_col_tok in re.finditer(r"(?:\b[A-Za-z0-9_]+\.)?([A-Za-z_][A-Za-z0-9_]*)\b", dim_expr):
            expr_leaf = m_col_tok.group(1).strip().lower()
            if expr_leaf not in {"date_trunc", "cast", "try_cast", "coalesce", "month", "day", "year"} and expr_leaf not in expr_col_to_dim_name:
                expr_col_to_dim_name[expr_leaf] = raw_dim_name
        comment_m = re.search(r"COMMENT\s*=\s*'([^']*)'", entry, re.IGNORECASE)
        comment = comment_m.group(1) if comment_m else ""
        dim_id = f"dimension:{view_name}.{raw_dim_name}"
        child_nodes.append(
            DataNode(
                node_id=dim_id,
                kind="dimension",
                name=raw_dim_name,
                qualified_name=f"{view_name}.{raw_dim_name}",
                domain=domain,
                layer="semantic",
                file_path=rel_path,
                grain=grain,
                formula=dim_expr,
                metadata={"comment": comment, "view_name": view_name, "alias": m_dim.group(1).split(".")[0] if "." in m_dim.group(1) else ""},
            )
        )
        edges.append(
            DataEdge(
                source_id=view_id,
                target_id=dim_id,
                kind="DEFINES_DIMENSION",
                expression=dim_expr,
            )
        )

    metrics_block = _extract_balanced_block(raw_sql, "METRICS")
    for entry in _split_top_level_commas(metrics_block):
        m_met = re.search(
            r"([A-Za-z0-9_.]+)\s+AS\s+(.+?)(?=\s+WITH\s+SYNONYMS|\s+COMMENT\s*=|$)",
            entry,
            re.IGNORECASE | re.DOTALL,
        )
        if not m_met:
            continue
        metric_name = m_met.group(1).split(".")[-1].strip()
        formula = " ".join(m_met.group(2).strip().split())
        comment_m = re.search(r"COMMENT\s*=\s*'([^']*)'", entry, re.IGNORECASE)
        comment = comment_m.group(1) if comment_m else ""
        invariant = ""
        if "CRITICAL INVARIANT:" in comment:
            invariant = comment.split("CRITICAL INVARIANT:", 1)[1].strip()
        elif comment:
            invariant = comment

        syn_m = re.search(r"WITH\s+SYNONYMS\s*=\s*\(([^)]+)\)", entry, re.IGNORECASE)
        synonyms = [s.strip().strip("'\"") for s in syn_m.group(1).split(",")] if syn_m else []

        measure_grain = _derive_measure_grain_from_dimensions(grain, expr_col_to_dim_name)

        sv_alias_map = (
            {k: str(v["table"]).lower() for k, v in table_aliases.items()}
            if len(table_aliases) > 1
            else None
        )
        additivity, derived_invs = classify_formula_additivity(formula)
        formula_norm = normalize_sql_expr_alias_independent(formula, alias_map=sv_alias_map)

        measure_id = f"measure:{view_name}.{metric_name}"
        is_pii, pii_tag = is_pii_column_name(metric_name)
        child_nodes.append(
            DataNode(
                node_id=measure_id,
                kind="measure",
                name=metric_name,
                qualified_name=f"{view_name}.{metric_name}",
                domain=domain,
                layer="semantic",
                file_path=rel_path,
                grain=measure_grain,
                formula=formula,
                critical_invariant=invariant,
                pii_tag=pii_tag if is_pii else "",
                sql_text=entry.strip(),
                metadata={
                    "view_name": view_name,
                    "view_id": view_id,
                    "comment": comment,
                    "synonyms": synonyms,
                    "additivity": additivity,
                    "derived_invariants": derived_invs,
                    "formula_norm": formula_norm,
                    "alias_map": sv_alias_map or {},
                    "upstream_tables": [
                        {"table": t, "key": k} for t, k in upstream_tables
                    ],
                    "view_grain": grain,
                },
            )
        )
        edges.append(
            DataEdge(
                source_id=view_id,
                target_id=measure_id,
                kind="DEFINES_MEASURE",
                expression=formula,
            )
        )
        try:
            f_ast = sqlglot.parse_one(formula, read="snowflake")
            for col in f_ast.find_all(exp.Column):
                if col.name:
                    c_qual = str(col.table or "").strip().lower()
                    if c_qual and c_qual in table_aliases:
                        ref_target_col = f"{table_aliases[c_qual]['table']}.{col.name}"
                    else:
                        ref_target_col = col.name
                    edges.append(
                        DataEdge(
                            source_id=f"col_ref:{ref_target_col}",
                            target_id=measure_id,
                            kind="AGGREGATES_COLUMN",
                            expression=formula,
                        )
                    )
        except SqlglotError:
            pass

    vqrs: list[VerifiedQuery] = []
    sql_for_vqrs = original_sql if len(statements) == 1 else raw_sql
    native_queries, native_incomplete = _native_verified_queries(raw_sql)
    for question, sql in native_queries:
        vqrs.append(VerifiedQuery(
            query_id=f"vqr:{view_name}:{len(vqrs)}", view_id=view_id,
            metric_name="", question=question, sql_query=sql,
        ))
    for v_match in _AT_VQR_RE.finditer(sql_for_vqrs):
        question = v_match.group(1).strip()
        v_metric = (v_match.group(2) or "").strip()
        v_sql = v_match.group(3).strip()
        vqrs.append(
            VerifiedQuery(
                query_id=f"vqr:{view_name}:{len(vqrs)}",
                view_id=view_id,
                metric_name=v_metric,
                question=question,
                sql_query=v_sql,
            )
        )
    ext_blocks: list[str] = []
    for ext_m in re.finditer(
        r"(?:WITH\s+EXTENSION\s*\(\s*CA\s*=\s*|ai_verified_queries\s*(?:=|:)\s*)(?:\$\$(.*?)\$\$|'((?:[^']|'')*)')",
        sql_for_vqrs,
        re.IGNORECASE | re.DOTALL,
    ):
        blk = ext_m.group(1) if ext_m.group(1) is not None else (ext_m.group(2) or "").replace("''", "'")
        if blk.strip():
            ext_blocks.append(blk)
    for blk in ext_blocks:
        try:
            parsed_ext = yaml.safe_load(blk)
        except (yaml.YAMLError, ValueError):
            continue
        ext_vqrs: list[Any] = []
        if isinstance(parsed_ext, list):
            ext_vqrs = parsed_ext
        elif isinstance(parsed_ext, dict):
            for key in ("verified_queries", "ai_verified_queries"):
                val = parsed_ext.get(key)
                if isinstance(val, list):
                    ext_vqrs.extend(val)
        for vq in ext_vqrs:
            if isinstance(vq, dict) and (vq.get("question") or vq.get("name")) and vq.get("sql"):
                vqrs.append(
                    VerifiedQuery(
                        query_id=f"vqr:{view_name}:{len(vqrs)}",
                        view_id=view_id,
                        metric_name=str(vq.get("metric") or ""),
                        question=str(vq.get("question") or vq.get("name")),
                        sql_query=str(vq.get("sql")).strip(),
                    )
                )

    view_node = DataNode(
        node_id=view_id,
        kind="semantic_view",
        name=view_name,
        qualified_name=view_name,
        domain=domain,
        layer="semantic",
        file_path=rel_path,
        grain=grain,
        sql_text=raw_sql,
        metadata={
            "native_verified_queries_incomplete": native_incomplete,
            "upstream_tables": [{"table": t, "key": k} for t, k in upstream_tables],
            "table_aliases": table_aliases,
            "relationships": relationships,
            "invalid_relationships": invalid_relationships,
            "facts": facts_list,
            "dimensions": dim_names,
        },
    )
    return view_node, child_nodes, edges, vqrs


def _derive_measure_grain_from_dimensions(
    grain: str,
    expr_col_to_dim_name: dict[str, str],
) -> str:
    """Map declared grain columns to their semantic dimension aliases when exposed."""
    if not grain:
        return ""
    grain_cols = [c.strip() for c in grain.split(",") if c.strip()]
    if not grain_cols or not expr_col_to_dim_name:
        return grain
    mapped = [
        expr_col_to_dim_name.get(c.split(".")[-1].strip().lower(), c)
        for c in grain_cols
    ]
    return ", ".join(mapped)


_CREATE_TABLE_HEADER_RE = re.compile(
    r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TRANSIENT\s+|TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z0-9_.\"'`]+)\s*\(",
    re.IGNORECASE,
)


def parse_snowflake_ddl_schema(
    rel_path: str,
    raw_sql: str,
    project_name: str = "snowflake_db",
    *,
    leaf_counts: dict[str, int] | None = None,
) -> tuple[list[DataNode], list[DataEdge]]:
    """Parse one or more Snowflake or MySQL CREATE TABLE statements (with PRIMARY KEY and FOREIGN KEY constraints) into DataNodes and DataEdges."""
    nodes: list[DataNode] = []
    edges: list[DataEdge] = []

    all_headers = list(_CREATE_TABLE_HEADER_RE.finditer(raw_sql))
    effective_leaf_counts: dict[str, int] = dict(leaf_counts or {})
    if not effective_leaf_counts:
        for m_h in all_headers:
            fn = m_h.group(1).strip().strip('"`\'').replace("`", "")
            sn = fn.split(".")[-1].strip('"`\'').lower()
            effective_leaf_counts[sn] = effective_leaf_counts.get(sn, 0) + 1

    for m_hdr in all_headers:
        full_table_name = m_hdr.group(1).strip().strip('"`\'').replace("`", "")
        short_table_name = full_table_name.split(".")[-1].strip('"`\'')
        schema_prefix = full_table_name.rsplit(".", 1)[0] if "." in full_table_name else project_name
        has_leaf_collision = effective_leaf_counts.get(short_table_name.lower(), 0) > 1
        id_table_key = (
            (full_table_name if "." in full_table_name else f"{schema_prefix}.{short_table_name}")
            if has_leaf_collision
            else short_table_name
        )

        # Extract balanced parenthesized body of CREATE TABLE (...)
        start = m_hdr.end()
        depth = 1
        in_quote = False
        i = start
        while i < len(raw_sql) and depth > 0:
            ch = raw_sql[i]
            if ch == "'" and (i == 0 or raw_sql[i - 1] != "\\"):
                in_quote = not in_quote
            elif not in_quote:
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0:
                        break
            i += 1
        body = raw_sql[start:i]
        stmt_sql = raw_sql[m_hdr.start() : min(len(raw_sql), i + 2)].strip()

        pk_cols: list[str] = []
        fks: list[dict[str, Any]] = []
        join_strs: list[str] = []
        col_defs: list[tuple[str, str, bool]] = []

        for item in _split_top_level_commas(body):
            clean_item = " ".join(item.strip().split())
            if not clean_item:
                continue

            m_pk = re.search(
                r"^(?:CONSTRAINT\s+[A-Za-z0-9_`\"']+\s+)?PRIMARY\s+KEY\s*\(([^)]+)\)",
                clean_item,
                re.IGNORECASE,
            )
            if m_pk:
                for c in m_pk.group(1).split(","):
                    c_clean = re.sub(r"\b(?:ASC|DESC)\b", "", c, flags=re.IGNORECASE).strip().strip('"`\'')
                    if c_clean and c_clean not in pk_cols:
                        pk_cols.append(c_clean)
                continue

            m_fk = re.search(
                r"^(?:CONSTRAINT\s+[A-Za-z0-9_`\"']+\s+)?FOREIGN\s+KEY\s*\(([^)]+)\)\s*REFERENCES\s+([A-Za-z0-9_.\"'`]+)\s*\(([^)]+)\)",
                clean_item,
                re.IGNORECASE,
            )
            if m_fk:
                fk_c = [
                    re.sub(r"\b(?:ASC|DESC)\b", "", c, flags=re.IGNORECASE).strip().strip('"`\'')
                    for c in m_fk.group(1).split(",")
                    if c.strip()
                ]
                parent_full = m_fk.group(2).strip().strip('"`\'').replace("`", "")
                parent_short = parent_full.split(".")[-1].strip('"`\'')
                parent_pk = [
                    re.sub(r"\b(?:ASC|DESC)\b", "", c, flags=re.IGNORECASE).strip().strip('"`\'')
                    for c in m_fk.group(3).split(",")
                    if c.strip()
                ]
                is_self_ref = parent_short.lower() == short_table_name.lower()
                fks.append(
                    {
                        "fk_columns": fk_c,
                        "parent_table": parent_short,
                        "parent_qualified": parent_full,
                        "pk_columns": parent_pk,
                        "is_self_reference": is_self_ref,
                    }
                )
                on_pred = " AND ".join(
                    f"{short_table_name}.{fc} = {parent_short}.{pc}"
                    for fc, pc in zip(fk_c, parent_pk)
                )
                join_strs.append(f"FOREIGN KEY ({', '.join(fk_c)}) REFERENCES {parent_short}({', '.join(parent_pk)})")
                if not is_self_ref:
                    edges.append(
                        DataEdge(
                            source_id=f"model:{parent_short}",
                            target_id=f"model:{short_table_name}",
                            kind="DEPENDS_ON",
                            join_type="FOREIGN_KEY",
                            join_condition=on_pred,
                            predicate=on_pred,
                        )
                    )
                    edges.append(
                        DataEdge(
                            source_id=f"model:{parent_short}",
                            target_id=f"model:{short_table_name}",
                            kind="JOIN_ON",
                            join_type="MANY_TO_ONE",
                            join_condition=on_pred,
                            predicate=on_pred,
                        )
                    )
                continue

            if re.match(r"^(?:UNIQUE|CHECK|CONSTRAINT|KEY|INDEX|FULLTEXT)\b", clean_item, re.IGNORECASE):
                continue

            m_col = re.match(
                r"^([A-Za-z0-9_\"'`]+)\s+([A-Za-z0-9_]+(?:\s*\([^)]+\))?(?:\s+UNSIGNED)?)(.*)$",
                clean_item,
                re.IGNORECASE,
            )
            if m_col:
                c_name = m_col.group(1).strip().strip('"`\'')
                c_type = m_col.group(2).strip().lower()
                rest = m_col.group(3)
                not_null = bool(re.search(r"\bNOT\s+NULL\b", rest, re.IGNORECASE))
                if re.search(r"\bPRIMARY\s+KEY\b", rest, re.IGNORECASE) and c_name not in pk_cols:
                    pk_cols.append(c_name)
                col_defs.append((c_name, c_type, not_null))

        pk_str = ", ".join(pk_cols)
        model_id = f"model:{id_table_key}"
        ddl_invariants: list[str] = []
        pk_low = [c.lower() for c in pk_cols]
        for fk_entry in fks:
            if fk_entry.get("is_self_reference"):
                continue
            fk_cols_list = [str(c) for c in fk_entry.get("fk_columns", [])]
            parent_tbl = str(fk_entry.get("parent_table", ""))
            parent_pks = [str(c) for c in fk_entry.get("pk_columns", [])]
            if [c.lower() for c in fk_cols_list] != pk_low:
                ddl_invariants.append(
                    f"derived:high_fan_out_risk:1:N child table {short_table_name} (PK: {pk_str or 'none'}) references {parent_tbl} ({', '.join(parent_pks)}) via ({', '.join(fk_cols_list)}); pre-aggregate {short_table_name} by ({', '.join(fk_cols_list)}) in a CTE before joining to {parent_tbl} to prevent 1:N chasm-trap fan-out inflation, and join on all key columns ({', '.join(fk_cols_list)})."
                )
        for c_name, c_type, _ in col_defs:
            c_low = c_name.lower()
            if (c_low == "date" or c_low.endswith("_date")) and any(
                t_kw in c_type for t_kw in ("text", "varchar", "char", "string")
            ):
                ddl_invariants.append(
                    f"derived:date_stored_as_text:{short_table_name}.{c_name} has type {c_type.upper()}; use TRY_CAST({c_name} AS DATE) for date comparisons and intervals."
                )

        nodes.append(
            DataNode(
                node_id=model_id,
                kind="model",
                name=short_table_name,
                qualified_name=full_table_name if "." in full_table_name else f"{schema_prefix}.{short_table_name}",
                domain=schema_prefix.lower(),
                layer="marts",
                file_path=rel_path,
                grain=pk_str,
                primary_key=pk_str,
                sql_text=stmt_sql,
                joins=tuple(join_strs),
                metadata={
                    "ddl_table": True,
                    "schema_complete": True,
                    "schema": schema_prefix,
                    "primary_key_columns": pk_cols,
                    "primary_keys": pk_cols,
                    "foreign_keys": fks,
                    "column_types": {cn: ct for cn, ct, _ in col_defs},
                    "derived_invariants": ddl_invariants,
                },
            )
        )
        for c_name, c_type, not_null in col_defs:
            col_id = f"col:{id_table_key}.{c_name}"
            is_pii, pii_tag = is_pii_column_name(c_name)
            nodes.append(
                DataNode(
                    node_id=col_id,
                    kind="column",
                    name=c_name,
                    qualified_name=f"{id_table_key}.{c_name}",
                    domain=schema_prefix.lower(),
                    layer="marts",
                    file_path=rel_path,
                    grain=pk_str,
                    formula=c_name,
                    data_type=c_type,
                    pii_tag=pii_tag if is_pii else "",
                    unmasked_pii=bool(is_pii),
                    metadata={
                        "parent_model": model_id,
                        "data_type": c_type,
                        "not_null": not_null,
                        "is_primary_key": c_name in pk_cols,
                        "is_mysql_tinyint_bool": "tinyint(1)" in c_type,
                    },
                )
            )
            edges.append(
                DataEdge(
                    source_id=model_id,
                    target_id=col_id,
                    kind="HAS_COLUMN",
                    expression=c_name,
                )
            )
            edges.append(
                DataEdge(
                    source_id=model_id,
                    target_id=col_id,
                    kind="PROJECTS_COLUMN",
                    expression=c_name,
                )
            )

    return nodes, edges


def parse_cortex_semantic_yaml(
    rel_path: str | Path,
    doc: dict[str, Any] | str | None = None,
) -> tuple[DataNode | None, list[DataNode], list[DataEdge], list[VerifiedQuery]]:
    """Parse a Snowflake Cortex Analyst semantic model YAML file."""
    if isinstance(rel_path, Path) or (isinstance(doc, str) and Path(str(rel_path)).is_file()):
        path_obj = Path(rel_path)
        rel_str = str(doc) if isinstance(doc, str) else path_obj.name
        loaded = yaml.safe_load(path_obj.read_text(encoding="utf-8"))
        doc_dict = loaded if isinstance(loaded, dict) else {}
    else:
        rel_str = str(rel_path)
        doc_dict = doc if isinstance(doc, dict) else {}

    tables = doc_dict.get("tables")
    if not isinstance(tables, list) or not tables:
        return None, [], [], []
    if not any(isinstance(t, dict) and t.get("base_table") for t in tables):
        return None, [], [], []

    view_name = str(doc_dict.get("name") or Path(rel_str).stem)
    view_id = f"semantic_view:{view_name}"
    domain = str(doc_dict.get("domain") or "general")

    upstream_tables: list[tuple[str, str]] = []
    dim_names: list[str] = []
    child_nodes: list[DataNode] = []
    edges: list[DataEdge] = []
    grains: list[str] = []

    for tbl in tables:
        if not isinstance(tbl, dict):
            continue
        base_tbl = tbl.get("base_table")
        if isinstance(base_tbl, dict):
            t_name = str(base_tbl.get("table") or "")
        else:
            t_name = str(base_tbl or "").split(".")[-1]
        pk_cols = ", ".join((tbl.get("primary_key") or {}).get("columns", []))
        if pk_cols and pk_cols not in grains:
            grains.append(pk_cols)
        if t_name:
            upstream_tables.append((t_name, pk_cols))
            edges.append(
                DataEdge(
                    source_id=f"model:{t_name}",
                    target_id=view_id,
                    kind="DEPENDS_ON",
                    join_condition=pk_cols,
                )
            )
        for dim in [*(tbl.get("dimensions") or []), *(tbl.get("time_dimensions") or [])]:
            if not isinstance(dim, dict):
                continue
            d_name = str(dim.get("name", ""))
            d_expr = str(dim.get("expr", d_name))
            dim_names.append(d_name)
            dim_id = f"dimension:{view_name}.{d_name}"
            child_nodes.append(
                DataNode(
                    node_id=dim_id,
                    kind="dimension",
                    name=d_name,
                    qualified_name=f"{view_name}.{d_name}",
                    domain=domain,
                    layer="semantic",
                    file_path=rel_str,
                    grain=", ".join(grains),
                    formula=d_expr,
                    data_type=str(dim.get("data_type", "")),
                    metadata={"view_name": view_name, "synonyms": dim.get("synonyms", [])},
                )
            )
            edges.append(
                DataEdge(source_id=view_id, target_id=dim_id, kind="DEFINES_DIMENSION", expression=d_expr)
            )

        for met in [*(tbl.get("metrics") or []), *(tbl.get("measures") or [])]:
            if not isinstance(met, dict):
                continue
            m_name = str(met.get("name", ""))
            m_expr = " ".join(str(met.get("expr", "")).split())
            desc = str(met.get("description", ""))
            inv = desc.split("CRITICAL INVARIANT:", 1)[1].strip() if "CRITICAL INVARIANT:" in desc else desc
            additivity, derived_invs = classify_formula_additivity(m_expr)
            measure_id = f"measure:{view_name}.{m_name}"
            child_nodes.append(
                DataNode(
                    node_id=measure_id,
                    kind="measure",
                    name=m_name,
                    qualified_name=f"{view_name}.{m_name}",
                    domain=domain,
                    layer="semantic",
                    file_path=rel_str,
                    grain=", ".join(grains) or ", ".join(dim_names[:2]),
                    formula=m_expr,
                    critical_invariant=inv,
                    metadata={
                        "view_name": view_name,
                        "view_id": view_id,
                        "synonyms": met.get("synonyms", []),
                        "additivity": additivity,
                        "derived_invariants": derived_invs,
                        "formula_norm": normalize_sql_expr_alias_independent(m_expr),
                        "upstream_tables": [{"table": t, "key": k} for t, k in upstream_tables],
                        "view_grain": ", ".join(grains),
                    },
                )
            )
            edges.append(
                DataEdge(source_id=view_id, target_id=measure_id, kind="DEFINES_MEASURE", expression=m_expr)
            )

    vqrs: list[VerifiedQuery] = []
    for idx, vq in enumerate(doc_dict.get("verified_queries") or []):
        if isinstance(vq, dict) and (vq.get("question") or vq.get("name")) and vq.get("sql"):
            q_text = str(vq.get("question") or vq.get("name"))
            vqrs.append(
                VerifiedQuery(
                    query_id=f"vqr:{view_name}:{idx}",
                    view_id=view_id,
                    metric_name=str(vq.get("metric", "")),
                    question=q_text,
                    sql_query=str(vq["sql"]),
                )
            )

    view_node = DataNode(
        node_id=view_id,
        kind="semantic_view",
        name=view_name,
        qualified_name=view_name,
        domain=domain,
        layer="semantic",
        file_path=rel_str,
        grain=", ".join(grains),
        sql_text=yaml.safe_dump(doc_dict),
        metadata={
            "upstream_tables": [{"table": t, "key": k} for t, k in upstream_tables],
            "dimensions": dim_names,
        },
    )
    return view_node, child_nodes, edges, vqrs


def _decode_ddl_csv_to_sql(rel: str, raw_bytes: bytes, root_name: str) -> str:
    """Decode a Snowflake/Spider2 DDL.csv file into qualified CREATE TABLE statements without altering its file_path."""
    csv_text = raw_bytes.decode("utf-8", errors="replace")
    reader = csv.DictReader(io.StringIO(csv_text))
    ddl_chunks: list[str] = []
    parts = [pt for pt in Path(rel).parts[:-1] if pt]
    prefix = ".".join(parts[-2:]) if len(parts) >= 2 else (parts[-1] if parts else root_name)

    def _qualify_hdr(m: re.Match[str], _pfx: str = prefix) -> str:
        kw = m.group(1)
        tname = m.group(2).strip().strip('"`\'')
        return m.group(0) if "." in tname else f"{kw} {_pfx}.{tname} ("

    try:
        rows = list(reader)
    except csv.Error as exc:
        raise ValueError(f"Invalid DDL.csv in {rel}: {exc}") from exc

    for row in rows:
        stmt = str(row.get("DDL") or row.get("ddl") or "").strip()
        if not stmt:
            continue
        stmt = re.sub(
            r"\b(CREATE\s+(?:OR\s+REPLACE\s+)?(?:TRANSIENT\s+|TEMPORARY\s+)?TABLE(?:\s+IF\s+NOT\s+EXISTS)?)\s+([A-Za-z0-9_.\"'`]+)\s*\(",
            _qualify_hdr,
            stmt,
            count=1,
            flags=re.IGNORECASE,
        )
        ddl_chunks.append(stmt if stmt.endswith(";") else f"{stmt};")
    return "\n\n".join(ddl_chunks)


def _sql_type_family(type_str: str) -> str:
    low = type_str.lower()
    if any(k in low for k in ("int", "number", "numeric", "decimal", "float", "double", "real")):
        return "numeric"
    if any(k in low for k in ("text", "varchar", "char", "string")):
        return "string"
    if "date" in low or "time" in low:
        return "temporal"
    if "bool" in low:
        return "boolean"
    return "other"


def _attach_cross_table_schema_invariants(nodes: dict[str, DataNode], root: Path) -> None:
    """Attach general cross-table join-key type mismatch invariants, 1:N parent chasm-trap warnings, and companion table JSON metadata."""
    models = [n for n in nodes.values() if n.kind == "model"]
    id_col_types: dict[str, list[tuple[str, str, str]]] = {}
    name_to_model_id: dict[str, str] = {}

    for m in models:
        name_to_model_id[m.name.lower()] = m.node_id
        col_types = m.metadata.get("column_types") or {}
        pk_set = {str(c).lower() for c in (m.metadata.get("primary_key_columns") or [])}
        for c_name, c_type in col_types.items():
            c_low = str(c_name).lower()
            if c_low.endswith("_id") or c_low.startswith("id_") or c_low in pk_set:
                fam = _sql_type_family(str(c_type))
                if fam in {"numeric", "string"}:
                    id_col_types.setdefault(c_low, []).append((m.name, str(c_type), fam))

        # Load companion <TABLE_NAME>.json if present in the same directory as DDL.csv
        if m.file_path.lower().endswith("ddl.csv") and root.is_dir():
            root_resolved = root.resolve()
            json_cand = root / Path(m.file_path).parent / f"{m.name}.json"
            if (
                json_cand.is_file()
                and not json_cand.is_symlink()
                and json_cand.resolve().is_relative_to(root_resolved)
            ):
                try:
                    j_doc = json.loads(json_cand.read_text(encoding="utf-8", errors="replace"))
                    if isinstance(j_doc, dict):
                        c_names = j_doc.get("column_names") or []
                        c_descs = j_doc.get("description") or []
                        desc_map = {
                            str(cn): str(cd)
                            for cn, cd in zip(c_names, c_descs)
                            if cn and cd
                        }
                        if desc_map:
                            m.metadata["column_descriptions"] = desc_map
                        s_rows = j_doc.get("sample_rows") or []
                        if isinstance(s_rows, list) and s_rows and isinstance(s_rows[0], dict):
                            chosen_row = next(
                                (
                                    sr
                                    for sr in s_rows
                                    if isinstance(sr, dict)
                                    and not any(str(v).startswith("0E") for v in sr.values())
                                ),
                                s_rows[0],
                            )
                            compact_row = {
                                str(k): v
                                for k, v in list(chosen_row.items())[:8]
                                if v is not None
                            }
                            m.metadata["sample_row"] = compact_row
                except (json.JSONDecodeError, OSError, ValueError):
                    pass

    # Detect join-key type mismatches across identically named identifier columns
    for c_low, entries in id_col_types.items():
        fams = {e[2] for e in entries}
        if "numeric" in fams and "string" in fams:
            num_examples = [f"{t}({tp.upper()})" for t, tp, f in entries if f == "numeric"][:2]
            str_examples = [f"{t}({tp.upper()})" for t, tp, f in entries if f == "string"][:2]
            inv_msg = (
                f"derived:join_key_type_mismatch:Join key '{c_low.upper()}' has incompatible types across tables: "
                f"{', '.join(num_examples)} vs {', '.join(str_examples)}; use explicit CAST/TRY_CAST when joining."
            )
            for tbl_name, _, _ in entries:
                mid = name_to_model_id.get(tbl_name.lower())
                if mid and mid in nodes:
                    invs = list(nodes[mid].metadata.get("derived_invariants") or [])
                    if inv_msg not in invs:
                        invs.append(inv_msg)
                        nodes[mid].metadata["derived_invariants"] = invs

    # Propagate 1:N child fan-out warnings onto referenced parent tables
    for m in models:
        for inv in m.metadata.get("derived_invariants") or []:
            if inv.startswith("derived:high_fan_out_risk:"):
                for fk in m.metadata.get("foreign_keys") or []:
                    p_tbl = str(fk.get("parent_table") or "").lower()
                    pid = name_to_model_id.get(p_tbl)
                    if pid and pid in nodes:
                        p_invs = list(nodes[pid].metadata.get("derived_invariants") or [])
                        if inv not in p_invs:
                            p_invs.append(inv)
                            nodes[pid].metadata["derived_invariants"] = p_invs


class _SqlglotWarningCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.WARNING)
        self.count = 0

    def emit(self, record: logging.LogRecord) -> None:
        self.count += 1


@contextlib.contextmanager
def _capture_sqlglot_warnings():
    logger = logging.getLogger("sqlglot")
    prev_level = logger.level
    prev_propagate = logger.propagate
    handler = _SqlglotWarningCapture()
    logger.addHandler(handler)
    logger.setLevel(logging.WARNING)
    logger.propagate = False
    try:
        yield handler
    finally:
        logger.removeHandler(handler)
        logger.setLevel(prev_level)
        logger.propagate = prev_propagate


def _serialize_model_parse_entry(
    m_node: DataNode,
    sub_nodes: list[DataNode],
    m_edges: list[DataEdge],
    refs: list[str],
    sources: list[tuple[str, str]],
    diags: list[Diagnostic],
) -> dict[str, Any]:
    def _node_dict(n: DataNode) -> dict[str, Any]:
        return {
            "node_id": n.node_id,
            "kind": n.kind,
            "name": n.name,
            "qualified_name": n.qualified_name,
            "domain": n.domain,
            "layer": n.layer,
            "file_path": n.file_path,
            "grain": n.grain,
            "primary_key": n.primary_key,
            "formula": n.formula,
            "critical_invariant": n.critical_invariant,
            "data_type": n.data_type,
            "pii_tag": n.pii_tag,
            "unmasked_pii": n.unmasked_pii,
            "sql_text": n.sql_text,
            "filters": list(n.filters),
            "joins": list(n.joins),
            "metadata": n.metadata,
        }

    return {
        "m_node": _node_dict(m_node),
        "sub_nodes": [_node_dict(n) for n in sub_nodes],
        "m_edges": [
            {
                "source_id": e.source_id,
                "target_id": e.target_id,
                "kind": e.kind,
                "expression": e.expression,
                "join_type": e.join_type,
                "join_condition": e.join_condition,
                "predicate": e.predicate,
                "line": e.line,
            }
            for e in m_edges
        ],
        "refs": list(refs),
        "sources": [list(s) for s in sources],
        "diags": [
            {
                "code": d.code,
                "file_path": d.file_path,
                "node_id": d.node_id,
                "message": d.message,
                "line": d.line,
            }
            for d in diags
        ],
    }


def _deserialize_model_parse_entry(
    payload: dict[str, Any],
) -> tuple[DataNode, list[DataNode], list[DataEdge], list[str], list[tuple[str, str]], list[Diagnostic]]:
    def _to_node(d: dict[str, Any]) -> DataNode:
        return DataNode(
            node_id=str(d["node_id"]),
            kind=str(d["kind"]),
            name=str(d["name"]),
            qualified_name=str(d["qualified_name"]),
            domain=str(d.get("domain", "")),
            layer=str(d.get("layer", "")),
            file_path=str(d.get("file_path", "")),
            grain=str(d.get("grain", "")),
            primary_key=str(d.get("primary_key", "")),
            formula=str(d.get("formula", "")),
            critical_invariant=str(d.get("critical_invariant", "")),
            data_type=str(d.get("data_type", "")),
            pii_tag=str(d.get("pii_tag", "")),
            unmasked_pii=bool(d.get("unmasked_pii", False)),
            sql_text=str(d.get("sql_text", "")),
            filters=tuple(d.get("filters", ())),
            joins=tuple(d.get("joins", ())),
            metadata=dict(d.get("metadata", {})),
        )

    m_node = _to_node(payload["m_node"])
    sub_nodes = [_to_node(x) for x in payload.get("sub_nodes", [])]
    m_edges = [
        DataEdge(
            source_id=str(e["source_id"]),
            target_id=str(e["target_id"]),
            kind=str(e["kind"]),
            expression=str(e.get("expression", "")),
            join_type=str(e.get("join_type", "")),
            join_condition=str(e.get("join_condition", "")),
            predicate=str(e.get("predicate", "")),
            line=int(e.get("line", 1)),
        )
        for e in payload.get("m_edges", [])
    ]
    refs = [str(r) for r in payload.get("refs", [])]
    sources = [(str(s[0]), str(s[1])) for s in payload.get("sources", [])]
    diags = [
        Diagnostic(
            code=str(d["code"]),
            file_path=str(d["file_path"]),
            node_id=str(d["node_id"]),
            message=str(d["message"]),
            line=int(d.get("line", 1)),
        )
        for d in payload.get("diags", [])
    ]
    return m_node, sub_nodes, m_edges, refs, sources, diags


def extract_workspace(
    root: Path,
    file_blobs: dict[str, bytes] | None = None,
    *,
    dialect: str = "auto",
    file_cache: dict[str, tuple[str, dict[str, Any]]] | None = None,
    updated_cache_out: dict[str, tuple[str, dict[str, Any]]] | None = None,
) -> WorkspaceExtraction:
    """Extract and globally bind the full DataGraph from a workspace directory or git revision blob map."""
    with _capture_sqlglot_warnings() as sqlglot_warns:
        res = _extract_workspace_impl(
            root,
            file_blobs=file_blobs,
            dialect=dialect,
            file_cache=file_cache,
            updated_cache_out=updated_cache_out,
        )
    if sqlglot_warns.count > 0:
        res.diagnostics.append(
            Diagnostic(
                code="SQLGLOT_FALLBACK_SYNTAX",
                file_path="",
                node_id="",
                message=f"{sqlglot_warns.count} SQL statement(s) fell back to sqlglot Command parsing.",
            )
        )
    return res


def _extract_workspace_impl(
    root: Path,
    file_blobs: dict[str, bytes] | None = None,
    *,
    dialect: str = "auto",
    file_cache: dict[str, tuple[str, dict[str, Any]]] | None = None,
    updated_cache_out: dict[str, tuple[str, dict[str, Any]]] | None = None,
) -> WorkspaceExtraction:
    if file_blobs is None:
        file_blobs = {}
        root_resolved = root.resolve()
        for p in sorted(root_resolved.rglob("*")):
            if p.is_symlink() or not p.is_file():
                continue
            try:
                if not p.resolve().is_relative_to(root_resolved):
                    continue
                rel = p.relative_to(root_resolved).as_posix()
            except (OSError, ValueError):
                continue
            if any(
                part.startswith(".") or part in {".venv", "venv", "__pycache__", "node_modules", "dbt_packages"}
                for part in Path(rel).parts
            ):
                continue
            if rel.endswith((".sql", ".ddl", ".yml", ".yaml", "manifest.json")) or rel.lower().endswith("ddl.csv"):
                file_blobs[rel] = p.read_bytes()

    files_meta: dict[str, tuple[str, str, int]] = {}
    for rel, raw_bytes in sorted(file_blobs.items()):
        sha = hashlib.sha256(raw_bytes).hexdigest()
        loc = raw_bytes.count(b"\n") + (1 if raw_bytes and not raw_bytes.endswith(b"\n") else 0)
        ext = Path(rel).suffix.lstrip(".")
        files_meta[rel] = (sha, ext, loc)

    ddl_csv_sql_map: dict[str, str] = {}
    for rel, raw_bytes in sorted(file_blobs.items()):
        if rel.lower().endswith("ddl.csv"):
            decoded_sql = _decode_ddl_csv_to_sql(rel, raw_bytes, root.name)
            if decoded_sql:
                ddl_csv_sql_map[rel] = decoded_sql

    project_name = "dbt_warehouse"
    dbt_proj_files = [rel for rel in sorted(file_blobs) if Path(rel).name == "dbt_project.yml"]
    if "dbt_project.yml" in file_blobs:
        try:
            proj_cfg = yaml.safe_load(file_blobs["dbt_project.yml"].decode("utf-8")) or {}
            if isinstance(proj_cfg, dict) and proj_cfg.get("name"):
                project_name = str(proj_cfg["name"])
        except (yaml.YAMLError, UnicodeDecodeError, ValueError):
            pass
    elif len(dbt_proj_files) == 1:
        try:
            proj_cfg = yaml.safe_load(file_blobs[dbt_proj_files[0]].decode("utf-8")) or {}
            if isinstance(proj_cfg, dict) and proj_cfg.get("name"):
                project_name = str(proj_cfg["name"])
        except (yaml.YAMLError, UnicodeDecodeError, ValueError):
            pass
    elif len(dbt_proj_files) > 1:
        project_name = root.name or "dbt_monorepo"

    nodes: dict[str, DataNode] = {}
    edges: list[DataEdge] = []
    verified_queries: list[VerifiedQuery] = []
    diagnostics: list[Diagnostic] = []
    schema_models_meta: dict[str, dict[str, Any]] = {}

    # 1. Parse YAML files (schema.yml, exposures.yml, Cortex Analyst semantic YAML)
    for rel, raw_bytes in sorted(file_blobs.items()):
        if not rel.endswith((".yml", ".yaml")) or Path(rel).name == "dbt_project.yml":
            continue
        try:
            doc = yaml.safe_load(raw_bytes.decode("utf-8")) or {}
        except (yaml.YAMLError, UnicodeDecodeError, ValueError) as exc:
            diagnostics.append(
                Diagnostic(
                    code="YAML_PARSE_ERROR",
                    file_path=rel,
                    node_id="",
                    message=f"Failed to parse YAML: {exc}",
                )
            )
            continue
        if not isinstance(doc, dict):
            diagnostics.append(
                Diagnostic(
                    code="YAML_SCHEMA_ERROR",
                    file_path=rel,
                    node_id="",
                    message="Expected top-level YAML mapping.",
                )
            )
            continue

        # Check if Cortex Analyst semantic model YAML
        c_view, c_children, c_edges, c_vqrs = parse_cortex_semantic_yaml(rel, doc)
        if c_view is not None:
            nodes[c_view.node_id] = c_view
            for cn in c_children:
                nodes[cn.node_id] = cn
            edges.extend(c_edges)
            verified_queries.extend(c_vqrs)
            continue

        for src in doc.get("sources", []) or []:
            if not isinstance(src, dict):
                continue
            src_name = str(src.get("name", ""))
            for tbl in src.get("tables", []) or []:
                if not isinstance(tbl, dict):
                    continue
                tbl_name = str(tbl.get("name", ""))
                sid = f"source:{src_name}.{tbl_name}"
                nodes[sid] = DataNode(
                    node_id=sid,
                    kind="source",
                    name=tbl_name,
                    qualified_name=f"{src_name}.{tbl_name}",
                    layer="source",
                    file_path=rel,
                    metadata={"description": tbl.get("description", ""), "source_name": src_name},
                )

        for mdl in doc.get("models", []) or []:
            if not isinstance(mdl, dict):
                continue
            m_name = str(mdl.get("name", ""))
            meta = dict(mdl.get("meta") or {})
            cols_meta = {}
            unique_cols: list[str] = []
            for col in mdl.get("columns", []) or []:
                c_name = str(col.get("name", ""))
                cols_meta[c_name] = col
                tests = col.get("tests") or col.get("data_tests") or []
                for t in tests:
                    t_name = str(t if isinstance(t, str) else next(iter(t.keys()), ""))
                    if t_name == "unique":
                        unique_cols.append(c_name)
                    test_id = f"test:{m_name}.{c_name}.{t_name}"
                    nodes[test_id] = DataNode(
                        node_id=test_id,
                        kind="data_test",
                        name=f"{t_name}_{m_name}_{c_name}",
                        qualified_name=f"{m_name}.{c_name}.{t_name}",
                        layer="test",
                        file_path=rel,
                    )
                    edges.append(
                        DataEdge(source_id=f"model:{m_name}", target_id=test_id, kind="TESTS_DATA")
                    )
            if not meta.get("grain") and unique_cols:
                meta["grain"] = ", ".join(unique_cols)
            meta["columns_meta"] = cols_meta
            meta["description"] = mdl.get("description", "")
            meta["file_path"] = rel
            schema_models_meta[m_name] = meta

        for exp_item in doc.get("exposures", []) or []:
            exp_name = str(exp_item.get("name", "")).strip()
            exp_type = str(exp_item.get("type", "dashboard")).strip()
            exp_id = f"exposure:{exp_name}"
            nodes[exp_id] = DataNode(
                node_id=exp_id,
                kind="exposure",
                name=exp_name,
                qualified_name=exp_name,
                layer="exposure",
                file_path=rel,
                metadata={
                    "exposure_type": exp_type,
                    "description": exp_item.get("description", ""),
                    "owner": exp_item.get("owner", {}),
                },
            )
            for dep in exp_item.get("depends_on", []) or []:
                m_ref = re.search(r"ref\(\s*['\"]([^'\"]+)['\"]\s*\)", str(dep))
                dep_name = m_ref.group(1) if m_ref else str(dep).split(".")[-1]
                src_id = (
                    f"semantic_view:{dep_name}"
                    if dep_name.upper().startswith("SV_")
                    else f"model:{dep_name}"
                )
                edges.append(DataEdge(source_id=src_id, target_id=exp_id, kind="EXPOSES"))

    # 2. Parse manifest.json if present
    manifest_models: dict[str, dict[str, Any]] = {}
    for rel, raw_bytes in sorted(file_blobs.items()):
        if not rel.endswith("manifest.json"):
            continue
        try:
            manifest = json.loads(raw_bytes.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
            diagnostics.append(
                Diagnostic(
                    code="MANIFEST_PARSE_ERROR",
                    file_path=rel,
                    node_id="",
                    message=f"Failed to parse manifest JSON: {exc}",
                )
            )
            continue
        if not isinstance(manifest, dict):
            diagnostics.append(
                Diagnostic(
                    code="MANIFEST_SCHEMA_ERROR",
                    file_path=rel,
                    node_id="",
                    message="Expected top-level manifest JSON object.",
                )
            )
            continue
        if isinstance(manifest.get("metadata"), dict) and manifest["metadata"].get("project_name"):
            project_name = str(manifest["metadata"]["project_name"])
        for _, s_obj in (manifest.get("sources") or {}).items():
            s_name = str(s_obj.get("source_name", ""))
            t_name = str(s_obj.get("name", ""))
            sid = f"source:{s_name}.{t_name}"
            if sid not in nodes:
                nodes[sid] = DataNode(
                    node_id=sid,
                    kind="source",
                    name=t_name,
                    qualified_name=f"{s_name}.{t_name}",
                    layer="source",
                    file_path=rel,
                    metadata={"source_name": s_name},
                )
        for _, n_obj in (manifest.get("nodes") or {}).items():
            if n_obj.get("resource_type") == "model":
                m_name = str(n_obj.get("name", ""))
                manifest_models[m_name] = n_obj
        for _, e_obj in (manifest.get("exposures") or {}).items():
            exp_name = str(e_obj.get("name", "")).strip()
            exp_id = f"exposure:{exp_name}"
            if exp_id not in nodes:
                nodes[exp_id] = DataNode(
                    node_id=exp_id,
                    kind="exposure",
                    name=exp_name,
                    qualified_name=exp_name,
                    layer="exposure",
                    file_path=rel,
                    metadata={"exposure_type": e_obj.get("type", "dashboard")},
                )
                for dep_node in (e_obj.get("depends_on") or {}).get("nodes", []):
                    dep_leaf = str(dep_node).split(".")[-1]
                    src_id = (
                        f"semantic_view:{dep_leaf}"
                        if dep_leaf.upper().startswith("SV_")
                        else f"model:{dep_leaf}"
                    )
                    edges.append(DataEdge(source_id=src_id, target_id=exp_id, kind="EXPOSES"))

    # 3. Parse SQL & DDL files (MySQL OLTP DDL/migrations OR Semantic Views + Snowflake CREATE TABLE DDLs + dbt SQL models)
    name_lookup: dict[str, str] = {}
    mysql_handled_files: set[str] = set()
    use_mysql_adapter = dialect == "mysql" or (
        dialect == "auto"
        and not dbt_proj_files
        and any(
            rel.endswith((".sql", ".ddl")) and detect_sql_dialect(raw_bytes.decode("utf-8", errors="replace")) == "mysql"
            for rel, raw_bytes in file_blobs.items()
        )
    )
    if use_mysql_adapter:
        mysql_tables: dict[str, MysqlTableState] = {}
        for rel, raw_bytes in sorted(file_blobs.items()):
            if not rel.endswith((".sql", ".ddl")):
                continue
            raw_sql = raw_bytes.decode("utf-8", errors="replace")
            if re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?SEMANTIC\s+VIEW\b", _sql_code_mask(raw_sql), re.IGNORECASE):
                continue
            if re.search(r"\b(?:CREATE\s+(?:TEMPORARY\s+)?TABLE|ALTER\s+TABLE|CREATE\s+(?:UNIQUE\s+)?INDEX)\b", raw_sql, re.IGNORECASE):
                apply_mysql_ddl_to_tables(rel, raw_sql, mysql_tables, default_schema=project_name)
                mysql_handled_files.add(rel)

        for _, tbl in sorted(mysql_tables.items()):
            model_id = f"model:{tbl.name}"
            pk_str = ", ".join(tbl.primary_key)
            fk_dicts = [
                {
                    "fk_columns": fk.fk_columns,
                    "parent_table": fk.parent_table,
                    "parent_qualified": fk.parent_table,
                    "pk_columns": fk.pk_columns,
                    "on_delete": fk.on_delete,
                    "on_update": fk.on_update,
                    "is_self_reference": fk.is_self_reference,
                }
                for fk in tbl.foreign_keys
            ]
            idx_dicts = [
                {"name": ix.name, "columns": ix.columns, "unique": ix.unique}
                for ix in tbl.indexes
            ]
            unindexed = find_unindexed_foreign_keys(tbl)
            unindexed_strs = [f"({', '.join(fk.fk_columns)}) -> {fk.parent_table}" for fk in unindexed]
            for fk in unindexed:
                diagnostics.append(
                    Diagnostic(
                        code="MYSQL_UNINDEXED_FK",
                        file_path=tbl.file_path,
                        node_id=model_id,
                        message=f"Foreign key ({', '.join(fk.fk_columns)}) -> {fk.parent_table} on {tbl.name} has no supporting PK/INDEX prefix.",
                    )
                )
            nodes[model_id] = DataNode(
                node_id=model_id,
                kind="model",
                name=tbl.name,
                qualified_name=tbl.qualified_name,
                domain="mysql",
                layer="oltp",
                file_path=tbl.file_path,
                grain=pk_str,
                primary_key=pk_str,
                sql_text=tbl.sql_text,
                metadata={
                    "ddl_table": True,
                    "dialect": "mysql",
                    "primary_key_columns": list(tbl.primary_key),
                    "foreign_keys": fk_dicts,
                    "indexes": idx_dicts,
                    "unindexed_foreign_keys": unindexed_strs,
                    "schema_complete": True,
                },
            )
            name_lookup[tbl.name.lower()] = model_id
            name_lookup[tbl.qualified_name.lower()] = model_id
            for col in tbl.columns.values():
                cid = f"col:{tbl.name}.{col.name}"
                is_pii, pii_tag = is_pii_column_name(col.name)
                nodes[cid] = DataNode(
                    node_id=cid,
                    kind="column",
                    name=col.name,
                    qualified_name=f"{tbl.name}.{col.name}",
                    domain="mysql",
                    layer="oltp",
                    file_path=tbl.file_path,
                    data_type=col.data_type,
                    pii_tag=pii_tag if is_pii else "",
                    unmasked_pii=is_pii,
                    metadata={
                        "parent_model": model_id,
                        "nullable": col.nullable,
                        "is_mysql_tinyint_bool": col.is_tinyint_bool,
                    },
                )
                edges.append(DataEdge(source_id=model_id, target_id=cid, kind="HAS_COLUMN"))
            for fk in tbl.foreign_keys:
                if not fk.is_self_reference:
                    edges.append(
                        DataEdge(
                            source_id=f"model:{fk.parent_table}",
                            target_id=model_id,
                            kind="DEPENDS_ON",
                            join_condition=", ".join(
                                f"{a} = {b}" for a, b in zip(fk.fk_columns, fk.pk_columns)
                            ),
                        )
                    )

    global_ddl_leaf_counts: dict[str, int] = {}
    helper_leaf_counts: dict[str, int] = {}
    ordinary_model_stems: set[str] = set()
    for rel, raw_bytes in sorted(file_blobs.items()):
        if rel in mysql_handled_files:
            continue
        is_ddl_csv = rel in ddl_csv_sql_map
        if not (rel.endswith((".sql", ".ddl")) or is_ddl_csv):
            continue
        raw_sql_scan = ddl_csv_sql_map[rel] if is_ddl_csv else raw_bytes.decode("utf-8", errors="replace")
        if re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?SEMANTIC\s+VIEW\b", _sql_code_mask(raw_sql_scan), re.IGNORECASE):
            for full_name, _ in helper_view_statements(raw_sql_scan):
                leaf = full_name.split(".")[-1].lower()
                helper_leaf_counts[leaf] = helper_leaf_counts.get(leaf, 0) + 1
            continue
        if rel.endswith(".sql"):
            ordinary_model_stems.add(Path(rel).stem.lower())
        if is_ddl_csv or rel.endswith(".ddl") or (
            _CREATE_TABLE_HEADER_RE.search(raw_sql_scan)
            and not re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+[A-Za-z0-9_.]+\s+AS\b", raw_sql_scan, re.IGNORECASE)
        ):
            for m_h in _CREATE_TABLE_HEADER_RE.finditer(raw_sql_scan):
                fn = m_h.group(1).strip().strip('"`\'').replace("`", "")
                sn = fn.split(".")[-1].strip('"`\'').lower()
                global_ddl_leaf_counts[sn] = global_ddl_leaf_counts.get(sn, 0) + 1

    for rel, raw_bytes in sorted(file_blobs.items()):
        if rel in mysql_handled_files:
            continue
        is_ddl_csv = rel in ddl_csv_sql_map
        if not (rel.endswith((".sql", ".ddl")) or is_ddl_csv):
            continue
        raw_sql = ddl_csv_sql_map[rel] if is_ddl_csv else raw_bytes.decode("utf-8", errors="replace")
        if re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?SEMANTIC\s+VIEW\b", _sql_code_mask(raw_sql), re.IGNORECASE):
            statements, mode = semantic_view_statements(raw_sql)
            if mode == "opaque":
                diagnostics.append(Diagnostic("SV_OPAQUE_TEMPLATE", rel, "", "Semantic view template could not be statically rendered; view was not indexed."))
            for full_name, query in helper_view_statements(raw_sql):
                leaf = full_name.split(".")[-1]
                if (helper_leaf_counts.get(leaf.lower(), 0) != 1
                    or leaf.lower() in ordinary_model_stems
                    or leaf.lower() in global_ddl_leaf_counts
                    or any(n.kind in ("model", "source") and n.name.lower() == leaf.lower() for n in nodes.values())):
                    diagnostics.append(Diagnostic("SV_HELPER_NAME_COLLISION", rel, "", f"Helper view {full_name} has an ambiguous leaf name; it was not indexed."))
                    continue
                try:
                    query_ast = sqlglot.parse_one(query, read="snowflake")
                except SqlglotError as exc:
                    diagnostics.append(Diagnostic("SV_HELPER_PARSE_ERROR", rel, "", f"Could not parse helper view {full_name}: {exc}"))
                    continue
                if not isinstance(query_ast, (exp.Select, exp.Union)):
                    diagnostics.append(Diagnostic("SV_HELPER_PARSE_ERROR", rel, "", f"Helper view {full_name} is not a supported SELECT or UNION query."))
                    continue
                model_id = f"model:{leaf}"
                model, children, helper_edges, _, _, helper_diags = parse_sql_model_ast(
                    model_id, leaf, rel, query, project_name
                )
                selects = list(query_ast.find_all(exp.Select))
                has_wildcard = any(
                    isinstance(p, exp.Star) or (isinstance(p, exp.Column) and isinstance(p.this, exp.Star))
                    for select in selects for p in select.expressions
                )
                meta = dict(model.metadata)
                meta.update({"helper_view": True, "schema_complete": bool(meta.get("schema_complete")) and not has_wildcard, "qualified_relation": full_name})
                # A single-table unmodified wildcard can pass through known columns.
                if isinstance(query_ast, exp.Select) and has_wildcard and not query_ast.args.get("joins") and not query_ast.args.get("with_"):
                    from_clause = query_ast.args.get("from_")
                    if from_clause is not None and isinstance(from_clause.this, exp.Table):
                        table = from_clause.this
                        for projection in query_ast.expressions:
                            star = projection if isinstance(projection, exp.Star) else (projection.this if isinstance(projection, exp.Column) and isinstance(projection.this, exp.Star) else None)
                            qualifier = projection.table if isinstance(projection, exp.Column) else ""
                            if star is not None and (not qualifier or qualifier.lower() in {table.name.lower(), table.alias_or_name.lower()}) and not any(star.args.get(key) for key in ("except_", "replace", "rename")):
                                meta["wildcard_source"] = table.name
                nodes[model_id] = replace(model, qualified_name=full_name, metadata=meta)
                name_lookup[leaf.lower()] = model_id
                name_lookup[full_name.lower()] = model_id
                for child in children:
                    nodes[child.node_id] = child
                edges.extend(helper_edges)
                diagnostics.extend(helper_diags)
                ctes = {cte.alias_or_name.lower() for cte in query_ast.find_all(exp.CTE)}
                for table in query_ast.find_all(exp.Table):
                    if table.name.lower() in ctes:
                        continue
                    qualified = ".".join(part for part in (table.catalog, table.db, table.name) if part)
                    edges.append(DataEdge(source_id=f"physical_ref:{qualified}", target_id=model_id, kind="DEPENDS_ON"))
            for statement in statements:
                v_node, child_nodes, v_edges, vqrs = parse_semantic_view_sql(rel, raw_sql if len(statements) == 1 else statement)
                if v_node is not None:
                    if v_node.metadata.get("native_verified_queries_incomplete"):
                        diagnostics.append(Diagnostic(
                            code="SV_VERIFIED_QUERY_PARSE_INCOMPLETE", file_path=rel,
                            node_id=v_node.node_id,
                            message="One or more native verified queries could not be extracted.",
                        ))
                    nodes[v_node.node_id] = v_node
                    name_lookup[v_node.name.lower()] = v_node.node_id
                    for cn in child_nodes:
                        nodes[cn.node_id] = cn
                    edges.extend(v_edges)
                    verified_queries.extend(vqrs)
            continue

        if is_ddl_csv or rel.endswith(".ddl") or (
            _CREATE_TABLE_HEADER_RE.search(raw_sql)
            and not re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+[A-Za-z0-9_.]+\s+AS\b", raw_sql, re.IGNORECASE)
        ):
            ddl_nodes, ddl_edges = parse_snowflake_ddl_schema(
                rel,
                raw_sql,
                project_name=project_name,
                leaf_counts=global_ddl_leaf_counts,
            )
            if ddl_nodes:
                for dn in ddl_nodes:
                    nodes[dn.node_id] = dn
                    if dn.kind == "model":
                        name_lookup[dn.qualified_name.lower()] = dn.node_id
                        if global_ddl_leaf_counts.get(dn.name.lower(), 0) <= 1:
                            name_lookup[dn.name.lower()] = dn.node_id
                edges.extend(ddl_edges)
                continue

        stem = Path(rel).stem
        canonical_name = stem
        for candidate in [*schema_models_meta.keys(), *manifest_models.keys()]:
            if candidate.lower() == stem.lower():
                canonical_name = candidate
                break

        m_meta = dict(schema_models_meta.get(canonical_name, {}))
        man_obj = manifest_models.get(canonical_name, {})
        if man_obj:
            man_cfg = man_obj.get("config") or {}
            man_meta = man_obj.get("meta") or {}
            if not m_meta.get("grain"):
                m_meta["grain"] = man_meta.get("grain") or man_cfg.get("grain") or ""
            if not m_meta.get("primary_key"):
                m_meta["primary_key"] = man_meta.get("primary_key") or man_cfg.get("unique_key") or ""

        model_id = f"model:{canonical_name}"
        file_sha = files_meta[rel][0]
        meta_digest = hashlib.sha256(
            json.dumps({"p": project_name, "c": canonical_name, "m": m_meta}, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()
        cache_key = f"{file_sha}:{meta_digest}"
        cached_entry = file_cache.get(rel) if file_cache else None
        if cached_entry is not None and cached_entry[0] == cache_key:
            m_node, sub_nodes, m_edges, refs, sources, diags = _deserialize_model_parse_entry(cached_entry[1])
        else:
            m_node, sub_nodes, m_edges, refs, sources, diags = parse_sql_model_ast(
                model_id=model_id,
                model_name=canonical_name,
                rel_path=rel,
                raw_sql=raw_sql,
                project_name=project_name,
                default_grain=str(m_meta.get("grain", "")),
                default_pk=str(m_meta.get("primary_key", "")),
                schema_meta=m_meta,
            )
            if updated_cache_out is not None:
                updated_cache_out[rel] = (
                    cache_key,
                    _serialize_model_parse_entry(m_node, sub_nodes, m_edges, refs, sources, diags),
                )
        nodes[model_id] = m_node
        name_lookup[canonical_name.lower()] = model_id
        for sn in sub_nodes:
            nodes[sn.node_id] = sn
        edges.extend(m_edges)
        diagnostics.extend(diags)

        for ref_target in refs:
            edges.append(
                DataEdge(
                    source_id=f"model_ref:{ref_target}",
                    target_id=model_id,
                    kind="DEPENDS_ON",
                )
            )
        for src_pkg, src_tbl in sources:
            src_id = f"source:{src_pkg}.{src_tbl}"
            if src_id not in nodes:
                nodes[src_id] = DataNode(
                    node_id=src_id,
                    kind="source",
                    name=src_tbl,
                    qualified_name=f"{src_pkg}.{src_tbl}",
                    layer="source",
                    file_path=rel,
                    # Stub created at the reference site: no sources yml or manifest declared it.
                    metadata={"source_name": src_pkg, "declared": False},
                )
            edges.append(
                DataEdge(
                    source_id=src_id,
                    target_id=model_id,
                    kind="DEPENDS_ON",
                )
            )

        if refs or sources:
            for qualified in m_node.metadata.get("physical_relations", []):
                edges.append(DataEdge(source_id=f"physical_ref:{qualified}", target_id=model_id, kind="DEPENDS_ON"))
        else:
            local_ctes = (
                {sn.name.lower() for sn in sub_nodes if sn.kind == "cte"}
                | {canonical_name.lower()}
                | {m.lower() for m in _CTE_DECL_RE.findall(m_node.sql_text)}
            )
            try:
                view_ast = sqlglot.parse_one(m_node.sql_text, read="snowflake")
                seen_phys: set[str] = set()
                for tbl_n in view_ast.find_all(exp.Table):
                    t_leaf = str(tbl_n.name or "").strip()
                    if not t_leaf or t_leaf.lower() in local_ctes:
                        continue
                    t_db = str(tbl_n.db or "").strip()
                    t_cat = str(tbl_n.catalog or "").strip()
                    qual_tbl = ".".join(p for p in (t_cat, t_db, t_leaf) if p)
                    cand_key = (qual_tbl or t_leaf).lower()
                    if cand_key not in seen_phys:
                        seen_phys.add(cand_key)
                        edges.append(
                            DataEdge(
                                source_id=f"physical_ref:{qual_tbl or t_leaf}",
                                target_id=model_id,
                                kind="DEPENDS_ON",
                            )
                        )
            except SqlglotError:
                pass

    _attach_cross_table_schema_invariants(nodes, root)

    # 4. Global Bind: Resolve symbolic references & propagate column/PII lineage
    resolved_edges: list[DataEdge] = []
    seen_edges: set[tuple[str, str, str, str, str]] = set()

    # Convert physical_ref:<table_name> edges into model:<id> edges only when the target table exists in name_lookup
    filtered_edges: list[DataEdge] = []
    node_ids_ci: dict[str, str] = {}
    for node_id in nodes:
        node_ids_ci.setdefault(node_id.lower(), node_id)

    for e in edges:
        if e.source_id.startswith("physical_ref:"):
            raw_ref = e.source_id.split(":", 1)[1]
            resolved_phys = name_lookup.get(raw_ref.lower()) or name_lookup.get(raw_ref.split(".")[-1].lower())
            if not resolved_phys:
                # Record the dropped lineage edge so a slice can say where it stops.
                target_node = nodes.get(e.target_id)
                diagnostics.append(
                    Diagnostic(
                        code="UNRESOLVED_RELATION",
                        file_path=target_node.file_path if target_node else "",
                        node_id=e.target_id,
                        message=raw_ref,
                    )
                )
                continue
            if resolved_phys == e.target_id:
                continue
            filtered_edges.append(
                DataEdge(
                    source_id=resolved_phys,
                    target_id=e.target_id,
                    kind=e.kind,
                    expression=e.expression,
                    join_type=e.join_type,
                    join_condition=e.join_condition,
                    predicate=e.predicate,
                    line=e.line,
                )
            )
        else:
            filtered_edges.append(e)
    edges = filtered_edges

    model_upstreams: dict[str, list[str]] = {}
    for e in edges:
        if e.kind == "DEPENDS_ON":
            src = e.source_id
            if src.startswith("model_ref:"):
                ref_name = src.split(":", 1)[1].lower()
                src = name_lookup.get(ref_name, f"model:{src.split(':', 1)[1]}")
            elif src.startswith("model:"):
                ref_name = src.split(":", 1)[1].lower()
                src = name_lookup.get(ref_name, src)
            tgt = e.target_id
            if tgt.startswith("model:"):
                tgt = name_lookup.get(tgt.split(":", 1)[1].lower(), tgt)
            model_upstreams.setdefault(tgt, []).append(src)

    for e in edges:
        src = e.source_id
        tgt = e.target_id
        if src.startswith("model_ref:"):
            ref_name = src.split(":", 1)[1]
            src = name_lookup.get(ref_name.lower(), f"model:{ref_name}")
        elif src.startswith("model:"):
            ref_name = src.split(":", 1)[1]
            src = name_lookup.get(ref_name.lower(), src)

        if tgt.startswith("model:"):
            ref_name = tgt.split(":", 1)[1]
            tgt = name_lookup.get(ref_name.lower(), tgt)

        if src.startswith("col_ref:"):
            col_spec = src.split(":", 1)[1]
            if "." in col_spec:
                qual_part, col_leaf = col_spec.rsplit(".", 1)
            else:
                qual_part, col_leaf = "", col_spec
            parent_owner = ""
            if tgt in nodes:
                parent_owner = str(
                    nodes[tgt].metadata.get("parent_model")
                    or nodes[tgt].metadata.get("view_id")
                    or ""
                )
            bound_col = ""
            if qual_part:
                # Strictly bind to the specified upstream model/table qualifier
                for up_mdl in model_upstreams.get(parent_owner, []):
                    if up_mdl.startswith("model:"):
                        up_name = up_mdl.split(":", 1)[1]
                        if up_name.lower() == qual_part.lower() or up_name.split(".")[-1].lower() == qual_part.lower():
                            bound_col = node_ids_ci.get(f"col:{up_name}.{col_leaf}".lower(), "")
                            if bound_col:
                                break
                if not bound_col:
                    bound_col = node_ids_ci.get(f"col:{qual_part}.{col_leaf}".lower(), "")
            else:
                for up_mdl in model_upstreams.get(parent_owner, []):
                    if up_mdl.startswith("model:"):
                        up_name = up_mdl.split(":", 1)[1]
                        bound_col = node_ids_ci.get(f"col:{up_name}.{col_leaf}".lower(), "")
                        if bound_col:
                            break
            src = bound_col or f"col:{col_leaf}"

        key = (src, tgt, e.kind, e.expression, e.predicate)
        if key not in seen_edges:
            seen_edges.add(key)
            resolved_edges.append(
                DataEdge(
                    source_id=src,
                    target_id=tgt,
                    kind=e.kind,
                    expression=e.expression,
                    join_type=e.join_type,
                    join_condition=e.join_condition,
                    predicate=e.predicate,
                    line=e.line,
                )
            )

    # 5. Propagate PII taint downstream across PROJECTS_COLUMN edges
    col_edges = [e for e in resolved_edges if e.kind == "PROJECTS_COLUMN"]
    changed = True
    while changed:
        changed = False
        for ce in col_edges:
            src_node = nodes.get(ce.source_id)
            tgt_node = nodes.get(ce.target_id)
            if (
                src_node
                and tgt_node
                and src_node.unmasked_pii
                and not tgt_node.unmasked_pii
            ):
                tgt_mask_pol = str(tgt_node.metadata.get("masking_policy") or "")
                if not is_ast_pii_masked(tgt_node.formula, tgt_mask_pol):
                    nodes[ce.target_id] = DataNode(
                        node_id=tgt_node.node_id,
                        kind=tgt_node.kind,
                        name=tgt_node.name,
                        qualified_name=tgt_node.qualified_name,
                        domain=tgt_node.domain,
                        layer=tgt_node.layer,
                        file_path=tgt_node.file_path,
                        grain=tgt_node.grain,
                        primary_key=tgt_node.primary_key,
                        formula=tgt_node.formula,
                        critical_invariant=tgt_node.critical_invariant,
                        data_type=tgt_node.data_type,
                        pii_tag=src_node.pii_tag,
                        unmasked_pii=True,
                        sql_text=tgt_node.sql_text,
                        filters=tgt_node.filters,
                        joins=tgt_node.joins,
                        metadata=tgt_node.metadata,
                    )
                    changed = True

    return WorkspaceExtraction(
        project_name=project_name,
        files=files_meta,
        nodes=nodes,
        edges=resolved_edges,
        verified_queries=verified_queries,
        diagnostics=diagnostics,
    )
