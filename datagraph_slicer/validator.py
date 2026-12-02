# Copyright 2026 Chris Cholette
# SPDX-License-Identifier: Apache-2.0

"""Offline Snowflake Semantic View Compiler-Rule Validator, Cortex YAML Metadata Scanner, and Migration Slice Builder."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any
import xml.sax.saxutils as saxutils

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
import yaml

from .ingestor import (
    _extract_balanced_block,
    _split_top_level_commas,
    classify_formula_additivity,
    is_ast_pii_masked,
    is_pii_column_name,
    parse_semantic_view_sql,
    semantic_view_statements,
)
from .slicer import _induce_relation_context
from .store import DataGraphStore

_EMAIL_LITERAL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_SSN_LITERAL_RE = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")


def _xml_escape(text: str) -> str:
    return saxutils.escape(str(text))


def _xml_attr(val: str) -> str:
    return saxutils.quoteattr(str(val))


def _strip_sql_comments(sql_text: str) -> str:
    """Remove block /* ... */ and line -- ... comments strictly outside single- or double-quoted literals."""
    out: list[str] = []
    i = 0
    n = len(sql_text)
    in_single = False
    in_double = False
    while i < n:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < n else ""
        if in_single:
            out.append(ch)
            if ch == "'" and nxt == "'":
                out.append(nxt)
                i += 2
                continue
            if ch == "'" and (i == 0 or sql_text[i - 1] != "\\"):
                in_single = False
            i += 1
        elif in_double:
            out.append(ch)
            if ch == '"' and (i == 0 or sql_text[i - 1] != "\\"):
                in_double = False
            i += 1
        else:
            if ch == "'":
                in_single = True
                out.append(ch)
                i += 1
            elif ch == '"':
                in_double = True
                out.append(ch)
                i += 1
            elif ch == "-" and nxt == "-":
                out.append(" ")
                i += 2
                while i < n and sql_text[i] != "\n":
                    i += 1
            elif ch == "/" and nxt == "*":
                out.append(" ")
                i += 2
                while i < n and not (sql_text[i] == "*" and i + 1 < n and sql_text[i + 1] == "/"):
                    i += 1
                i += 2
            else:
                out.append(ch)
                i += 1
    return "".join(out)


def _normalize_predicate_ast(pred_text: str) -> str:
    """Canonicalize a SQL predicate via SQLGlot AST (unifying != and <>, stripping table qualifiers, lowercasing identifiers while preserving string literal case)."""
    cleaned = _strip_sql_comments(pred_text).strip()
    if not cleaned:
        return ""
    try:
        ast = sqlglot.parse_one(cleaned, read="snowflake")
        for col in ast.find_all(exp.Column):
            col.set("table", None)
            if col.name:
                col.set("this", exp.Identifier(this=col.name.lower(), quoted=False))
        return " ".join(ast.sql(dialect="snowflake").split())
    except SqlglotError:
        norm = re.sub(r"!=", "<>", cleaned)
        norm = re.sub(r"\b[a-zA-Z0-9_]+\.", "", norm)
        return " ".join(norm.split())


def _split_top_level_and_ast(cond_node: exp.Expression) -> list[exp.Expression]:
    """Return top-level AND conjuncts of a predicate AST (refusing to split inside OR)."""
    if isinstance(cond_node, exp.Paren) and cond_node.this is not None:
        return _split_top_level_and_ast(cond_node.this)
    if isinstance(cond_node, exp.And):
        res: list[exp.Expression] = []
        if cond_node.this is not None:
            res.extend(_split_top_level_and_ast(cond_node.this))
        if cond_node.expression is not None:
            res.extend(_split_top_level_and_ast(cond_node.expression))
        return res
    return [cond_node]


def _is_neutral_case_else(default_node: exp.Expression | None) -> bool:
    """Return True iff CASE ELSE branch is omitted, NULL, or numeric literal 0."""
    if default_node is None or isinstance(default_node, exp.Null):
        return True
    if isinstance(default_node, exp.Paren) and default_node.this is not None:
        return _is_neutral_case_else(default_node.this)
    if isinstance(default_node, exp.Literal) and not default_node.is_string:
        try:
            return float(str(default_node.this)) == 0.0
        except ValueError:
            return False
    return False


def _case_node_positive_conjuncts(case_node: exp.Case) -> tuple[set[str], set[int]]:
    """Return (enforced_conjuncts, guarded_column_ids) for a single CASE node."""
    if not _is_neutral_case_else(case_node.args.get("default")):
        return set(), set()

    branch_sets: list[set[str]] = []
    guarded_cols: set[int] = set()
    for if_node in case_node.args.get("ifs") or []:
        if not isinstance(if_node, exp.If):
            continue
        when_cond = if_node.this
        then_val = if_node.args.get("true")
        if when_cond is None or then_val is None or _is_neutral_case_else(then_val):
            continue
        then_cols = list(then_val.find_all(exp.Column))
        if not then_cols:
            continue
        for c_node in then_cols:
            guarded_cols.add(id(c_node))
        for c_node in when_cond.find_all(exp.Column):
            guarded_cols.add(id(c_node))
        conjs = {
            norm_c
            for conj in _split_top_level_and_ast(when_cond)
            if (norm_c := _normalize_predicate_ast(conj.sql(dialect="snowflake")))
        }
        branch_sets.append(conjs)

    if not branch_sets:
        return set(), set()
    common = set(branch_sets[0])
    for bs in branch_sets[1:]:
        common &= bs
    return common, guarded_cols


def _extract_positive_case_conjuncts(expr_sql: str) -> set[str]:
    """Extract normalized top-level AND conjuncts enforced across all value columns in expr_sql."""
    try:
        ast = sqlglot.parse_one(_strip_sql_comments(expr_sql), read="snowflake")
    except SqlglotError:
        return set()
    if ast is None:
        return set()

    case_nodes = list(ast.find_all(exp.Case))
    if not case_nodes:
        return set()

    case_conj_sets: list[set[str]] = []
    all_guarded_cols: set[int] = set()
    for case_node in case_nodes:
        c_set, guarded = _case_node_positive_conjuncts(case_node)
        if not c_set:
            return set()
        case_conj_sets.append(c_set)
        all_guarded_cols |= guarded

    # Any column reference outside a valid CASE WHEN/THEN branch means unfiltered data is mixed in
    for col in ast.find_all(exp.Column):
        if id(col) not in all_guarded_cols:
            return set()

    enforced = set(case_conj_sets[0])
    for cs in case_conj_sets[1:]:
        enforced &= cs
    return enforced


class _UniqueKeyLoader(yaml.SafeLoader):
    """YAML SafeLoader that rejects duplicate mapping keys (SV_YAML_DUPLICATE_KEY)."""


def _construct_unique_mapping(loader: yaml.Loader, node: yaml.nodes.MappingNode, deep: bool = False) -> dict[Any, Any]:
    mapping: dict[Any, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in mapping:
            raise ValueError(f"Duplicate YAML mapping key '{key}'")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_unique_mapping,
)


def _has_illegal_top_level_where(raw_sql: str) -> bool:
    """Detect an illegal trailing top-level WHERE clause in CREATE SEMANTIC VIEW (outside parenthesized blocks)."""
    uncommented = _strip_sql_comments(raw_sql)
    depth = 0
    in_quote = False
    top_level_chars: list[str] = []
    for i, ch in enumerate(uncommented):
        if ch == "'" and (i == 0 or uncommented[i - 1] != "\\"):
            in_quote = not in_quote
        elif not in_quote:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth = max(0, depth - 1)
            elif depth == 0:
                top_level_chars.append(ch)
    top_level_sql = "".join(top_level_chars)
    return bool(re.search(r"\bWHERE\b", top_level_sql, re.IGNORECASE))


def validate_semantic_view_ddl(
    store: DataGraphStore,
    raw_sql: str | Path,
    *,
    file_path: str = "<inline>",
    required_predicates: list[str] | None = None,
    schema_catalog: dict[str, Any] | None = None,
    target_database: str | None = None,
    target_schema: str | None = None,
) -> dict[str, Any]:
    """Validate a Snowflake CREATE [OR REPLACE] SEMANTIC VIEW statement against compiler rules and the DataGraphStore."""
    if isinstance(raw_sql, Path):
        if file_path == "<inline>":
            file_path = str(raw_sql)
        raw_sql = raw_sql.read_text(encoding="utf-8")

    diagnostics: list[dict[str, str]] = []

    def _add_diag(code: str, severity: str, message: str) -> None:
        diagnostics.append(
            {
                "code": code,
                "severity": severity,
                "file_path": file_path,
                "message": message,
            }
        )

    statements, render_mode = semantic_view_statements(raw_sql)
    if render_mode == "opaque":
        _add_diag("SV_OPAQUE_TEMPLATE", "error", "Template could not be statically rendered; validate compiled dbt SQL instead.")
        return {"valid": False, "view_name": "", "diagnostics": diagnostics, "issues": diagnostics}
    if len(statements) > 1:
        _add_diag("SV_MULTIPLE_STATEMENTS", "error", "Multiple semantic views found; validate each compiled statement separately.")
        return {"valid": False, "view_name": "", "diagnostics": diagnostics, "issues": diagnostics}
    if render_mode == "rendered":
        _add_diag("SV_STATIC_TEMPLATE", "warning", "Static template rendering uses symbolic target locations and a static target; validate compiled dbt SQL for deployment-specific results.")

    if schema_catalog:
        age_notice = " (stale; explicitly allowed)" if schema_catalog.get("stale") else ""
        _add_diag("SV_CATALOG_SNAPSHOT", "warning", f"Physical schemas are a point-in-time snapshot from {schema_catalog['source']}, captured {schema_catalog['captured_at']}{age_notice}; this does not verify deployed definitions or future changes.")

    statement = statements[0] if statements else raw_sql
    if target_database and target_schema:
        statement = statement.replace("__TARGET_DB__", target_database).replace("__TARGET_SCHEMA__", target_schema)
    if _has_illegal_top_level_where(statement):
        _add_diag(
            "SV_INVALID_TOP_LEVEL_WHERE",
            "error",
            "CREATE SEMANTIC VIEW does not permit a top-level WHERE clause; enforce row eligibility in governed dbt marts or conditional CASE WHEN facts/metrics.",
        )

    v_node, child_nodes, _, _ = parse_semantic_view_sql(file_path, statement)
    if v_node is None:
        _add_diag(
            "SV_SYNTAX_ERROR",
            "error",
            "Statement does not contain a valid CREATE [OR REPLACE] SEMANTIC VIEW header.",
        )
        return {
            "valid": False,
            "view_name": "",
            "diagnostics": diagnostics,
            "issues": diagnostics,
        }

    meta = v_node.metadata
    table_aliases: dict[str, dict[str, Any]] = meta.get("table_aliases", {})
    relationships: list[dict[str, Any]] = meta.get("relationships", [])
    invalid_relationships: list[str] = meta.get("invalid_relationships", [])
    facts_list: list[dict[str, str]] = meta.get("facts", [])

    for bad_rel in invalid_relationships:
        _add_diag(
            "SV_INVALID_RELATIONSHIP_SYNTAX",
            "error",
            f"Malformed RELATIONSHIPS entry '{bad_rel}'; expected '<rel_name> AS <child_alias> (<fk_cols>) REFERENCES <parent_alias> (<pk_cols>)'.",
        )

    if not table_aliases:
        _add_diag(
            "SV_MISSING_TABLES",
            "error",
            f"Semantic view '{v_node.name}' must declare at least one logical table in TABLES (...).",
        )

    # Map each declared alias to its physical columns and PKs in DataGraphStore
    alias_to_store_cols: dict[str, set[str]] = {}
    alias_to_complete: dict[str, bool] = {}
    alias_to_store_pks: dict[str, list[str]] = {}
    alias_to_model_filters: dict[str, list[str]] = {}

    def known_columns(node: Any, visited: set[str] | None = None) -> set[str]:
        """Known explicit columns plus safe single-source wildcard pass-throughs."""
        visited = set(visited or ())
        if node.node_id in visited:
            return set()
        visited.add(node.node_id)
        cols = {str(r["name"]).lower() for r in store.rows(
            "SELECT n.name FROM nodes n JOIN edges e ON e.target_id = n.node_id "
            "WHERE e.source_id = ? AND e.kind IN ('HAS_COLUMN', 'PROJECTS_COLUMN') AND n.kind = 'column'",
            (node.node_id,),
        )}
        cols |= {str(name).lower() for name in (node.metadata.get("columns_meta") or {})}
        wildcard_source = node.metadata.get("wildcard_source")
        if wildcard_source:
            upstream = store.rows(
                "SELECT n.* FROM nodes n JOIN edges e ON e.source_id = n.node_id "
                "WHERE e.target_id = ? AND e.kind = 'DEPENDS_ON' AND LOWER(n.name) = LOWER(?)",
                (node.node_id, wildcard_source),
            )
            if len(upstream) == 1:
                cols |= known_columns(store._row_to_node(upstream[0]), visited)
        return cols

    for alias_low, t_info in table_aliases.items():
        short_tbl = str(t_info["table"])
        qualified = str(t_info["qualified_table"]).upper()
        catalog_cols = schema_catalog["relations"].get(qualified) if schema_catalog else None
        if catalog_cols is not None:
            phys_cols = {c.lower() for c in catalog_cols}
            alias_to_store_cols[alias_low] = phys_cols
            alias_to_complete[alias_low] = True
            alias_to_store_pks[alias_low] = []
            # A catalog's column list does not prove key uniqueness or filter semantics.
            for pk_c in [c.lower() for c in t_info.get("pk_cols", [])]:
                if pk_c not in phys_cols:
                    _add_diag("SV_UNKNOWN_COLUMN", "error", f"Declared PRIMARY KEY column '{pk_c}' on alias '{t_info['alias']}' was not present in catalog relation '{qualified}'.")
            continue
        if schema_catalog:
            _add_diag("SV_CATALOG_MISSING", "warning", f"No exact catalog entry for '{qualified}'; falling back to incomplete graph evidence where available.")
        m_rows = store.rows(
            "SELECT * FROM nodes WHERE kind IN ('model', 'source') AND LOWER(name) = LOWER(?)",
            (short_tbl,),
        )
        if schema_catalog:
            # Never let a same-leaf relation from another database or schema
            # silently stand in for a catalog miss.
            exact_rows = []
            for row in m_rows:
                candidate = store._row_to_node(row)
                candidate_name = str(candidate.metadata.get("qualified_relation") or candidate.qualified_name).upper()
                if target_database and target_schema:
                    candidate_name = candidate_name.replace("__TARGET_DB__", target_database).replace("__TARGET_SCHEMA__", target_schema)
                if candidate_name == qualified:
                    exact_rows.append(row)
            m_rows = exact_rows
        if len(m_rows) > 1:
            _add_diag("SV_AMBIGUOUS_TABLE", "error", f"Multiple indexed relations match '{qualified}'; supply an exact catalog entry.")
            alias_to_store_cols[alias_low] = set()
            alias_to_complete[alias_low] = False
            alias_to_store_pks[alias_low] = []
            continue
        if not m_rows:
            _add_diag(
                "SV_UNKNOWN_TABLE",
                "error",
                f"Logical table alias '{t_info['alias']}' references '{t_info['qualified_table']}', which was not found in the indexed warehouse; existence and columns cannot be verified.",
            )
            alias_to_store_cols[alias_low] = set()
            alias_to_complete[alias_low] = False
            alias_to_store_pks[alias_low] = []
            continue

        m_node = store._row_to_node(m_rows[0])
        phys_cols = known_columns(m_node)
        alias_to_store_cols[alias_low] = phys_cols
        is_complete = bool(phys_cols) and m_node.metadata.get("schema_complete", False)
        alias_to_complete[alias_low] = bool(is_complete)
        if not is_complete:
            _add_diag("SV_INCOMPLETE_COLUMNS", "warning", f"Indexed relation '{short_tbl}' has an incomplete or unresolved schema; known columns can be checked, but missing columns cannot be ruled out. Validate against a complete compiled schema.")

        store_pk_str = m_node.primary_key or m_node.grain or ""
        store_pks = [c.strip().lower() for c in store_pk_str.split(",") if c.strip()]
        alias_to_store_pks[alias_low] = store_pks
        alias_to_model_filters[alias_low] = list(m_node.filters)

        # Verify declared PRIMARY KEY columns exist on physical table and match composite key if table has one
        decl_pks = [c.lower() for c in t_info.get("pk_cols", [])]
        for pk_c in decl_pks:
            if is_complete and pk_c not in phys_cols:
                _add_diag(
                    "SV_UNKNOWN_COLUMN",
                    "error",
                    f"Declared PRIMARY KEY column '{pk_c}' on alias '{t_info['alias']}' does not exist on table '{short_tbl}'.",
                )
        if store_pks and decl_pks and set(store_pks) != set(decl_pks):
            missing_pk = set(store_pks) - set(decl_pks)
            if missing_pk:
                _add_diag(
                    "SV_INCOMPLETE_COMPOSITE_KEY",
                    "error",
                    f"Table '{short_tbl}' (alias '{t_info['alias']}') has composite key ({', '.join(store_pks)}) but PRIMARY KEY declaration omitted: {', '.join(sorted(missing_pk))}.",
                )

    # Also collect logical fact and dimension names per alias so METRICS can reference FACTS or physical columns
    logical_facts_by_alias: dict[str, set[str]] = {a: set() for a in table_aliases}
    for f_item in facts_list:
        f_alias = f_item["alias"].lower()
        if f_alias in logical_facts_by_alias:
            logical_facts_by_alias[f_alias].add(f_item["name"].lower())

    # Validate RELATIONSHIPS
    rel_graph: dict[str, set[str]] = {a: set() for a in table_aliases}
    for rel in relationships:
        rel_name = rel["name"]
        c_alias = rel["child_alias"].lower()
        p_alias = rel["parent_alias"].lower()
        fk_cols = [c.lower() for c in rel["fk_cols"]]
        pk_cols = [c.lower() for c in rel["pk_cols"]]

        if c_alias not in table_aliases:
            _add_diag(
                "SV_UNDECLARED_TABLE_ALIAS",
                "error",
                f"Relationship '{rel_name}' references undeclared child alias '{rel['child_alias']}'.",
            )
            continue
        if p_alias not in table_aliases:
            _add_diag(
                "SV_UNDECLARED_TABLE_ALIAS",
                "error",
                f"Relationship '{rel_name}' references undeclared parent alias '{rel['parent_alias']}'.",
            )
            continue

        if c_alias == p_alias:
            _add_diag(
                "SV_SELF_REFERENTIAL_RELATIONSHIP",
                "error",
                f"Relationship '{rel_name}' is self-referential on alias '{rel['child_alias']}'; materialize hierarchies in a governed projection.",
            )
            continue

        parent_decl_pks = [c.lower() for c in table_aliases[p_alias].get("pk_cols", [])]
        if not parent_decl_pks:
            _add_diag(
                "SV_UNDECLARED_PARENT_KEY",
                "error",
                f"Relationship '{rel_name}' references parent alias '{rel['parent_alias']}' which has no declared PRIMARY KEY in TABLES (...).",
            )
        else:
            effective_pk_cols = pk_cols or parent_decl_pks
            if len(fk_cols) != len(effective_pk_cols):
                _add_diag(
                    "SV_RELATIONSHIP_ARITY_MISMATCH",
                    "error",
                    f"Relationship '{rel_name}' maps {len(fk_cols)} FK column(s) to {len(effective_pk_cols)} parent key column(s).",
                )
            elif set(effective_pk_cols) < set(parent_decl_pks):
                missing_k = [k for k in parent_decl_pks if k not in set(effective_pk_cols)]
                _add_diag(
                    "SV_INCOMPLETE_COMPOSITE_KEY",
                    "error",
                    f"Relationship '{rel_name}' references partial composite key ({', '.join(effective_pk_cols)}) on '{rel['parent_alias']}'; missing key column(s): {', '.join(missing_k)}.",
                )
            elif set(effective_pk_cols) != set(parent_decl_pks):
                _add_diag(
                    "SV_REVERSED_OR_MISMATCHED_PARENT_KEY",
                    "error",
                    f"Relationship '{rel_name}' references ({', '.join(effective_pk_cols)}) on '{rel['parent_alias']}', which does not match its declared PRIMARY KEY ({', '.join(parent_decl_pks)}).",
                )

        # Check FK columns exist on child
        c_phys = alias_to_store_cols.get(c_alias, set())
        for fc in fk_cols:
            if alias_to_complete.get(c_alias) and fc not in c_phys:
                _add_diag(
                    "SV_UNKNOWN_COLUMN",
                    "error",
                    f"Relationship '{rel_name}' FK column '{fc}' does not exist on child table '{table_aliases[c_alias]['table']}'.",
                )

        rel_graph[c_alias].add(p_alias)

    # Detect directed cycles in rel_graph
    visiting: set[str] = set()
    visited: set[str] = set()

    def _dfs_cycle(node_a: str) -> bool:
        visiting.add(node_a)
        for nxt in rel_graph.get(node_a, set()):
            if nxt in visiting:
                return True
            if nxt not in visited and _dfs_cycle(nxt):
                return True
        visiting.remove(node_a)
        visited.add(node_a)
        return False

    for a_key in list(rel_graph.keys()):
        if a_key not in visited and _dfs_cycle(a_key):
            _add_diag(
                "SV_RELATIONSHIP_CYCLE",
                "error",
                f"Directed cycle detected in RELATIONSHIPS involving alias '{a_key}'.",
            )
            break

    # Validate column references in FACTS, DIMENSIONS, and METRICS
    def _check_expr_columns(clause_kind: str, item_name: str, expr_sql: str, default_alias: str = "") -> None:
        try:
            ast = sqlglot.parse_one(expr_sql, read="snowflake")
        except SqlglotError as exc:
            _add_diag(
                "SV_EXPRESSION_SYNTAX_ERROR",
                "error",
                f"Invalid SQL expression in {clause_kind} '{item_name}': {expr_sql} ({exc})",
            )
            return

        if clause_kind == "METRICS":
            aggs = list(ast.find_all((exp.Sum, exp.Avg, exp.Min, exp.Max, exp.Count)))
            if not aggs:
                _add_diag(
                    "SV_UNAGGREGATED_METRIC",
                    "error",
                    f"Metric '{item_name}' expression '{expr_sql}' must use an aggregate function (SUM, COUNT, AVG, MIN, MAX).",
                )
            for avg_node in ast.find_all(exp.Avg):
                operand = avg_node.this
                ratio_name = any(
                    re.search(r"(?:^|_)(?:nrr|grr|ratio|rate|pct|margin)(?:_|$)", col.name, re.IGNORECASE)
                    for col in operand.find_all(exp.Column)
                )
                variable_divisor = any(
                    any(div.expression.find_all(exp.Column))
                    for div in operand.find_all(exp.Div)
                )
                if ratio_name or variable_divisor:
                    _add_diag(
                        "SV_NON_ADDITIVE_RATIO_AVERAGING",
                        "error",
                        f"Metric '{item_name}' averages a ratio/rate column ('{avg_node.sql(dialect='snowflake')}'); use ratio-of-sums SUM(num)/NULLIF(SUM(den), 0).",
                    )

        for col in ast.find_all(exp.Column):
            c_name = col.name.lower()
            t_qual = col.table.lower() if col.table else default_alias.lower()
            if not c_name:
                continue
            if t_qual:
                if t_qual not in table_aliases:
                    _add_diag(
                        "SV_UNDECLARED_TABLE_ALIAS",
                        "error",
                        f"{clause_kind} '{item_name}' references undeclared table alias '{t_qual}' in '{col.sql(dialect='snowflake')}'.",
                    )
                    continue
                valid_cols = alias_to_store_cols.get(t_qual, set()) | logical_facts_by_alias.get(t_qual, set())
                if alias_to_complete.get(t_qual) and c_name not in valid_cols:
                    _add_diag(
                        "SV_UNKNOWN_COLUMN",
                        "error",
                        f"{clause_kind} '{item_name}' references unknown column '{col.sql(dialect='snowflake')}' (not found on '{table_aliases[t_qual]['table']}').",
                    )
            else:
                all_valid = set()
                for a_k in table_aliases:
                    all_valid |= alias_to_store_cols.get(a_k, set()) | logical_facts_by_alias.get(a_k, set())
                if all_valid and all(alias_to_complete.get(a) for a in table_aliases) and c_name not in all_valid:
                    _add_diag(
                        "SV_UNKNOWN_COLUMN",
                        "error",
                        f"{clause_kind} '{item_name}' references unknown column '{c_name}'.",
                    )

    for f_item in facts_list:
        _check_expr_columns("FACTS", f_item["name"], f_item["expr"], default_alias=f_item["alias"])

    for cn in child_nodes:
        if cn.kind == "dimension":
            _check_expr_columns("DIMENSIONS", cn.name, cn.formula, default_alias=cn.metadata.get("alias", ""))
        elif cn.kind == "measure":
            _check_expr_columns("METRICS", cn.name, cn.formula)

    # Inline FACTS into each METRICS expression to verify (a) multi-fact fan-out safety and (b) metric-reachable eligibility predicates
    def _can_reach_parent(src_a: str, dst_a: str, seen_a: set[str] | None = None) -> bool:
        visited_a = seen_a or set()
        if src_a == dst_a:
            return True
        visited_a.add(src_a)
        for nxt_a in rel_graph.get(src_a, set()):
            if nxt_a not in visited_a and _can_reach_parent(nxt_a, dst_a, visited_a):
                return True
        return False

    resolved_metric_exprs: list[str] = []
    for cn in child_nodes:
        if cn.kind != "measure":
            continue
        inlined_sql = cn.formula
        for f_item in facts_list:
            f_alias = f_item["alias"]
            f_name = f_item["name"]
            f_expr = f"({f_item['expr']})"
            if f_alias:
                inlined_sql = re.sub(
                    rf"\b{re.escape(f_alias)}\.{re.escape(f_name)}\b",
                    f_expr,
                    inlined_sql,
                    flags=re.IGNORECASE,
                )
            inlined_sql = re.sub(
                rf"(?<![A-Za-z0-9_.])\b{re.escape(f_name)}\b",
                f_expr,
                inlined_sql,
                flags=re.IGNORECASE,
            )
        resolved_metric_exprs.append(inlined_sql)
        m_owner_match = re.match(r"^\s*([A-Za-z0-9_]+)\s*\.", cn.sql_text or "")
        m_owner = m_owner_match.group(1).lower() if m_owner_match and m_owner_match.group(1).lower() in table_aliases else None
        try:
            inlined_ast = sqlglot.parse_one(inlined_sql, read="snowflake")
            for agg_node in inlined_ast.find_all((exp.Sum, exp.Avg, exp.Min, exp.Max, exp.Count)):
                agg_aliases = {
                    col.table.lower()
                    for col in agg_node.find_all(exp.Column)
                    if col.table and col.table.lower() in table_aliases
                }
                if len(agg_aliases) > 1:
                    if m_owner is not None:
                        owner_reaches_all = all(_can_reach_parent(m_owner, other_a) for other_a in agg_aliases)
                    else:
                        owner_reaches_all = any(
                            all(_can_reach_parent(root_a, other_a) for other_a in agg_aliases)
                            for root_a in agg_aliases
                        )
                    # Also check if an additive Sum/Avg adds or subtracts columns from two distinct table aliases
                    has_cross_table_add_sub = False
                    if isinstance(agg_node, (exp.Sum, exp.Avg)):
                        for arith in agg_node.find_all((exp.Add, exp.Sub)):
                            left_a = {
                                c.table.lower()
                                for c in arith.this.find_all(exp.Column)
                                if c.table and c.table.lower() in table_aliases
                            } if arith.this else set()
                            right_a = {
                                c.table.lower()
                                for c in arith.expression.find_all(exp.Column)
                                if c.table and c.table.lower() in table_aliases
                            } if arith.expression else set()
                            if left_a and right_a and left_a != right_a:
                                has_cross_table_add_sub = True
                                break
                    if not owner_reaches_all or has_cross_table_add_sub:
                        _add_diag(
                            "SV_MULTI_FACT_FANOUT_RISK",
                            "error",
                            f"Metric '{cn.name}' aggregate '{agg_node.sql(dialect='snowflake')}' mixes columns across non-functionally-determined table grains ({', '.join(sorted(agg_aliases))}); pre-aggregate each fact table to shared parent grain before combining.",
                        )
        except SqlglotError:
            pass

    # Check required eligibility predicates (either explicit or from legacy reporting views in the store)
    effective_predicates: list[str] = list(required_predicates or [])
    if not effective_predicates:
        lv_rows = store.rows("SELECT * FROM nodes WHERE kind = 'model'")
        for r in lv_rows:
            m = store._row_to_node(r)
            if ("view" in m.file_path.lower() or m.name.lower().startswith(("v_", "vw_", "rpt_"))) and not m.metadata.get("ddl_table"):
                effective_predicates.extend(m.filters)

    if effective_predicates:
        norm_mart_filters = {
            _normalize_predicate_ast(f)
            for flist in alias_to_model_filters.values()
            for f in flist
            if _normalize_predicate_ast(f)
        }
        metric_conjunct_sets: list[tuple[set[str], set[str]]] = []
        for m_sql in resolved_metric_exprs:
            pos_conjs = _extract_positive_case_conjuncts(m_sql)
            ref_a: set[str] = set()
            try:
                m_ast = sqlglot.parse_one(_strip_sql_comments(m_sql), read="snowflake")
                if m_ast is not None:
                    for col in m_ast.find_all(exp.Column):
                        if col.table and col.table.lower() in table_aliases:
                            ref_a.add(col.table.lower())
            except SqlglotError:
                pass
            if not ref_a and len(table_aliases) == 1:
                ref_a = set(table_aliases.keys())
            metric_conjunct_sets.append((pos_conjs, ref_a))

        for req_pred in effective_predicates:
            cleaned_req = _strip_sql_comments(req_pred).strip()
            if not cleaned_req:
                continue
            try:
                req_ast = sqlglot.parse_one(cleaned_req, read="snowflake")
                conjuncts = (
                    [c.sql(dialect="snowflake") for c in _split_top_level_and_ast(req_ast)]
                    if req_ast is not None
                    else [cleaned_req]
                )
            except SqlglotError:
                conjuncts = [cleaned_req]
            for conj in conjuncts:
                norm_conj = _normalize_predicate_ast(conj)
                if not norm_conj or norm_conj in norm_mart_filters:
                    continue
                req_cols: set[str] = set()
                try:
                    c_ast = sqlglot.parse_one(conj, read="snowflake")
                    if c_ast is not None:
                        req_cols = {col.name.lower() for col in c_ast.find_all(exp.Column) if col.name}
                except SqlglotError:
                    req_cols = set()

                # Identify which metrics touch a table owning req_cols (directly)
                applicable_metrics = [
                    pos_set
                    for pos_set, ref_a in metric_conjunct_sets
                    if not req_cols
                    or any(req_cols.issubset(alias_to_store_cols.get(a, set())) for a in ref_a)
                ]
                if not applicable_metrics:
                    applicable_metrics = [pos_set for pos_set, _ in metric_conjunct_sets]

                any_enforced = any(norm_conj in pos_set for pos_set, _ in metric_conjunct_sets)
                all_applicable_enforced = bool(applicable_metrics) and all(
                    norm_conj in pos_set for pos_set in applicable_metrics
                )
                if not (any_enforced and all_applicable_enforced):
                    _add_diag(
                        "SV_DROPPED_ELIGIBILITY_FILTER",
                        "error",
                        f"Required row-eligibility predicate '{conj}' is neither enforced in the underlying dbt mart nor in metric-reachable conditional Semantic View expressions.",
                    )

    errors = [d for d in diagnostics if d["severity"] == "error"]
    return {
        "valid": len(errors) == 0,
        "view_name": v_node.name,
        "tables": list(table_aliases.values()),
        "relationships": relationships,
        "facts": facts_list,
        "diagnostics": diagnostics,
        "issues": diagnostics,
    }


def validate_cortex_yaml(
    store: DataGraphStore,
    raw_yaml: str | Path,
    *,
    file_path: str = "<inline>",
) -> dict[str, Any]:
    """Validate Cortex Analyst semantic model YAML for duplicate keys, symbol grounding, and PII metadata leaks."""
    if isinstance(raw_yaml, Path):
        if file_path == "<inline>":
            file_path = str(raw_yaml)
        raw_yaml = raw_yaml.read_text(encoding="utf-8")

    diagnostics: list[dict[str, str]] = []

    def _add_diag(code: str, severity: str, message: str) -> None:
        diagnostics.append(
            {
                "code": code,
                "severity": severity,
                "file_path": file_path,
                "message": message,
            }
        )

    try:
        doc = yaml.load(raw_yaml, Loader=_UniqueKeyLoader)
    except ValueError as exc:
        if "Duplicate YAML mapping key" in str(exc):
            _add_diag("SV_YAML_DUPLICATE_KEY", "error", str(exc))
        else:
            _add_diag("SV_YAML_SYNTAX_ERROR", "error", f"Invalid YAML syntax: {exc}")
        return {"valid": False, "diagnostics": diagnostics, "issues": diagnostics}
    except yaml.YAMLError as exc:
        _add_diag("SV_YAML_SYNTAX_ERROR", "error", f"Invalid YAML syntax: {exc}")
        return {"valid": False, "diagnostics": diagnostics, "issues": diagnostics}

    if not isinstance(doc, dict):
        _add_diag("SV_YAML_SCHEMA_ERROR", "error", "Root of Cortex YAML must be a non-empty mapping.")
        return {"valid": False, "diagnostics": diagnostics, "issues": diagnostics}

    tables_list = doc.get("tables")
    if not isinstance(tables_list, list) or not tables_list:
        _add_diag(
            "SV_YAML_SCHEMA_ERROR",
            "error",
            "Cortex YAML must declare a non-empty 'tables' list.",
        )

    model_wide_cols: set[str] = set()
    for tbl_pre in (tables_list if isinstance(tables_list, list) else []):
        if not isinstance(tbl_pre, dict):
            continue
        bt_pre = tbl_pre.get("base_table")
        pt_pre = str((bt_pre.get("table") if isinstance(bt_pre, dict) else None) or tbl_pre.get("name") or "").strip()
        if not pt_pre:
            continue
        for mr_pre in store.rows(
            "SELECT * FROM nodes WHERE kind IN ('model', 'source') AND LOWER(name) = LOWER(?)",
            (pt_pre,),
        ):
            mn_pre = store._row_to_node(mr_pre)
            for dc_pre in mn_pre.metadata.get("ddl_columns", []):
                model_wide_cols.add(str(dc_pre["name"]).lower())
            for cr_pre in store.rows(
                """
                SELECT n.name
                FROM nodes n
                JOIN edges e ON e.target_id = n.node_id
                WHERE e.source_id = ? AND e.kind IN ('HAS_COLUMN', 'PROJECTS_COLUMN') AND n.kind = 'column'
                """,
                (mn_pre.node_id,),
            ):
                model_wide_cols.add(str(cr_pre["name"]).lower())
        for sec_pre in ("dimensions", "time_dimensions", "measures", "metrics", "facts"):
            sv_pre = tbl_pre.get(sec_pre)
            if isinstance(sv_pre, list):
                for ci_pre in sv_pre:
                    if isinstance(ci_pre, dict) and ci_pre.get("name"):
                        model_wide_cols.add(str(ci_pre["name"]).lower())

    # Scan sample_values, verified_queries, and column grounding against store
    for tbl in (tables_list if isinstance(tables_list, list) else []):
        if not isinstance(tbl, dict):
            _add_diag("SV_YAML_SCHEMA_ERROR", "error", "Each entry in 'tables' must be a mapping.")
            continue
        raw_base_tbl = tbl.get("base_table")
        if raw_base_tbl is not None and not isinstance(raw_base_tbl, dict):
            _add_diag("SV_YAML_SCHEMA_ERROR", "error", "'base_table' must be a mapping.")
            base_tbl: dict[str, Any] = {}
        else:
            base_tbl = raw_base_tbl or {}
        phys_table = str(base_tbl.get("table") or tbl.get("name") or "").strip()
        if not phys_table:
            _add_diag("SV_YAML_SCHEMA_ERROR", "error", "Table entry in Cortex YAML is missing 'name' or 'base_table.table'.")
            continue

        store_cols: set[str] = set()
        m_rows = store.rows(
            "SELECT * FROM nodes WHERE kind IN ('model', 'source') AND LOWER(name) = LOWER(?)",
            (phys_table,),
        )
        if not m_rows:
            _add_diag(
                "SV_CORTEX_UNKNOWN_TABLE",
                "error",
                f"Cortex YAML table '{phys_table}' does not exist in the indexed warehouse.",
            )
        else:
            for mr in m_rows:
                m_node = store._row_to_node(mr)
                for dc in m_node.metadata.get("ddl_columns", []):
                    store_cols.add(str(dc["name"]).lower())
                c_rows = store.rows(
                    """
                    SELECT n.name
                    FROM nodes n
                    JOIN edges e ON e.target_id = n.node_id
                    WHERE e.source_id = ? AND e.kind IN ('HAS_COLUMN', 'PROJECTS_COLUMN') AND n.kind = 'column'
                    """,
                    (m_node.node_id,),
                )
                for cr in c_rows:
                    store_cols.add(str(cr["name"]).lower())

        logical_names: set[str] = set()
        for section in ("dimensions", "time_dimensions", "measures", "metrics", "facts"):
            sec_val = tbl.get(section)
            if sec_val is not None and not isinstance(sec_val, list):
                _add_diag("SV_YAML_SCHEMA_ERROR", "error", f"Section '{section}' on table '{phys_table}' must be a list.")
                continue
            for col_item in sec_val or []:
                if isinstance(col_item, dict) and col_item.get("name"):
                    logical_names.add(str(col_item["name"]).lower())

        for section in ("dimensions", "time_dimensions", "measures", "metrics", "facts"):
            sec_val = tbl.get(section)
            if not isinstance(sec_val, list):
                continue
            for col_item in sec_val:
                if not isinstance(col_item, dict):
                    _add_diag("SV_YAML_SCHEMA_ERROR", "error", f"Items in '{section}' on table '{phys_table}' must be mappings.")
                    continue
                c_name = str(col_item.get("name", ""))
                c_expr = str(col_item.get("expr") or c_name).strip()
                if store_cols and c_expr:
                    valid_refs = store_cols | logical_names
                    valid_expr_refs = valid_refs | model_wide_cols
                    if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", c_expr):
                        if c_expr.lower() not in valid_refs:
                            _add_diag(
                                "SV_CORTEX_UNKNOWN_COLUMN",
                                "error",
                                f"Cortex YAML {section} '{c_name}' references column '{c_expr}' which does not exist on table '{phys_table}'.",
                            )
                    else:
                        try:
                            expr_ast = sqlglot.parse_one(c_expr, read="snowflake")
                            for ref_col in expr_ast.find_all(exp.Column):
                                rc_name = ref_col.name.lower()
                                if rc_name and rc_name not in valid_expr_refs:
                                    _add_diag(
                                        "SV_CORTEX_UNKNOWN_COLUMN",
                                        "error",
                                        f"Cortex YAML {section} '{c_name}' expression '{c_expr}' references unknown column '{ref_col.name}' on table '{phys_table}'.",
                                    )
                        except SqlglotError as exc:
                            _add_diag(
                                "SV_CORTEX_EXPRESSION_SYNTAX_ERROR",
                                "error",
                                f"Invalid SQL expression in Cortex YAML {section} '{c_name}': '{c_expr}' ({exc}).",
                            )

                is_pii, _ = is_pii_column_name(c_name)
                if section in {"dimensions", "time_dimensions"} and c_expr:
                    try:
                        c_ast = sqlglot.parse_one(c_expr, read="snowflake")
                        has_raw_pii_col = any(
                            is_pii_column_name(col.name)[0] for col in c_ast.find_all(exp.Column) if col.name
                        )
                    except SqlglotError:
                        has_raw_pii_col = is_pii_column_name(c_expr)[0]
                    if has_raw_pii_col and not is_ast_pii_masked(c_expr):
                        _add_diag(
                            "SV_METADATA_PII_LEAK",
                            "error",
                            f"Cortex YAML {section} '{c_name}' exposes raw PII column without masking.",
                        )
                sv_list = col_item.get("sample_values")
                if sv_list is not None and not isinstance(sv_list, list):
                    _add_diag("SV_YAML_SCHEMA_ERROR", "error", f"'sample_values' for '{c_name}' must be a list.")
                    sv_list = []
                for sv in sv_list or []:
                    sv_str = str(sv)
                    if _EMAIL_LITERAL_RE.search(sv_str) or _SSN_LITERAL_RE.search(sv_str) or is_pii:
                        _add_diag(
                            "SV_METADATA_PII_LEAK",
                            "error",
                            f"PII leak in sample_values for '{c_name}' ('<REDACTED_PII>'): Snowflake masking policies do not mask YAML sample_values metadata.",
                        )

    vqs_raw = doc.get("verified_queries")
    if vqs_raw is not None and not isinstance(vqs_raw, list):
        _add_diag("SV_YAML_SCHEMA_ERROR", "error", "'verified_queries' must be a list.")
        vqs_raw = []
    for vq in vqs_raw or []:
        if not isinstance(vq, dict):
            _add_diag("SV_YAML_SCHEMA_ERROR", "error", "Each entry in 'verified_queries' must be a mapping.")
            continue
        q_sql = str(vq.get("sql", ""))
        vq_label = str(vq.get("name") or vq.get("question") or "<unnamed>")
        if q_sql.strip():
            try:
                parsed_vqs = [s for s in sqlglot.parse(q_sql, read="snowflake") if s is not None]
                if (
                    len(parsed_vqs) != 1
                    or not isinstance(parsed_vqs[0], (exp.Select, exp.Union, exp.Subquery))
                    or (isinstance(parsed_vqs[0], exp.Select) and not parsed_vqs[0].expressions)
                ):
                    _add_diag(
                        "SV_VERIFIED_QUERY_SYNTAX_ERROR",
                        "error",
                        f"Invalid SQL in verified_queries '{vq_label}': expected a single SELECT query with projections.",
                    )
            except SqlglotError as exc:
                _add_diag(
                    "SV_VERIFIED_QUERY_SYNTAX_ERROR",
                    "error",
                    f"Invalid SQL in verified_queries '{vq_label}' ({type(exc).__name__}).",
                )
        if _EMAIL_LITERAL_RE.search(q_sql) or _SSN_LITERAL_RE.search(q_sql):
            _add_diag(
                "SV_METADATA_PII_LEAK",
                "error",
                f"PII literal ('<REDACTED_PII>') found in verified_queries SQL for '{vq.get('name') or vq.get('question')}'.",
            )

    errors = [d for d in diagnostics if d["severity"] == "error"]
    return {
        "valid": len(errors) == 0,
        "diagnostics": diagnostics,
        "issues": diagnostics,
    }


COMPILER_INVARIANTS_XML = """  <compiler_invariants>
    <rule code="SV_DDL_GRAMMAR">Snowflake Semantic View syntax: CREATE OR REPLACE SEMANTIC VIEW &lt;view_name&gt; TABLES (&lt;alias&gt; AS &lt;db.schema.table&gt; PRIMARY KEY (&lt;pk_cols&gt;), ...) [RELATIONSHIPS (&lt;rel_name&gt; AS &lt;child_alias&gt; (&lt;fk_cols&gt;) REFERENCES &lt;parent_alias&gt; (&lt;pk_cols&gt;), ...)] [FACTS (&lt;alias&gt;.&lt;fact&gt; AS &lt;row_expr&gt;, ...)] DIMENSIONS (&lt;alias&gt;.&lt;dim&gt; AS &lt;col_expr&gt;, ...) METRICS (&lt;alias&gt;.&lt;metric&gt; AS &lt;agg_expr&gt;, ...);</rule>
    <rule code="SV_CORTEX_YAML_GRAMMAR">Cortex Analyst YAML syntax: name: &lt;str&gt;, tables: [{name, base_table: {database, schema, table}, primary_key: {columns: [...]}, dimensions: [{name, expr, data_type}], time_dimensions: [{name, expr, data_type}], measures: [{name, expr, default_aggregation, data_type}]}], verified_queries: [{name, question, sql}].</rule>
    <rule code="SV_NO_TOP_LEVEL_WHERE">Never place a top-level WHERE clause on CREATE SEMANTIC VIEW; enforce eligibility predicates in governed dbt marts or conditional CASE WHEN facts/metrics.</rule>
    <rule code="SV_MANY_TO_ONE_RELATIONSHIPS">Every RELATIONSHIPS entry must point from child_alias (fk_cols) REFERENCES parent_alias (pk_cols) where parent_alias declares PRIMARY KEY (pk_cols) in TABLES and contains no self-references or cycles.</rule>
    <rule code="SV_RATIO_OF_SUMS">Non-additive metrics (NRR, GRR, margin, conversion rate) must be expressed as SUM(numerator) / NULLIF(SUM(denominator), 0), never AVG(ratio).</rule>
    <rule code="SV_MULTI_FACT_FANOUT_RISK">Never mix columns from distinct fact grains inside a single aggregate function; keep each metric aggregate owned by a single fact grain or functionally determined parent.</rule>
    <rule code="SV_PII_GOVERNANCE">Never expose raw PII columns (email, ssn, tax_id, phone, ipv4) in DIMENSIONS, FACTS, sample_values, or verified_queries unless masked/hashed.</rule>
  </compiler_invariants>"""


def build_migration_slice(
    store: DataGraphStore,
    *,
    target_view: str = "SV_MIGRATED_ANALYTICS",
    target_tables: list[str] | None = None,
    fmt: str = "xml",
) -> dict[str, Any]:
    """Build a bounded <migration_slice> containing physical tables (induced via Steiner tree when target_tables are given), PKs, cycle-free FK relationships, legacy view filters, and metric formulas."""
    model_rows = store.rows("SELECT * FROM nodes WHERE kind = 'model' ORDER BY name")
    all_models = [store._row_to_node(r) for r in model_rows]
    wanted = {t.lower() for t in target_tables} if target_tables else set()

    induced_ctx = None
    induced_relation_ids: set[str] = set()
    induced_legacy_ids: set[str] = set()
    if wanted:
        induced_ctx = _induce_relation_context(store, wanted, include_connected_legacy_views=True)
        induced_relation_ids = set(induced_ctx.relation_ids)
        induced_legacy_ids = set(induced_ctx.legacy_view_ids)

    physical_tables: list[dict[str, Any]] = []
    legacy_views: list[dict[str, Any]] = []
    relationships: list[dict[str, Any]] = []
    used_aliases: set[str] = set()
    table_to_alias: dict[str, str] = {}

    for m in all_models:
        is_legacy_view = (
            "view" in m.file_path.lower() or m.name.lower().startswith(("v_", "vw_", "rpt_"))
        ) and not m.metadata.get("ddl_table")
        if is_legacy_view:
            if wanted:
                sql_low = m.sql_text.lower()
                if (
                    m.node_id not in induced_legacy_ids
                    and m.name.lower() not in wanted
                    and m.qualified_name.lower() not in wanted
                    and not any(w.split(".")[-1] in sql_low for w in wanted)
                ):
                    continue
            col_rows = store.rows(
                """
                SELECT n.name, n.formula
                FROM nodes n
                JOIN edges e ON e.target_id = n.node_id
                WHERE e.source_id = ? AND e.kind IN ('HAS_COLUMN', 'PROJECTS_COLUMN') AND n.kind = 'column'
                ORDER BY n.rowid
                """,
                (m.node_id,),
            )
            legacy_views.append(
                {
                    "name": m.name,
                    "file": m.file_path,
                    "grain": m.grain,
                    "filters": list(m.filters),
                    "joins": list(m.joins),
                    "columns": [
                        {"name": str(r["name"]), "expr": str(r["formula"] or "")}
                        for r in col_rows
                    ],
                }
            )
            continue

        if (
            wanted
            and m.node_id not in induced_relation_ids
            and m.name.lower() not in wanted
            and m.qualified_name.lower() not in wanted
        ):
            continue

        # Generate clean unambiguous alias
        base_alias = "".join(part[0] for part in m.name.lower().split("_") if part) or m.name[:3].lower()
        if len(base_alias) < 2:
            base_alias = m.name[:3].lower()
        alias = base_alias
        idx = 2
        while alias in used_aliases:
            alias = f"{base_alias}{idx}"
            idx += 1
        used_aliases.add(alias)
        table_to_alias[m.name.lower()] = alias
        table_to_alias[m.qualified_name.lower()] = alias

        col_rows = store.rows(
            """
            SELECT n.name, n.formula, n.data_type, n.pii_tag
            FROM nodes n
            JOIN edges e ON e.target_id = n.node_id
            WHERE e.source_id = ? AND e.kind IN ('HAS_COLUMN', 'PROJECTS_COLUMN') AND n.kind = 'column'
            ORDER BY n.rowid
            """,
            (m.node_id,),
        )
        seen_c_names: set[str] = set()
        cols: list[dict[str, str]] = []
        for r in col_rows:
            nm = str(r["name"])
            if nm in seen_c_names:
                continue
            seen_c_names.add(nm)
            cols.append(
                {
                    "name": nm,
                    "type": str(r["data_type"] or ""),
                    "expr": str(r["formula"] or ""),
                    "pii_tag": str(r["pii_tag"] or ""),
                }
            )
        physical_tables.append(
            {
                "alias": alias,
                "name": m.name,
                "qualified_name": m.qualified_name,
                "primary_key": m.primary_key or m.grain or "",
                "filters": list(m.filters),
                "columns": cols,
                "foreign_keys": m.metadata.get("foreign_keys", []),
            }
        )

    # Extract cycle-free child(FK) -> parent(PK) relationships (blocking 1-hop self-refs and 2+ hop cycles)
    rel_adj: dict[str, set[str]] = {pt["alias"]: set() for pt in physical_tables}

    def _can_reach(src_a: str, dst_a: str, seen: set[str] | None = None) -> bool:
        visited_a = seen or set()
        if src_a == dst_a:
            return True
        visited_a.add(src_a)
        for nxt_a in rel_adj.get(src_a, set()):
            if nxt_a not in visited_a and _can_reach(nxt_a, dst_a, visited_a):
                return True
        return False

    for pt in physical_tables:
        c_alias = pt["alias"]
        for fk in pt.get("foreign_keys", []):
            if fk.get("is_self_reference"):
                continue
            p_tbl = str(fk.get("parent_table", "")).lower()
            p_alias = table_to_alias.get(p_tbl)
            if not p_alias or p_alias == c_alias:
                continue
            # If p_alias can already reach c_alias, adding c_alias -> p_alias would create a cycle
            if _can_reach(p_alias, c_alias):
                continue
            rel_adj.setdefault(c_alias, set()).add(p_alias)
            fk_cols = fk.get("fk_columns", [])
            pk_cols = fk.get("pk_columns", [])
            rel_name = f"{pt['name'].lower()}_to_{p_tbl.split('.')[-1]}"
            relationships.append(
                {
                    "name": rel_name,
                    "child_alias": c_alias,
                    "child_table": pt["name"],
                    "fk_columns": ", ".join(fk_cols),
                    "parent_alias": p_alias,
                    "parent_table": fk.get("parent_table", ""),
                    "pk_columns": ", ".join(pk_cols),
                }
            )

    wanted_leaves = {w.split(".")[-1].lower() for w in wanted}
    bridge_tables_added = [
        pt["name"]
        for pt in physical_tables
        if pt["name"].lower() not in wanted
        and pt["qualified_name"].lower() not in wanted
        and pt["name"].split(".")[-1].lower() not in wanted_leaves
    ]

    payload = {
        "target_view": target_view,
        "tables": physical_tables,
        "physical_tables": physical_tables,
        "relationships": relationships,
        "legacy_views": legacy_views,
        "steiner_induction": (
            {
                "algorithm": induced_ctx.algorithm,
                "optimality": induced_ctx.optimality,
                "connector_cost": induced_ctx.connector_cost,
                "complete": induced_ctx.complete,
                "induced_relation_ids": sorted(induced_ctx.relation_ids),
                "bridge_tables_added": bridge_tables_added,
                "connected_views": [lv["name"] for lv in legacy_views],
            }
            if induced_ctx is not None
            else None
        ),
    }

    if fmt == "json":
        payload["rendered"] = json.dumps(payload, indent=2)
        return payload

    lines = [f'<migration_slice target_view={_xml_attr(target_view)}>']
    lines.append(COMPILER_INVARIANTS_XML)

    lines.append("  <candidate_tables>")
    for pt in physical_tables:
        col_summary = ", ".join(
            f"{c['name']}:{c['type']}" if c["type"] else c["name"]
            for c in pt["columns"]
        )
        filters_attr = f' governed_filters={_xml_attr("; ".join(pt["filters"]))}' if pt["filters"] else ""
        lines.append(
            f'    <table alias={_xml_attr(pt["alias"])} qualified_name={_xml_attr(pt["qualified_name"])} '
            f'primary_key={_xml_attr(pt["primary_key"])}{filters_attr} columns={_xml_attr(col_summary)} />'
        )
    lines.append("  </candidate_tables>")

    lines.append("  <verified_relationships>")
    for r in relationships:
        ddl_str = f"{r['name']} AS {r['child_alias']} ({r['fk_columns']}) REFERENCES {r['parent_alias']} ({r['pk_columns']})"
        lines.append(
            f'    <relationship ddl={_xml_attr(ddl_str)} />'
        )
    lines.append("  </verified_relationships>")

    if legacy_views:
        lines.append("  <legacy_reporting_views_to_migrate>")
        for lv in legacy_views:
            lines.append(
                f'    <legacy_view name={_xml_attr(lv["name"])} file={_xml_attr(lv["file"])} '
                f'grain={_xml_attr(lv["grain"])} mandatory_where={_xml_attr("; ".join(lv["filters"]))}>'
            )
            for c in lv["columns"]:
                lines.append(f'      <projection name={_xml_attr(c["name"])} expr={_xml_attr(c["expr"])} />')
            lines.append("    </legacy_view>")
        lines.append("  </legacy_reporting_views_to_migrate>")

    lines.append("</migration_slice>")
    payload["rendered"] = "\n".join(lines)
    return payload
