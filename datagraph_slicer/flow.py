# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""Column-level lineage & Root-Cause Analysis (RCA) flow engine across dbt CTEs, marts, and Semantic Views."""

from __future__ import annotations

import json
import re
from typing import Any

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from .ingestor import AnchorNotFoundError, DataNode, normalize_sql_expr_alias_independent
from .store import DataGraphStore


def _resolve_flow_endpoint(
    store: DataGraphStore,
    token: str,
    metric: str,
    exclude_node_id: str = "",
) -> DataNode:
    """Resolve a flow endpoint token ('mart', 'erp', 'netsuite', model name, or view name) purely from graph metadata."""
    clean = token.strip()
    try:
        node = store.resolve_anchor(
            clean, preferred_kinds=("model", "semantic_view", "measure", "column", "cte")
        )
        if node.kind in {"column", "cte"}:
            parent_model = str(node.metadata.get("parent_model") or "")
            if parent_model:
                pid = parent_model if parent_model.startswith("model:") else f"model:{parent_model}"
                p_node = store.get_node(pid)
                if p_node and p_node.node_id != exclude_node_id:
                    return p_node
        if node.node_id != exclude_node_id:
            return node
    except AnchorNotFoundError:
        pass

    # Rank all models and semantic views by token overlap against name, layer, domain, sql_text, and whether they define `metric`
    tokens = set(re.findall(r"[a-z0-9]+", clean.lower()))
    # Include common domain stem synonyms (e.g. 'netsuite' <-> 'erp' / 'gl')
    expanded_tokens = set(tokens)
    if "netsuite" in tokens or "erp" in tokens or "gl" in tokens:
        expanded_tokens.update({"netsuite", "erp", "gl", "reconciliation", "accounting"})
    if "mart" in tokens or "booking" in tokens or "order" in tokens:
        expanded_tokens.update({"marts", "order", "fulfillment", "booking"})

    candidates = [
        store._row_to_node(r)
        for r in store.rows("SELECT * FROM nodes WHERE kind IN ('model', 'semantic_view')")
    ]
    metric_owners = {
        str(r["file_path"])
        for r in store.rows(
            "SELECT file_path FROM nodes WHERE kind IN ('column', 'measure') AND LOWER(name) = LOWER(?)",
            (metric,),
        )
    }

    scored: list[tuple[float, DataNode]] = []
    for cand in candidates:
        if cand.node_id == exclude_node_id:
            continue
        haystack = set(
            re.findall(
                r"[a-z0-9]+",
                f"{cand.name} {cand.domain} {cand.layer} {cand.file_path} {cand.sql_text}".lower(),
            )
        )
        overlap = len(expanded_tokens & haystack)
        if overlap == 0:
            continue
        score = float(overlap * 5)
        if cand.file_path in metric_owners:
            score += 10.0
        if cand.kind == "model" and cand.layer == "marts":
            score += 3.0
        # Prefer non-reconciliation operational mart when query asks for generic 'mart'
        if tokens == {"mart"} and "reconciliation" not in cand.name.lower() and "ledger" not in cand.name.lower():
            score += 4.0
        scored.append((score, cand))

    if scored:
        scored.sort(key=lambda pair: (-pair[0], pair[1].kind != "model", pair[1].name))
        return scored[0][1]

    raise AnchorNotFoundError(token)


def _iter_and_conjuncts(node: exp.Expression) -> list[exp.Expression]:
    """Flatten top-level AND conjuncts of a SQL expression without splitting OR."""
    if isinstance(node, exp.Paren) and node.this is not None:
        return _iter_and_conjuncts(node.this)
    if isinstance(node, exp.And):
        res: list[exp.Expression] = []
        if node.this is not None:
            res.extend(_iter_and_conjuncts(node.this))
        if node.expression is not None:
            res.extend(_iter_and_conjuncts(node.expression))
        return res
    return [node]


def _extract_equi_join_right_pk_matches(on_clause: str, right_qualifiers: set[str]) -> set[str]:
    """Return right-table column names bound by distinct cross-relation conjunctive equality predicates."""
    bound_right_cols: set[str] = set()
    try:
        on_ast = sqlglot.parse_one(on_clause, read="snowflake")
    except SqlglotError:
        return bound_right_cols
    if on_ast is None:
        return bound_right_cols

    for conj in _iter_and_conjuncts(on_ast):
        if not isinstance(conj, exp.EQ):
            continue
        lhs, rhs = conj.this, conj.expression
        if not (isinstance(lhs, exp.Column) and isinstance(rhs, exp.Column)):
            continue
        lq, rq = (lhs.table or "").lower(), (rhs.table or "").lower()
        ln, rn = (lhs.name or "").lower(), (rhs.name or "").lower()
        if (lq, ln) == (rq, rn):
            continue
        if rq in right_qualifiers and lq not in right_qualifiers and rn:
            bound_right_cols.add(rn)
        elif lq in right_qualifiers and rq not in right_qualifiers and ln:
            bound_right_cols.add(ln)
    return bound_right_cols


def _assess_join_fan_out_risk(store: DataGraphStore, join_str: str) -> str:
    """Compare joined table's declared grain/PK against ON columns to classify fan-out risk ('none', 'possible', 'unknown')."""
    m = re.search(
        r"JOIN\s+([A-Za-z0-9_.]+)(?:\s+(?:AS\s+)?([A-Za-z0-9_]+))?\s+ON\s+(.+)$",
        join_str,
        re.IGNORECASE,
    )
    if not m:
        return "unknown"
    raw_tbl, raw_alias, on_clause = m.group(1), m.group(2), m.group(3)
    short_tbl = raw_tbl.split(".")[-1].split("__")[-1]
    right_qualifiers = {short_tbl.lower(), raw_tbl.lower()}
    if raw_alias and raw_alias.upper() not in {"ON", "USING"}:
        right_qualifiers.add(raw_alias.lower())

    rows = store.rows(
        "SELECT grain, primary_key FROM nodes WHERE kind IN ('model', 'source') AND LOWER(name) = LOWER(?)",
        (short_tbl,),
    )
    if not rows:
        return "unknown"
    grain_str = str(rows[0]["primary_key"] or rows[0]["grain"] or "")
    grain_cols = {c.strip().lower() for c in grain_str.split(",") if c.strip()}
    if not grain_cols:
        return "unknown"

    bound_right_cols = _extract_equi_join_right_pk_matches(on_clause, right_qualifiers)
    return "none" if grain_cols.issubset(bound_right_cols) else "possible"


def _collect_lineage_chain(store: DataGraphStore, node: DataNode, metric: str) -> dict[str, Any]:
    """Collect the upstream model chain, CTE steps, column formulas, joins, and WHERE predicates for a target."""
    sem_view: DataNode | None = None
    if node.kind == "measure":
        view_id = str(node.metadata.get("view_id") or "")
        if view_id:
            sem_view = store.get_node(view_id)
        up_models = [
            t["table"] for t in node.metadata.get("upstream_tables", []) if t.get("table")
        ]
        primary_model = (
            store.resolve_anchor(up_models[0], preferred_kinds=("model",))
            if up_models
            else (sem_view or node)
        )
    elif node.kind == "semantic_view":
        sem_view = node
        up_models = [
            t["table"] for t in node.metadata.get("upstream_tables", []) if t.get("table")
        ]
        primary_model = (
            store.resolve_anchor(up_models[0], preferred_kinds=("model",))
            if up_models
            else node
        )
    elif node.kind in {"column", "cte"}:
        parent_model = str(node.metadata.get("parent_model") or "")
        pid = parent_model if parent_model.startswith("model:") else f"model:{parent_model}"
        p_node = store.get_node(pid) if parent_model else None
        primary_model = p_node or node
    else:
        primary_model = node

    visited: list[DataNode] = []
    seen_ids: set[str] = set()
    queue = [primary_model]
    while queue:
        curr = queue.pop(0)
        if curr.node_id in seen_ids:
            continue
        seen_ids.add(curr.node_id)
        visited.append(curr)
        up_rows = store.rows(
            "SELECT source_id FROM edges WHERE target_id = ? AND kind = 'DEPENDS_ON'",
            (curr.node_id,),
        )
        for r in up_rows:
            up_node = store.get_node(str(r["source_id"]))
            if up_node and up_node.kind in {"model", "source"} and up_node.node_id not in seen_ids:
                queue.append(up_node)

    # Also collect downstream models that project or reference `metric` so single-column flow shows full staging -> int -> mart path
    down_queue = [primary_model]
    seen_down: set[str] = {primary_model.node_id}
    downstream_models: list[DataNode] = []
    while down_queue:
        curr = down_queue.pop(0)
        down_rows = store.rows(
            "SELECT target_id FROM edges WHERE source_id = ? AND kind = 'DEPENDS_ON'",
            (curr.node_id,),
        )
        for r in down_rows:
            dn_node = store.get_node(str(r["target_id"]))
            if dn_node and dn_node.kind == "model" and dn_node.node_id not in seen_down:
                seen_down.add(dn_node.node_id)
                downstream_models.append(dn_node)
                down_queue.append(dn_node)

    if sem_view is None:
        sv_rows = store.rows(
            """
            SELECT n.* FROM edges e
            JOIN nodes n ON n.node_id = e.target_id
            WHERE e.source_id = ? AND e.kind = 'DEPENDS_ON' AND n.kind = 'semantic_view'
            """,
            (primary_model.node_id,),
        )
        if sv_rows:
            sem_view = store._row_to_node(sv_rows[0])

    watched_terms = {metric.lower()}
    if node.kind == "measure" and node.formula:
        for tok in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", node.formula):
            if tok.upper() not in {"SUM", "AVG", "MIN", "MAX", "COUNT", "DISTINCT", "NULLIF", "COALESCE", "CASE", "WHEN", "THEN", "ELSE", "END"}:
                watched_terms.add(tok.lower())

    ctes: list[dict[str, Any]] = []
    all_filters: list[dict[str, str]] = []
    all_joins: list[dict[str, str]] = []
    metric_transformations: list[dict[str, Any]] = []

    ordered_models = list(reversed(visited)) + [
        dm for dm in downstream_models if dm.node_id not in seen_ids
    ]
    for mdl in ordered_models:
        if mdl.kind != "model":
            continue
        cte_rows = store.rows(
            "SELECT * FROM nodes WHERE kind = 'cte' AND file_path = ? ORDER BY rowid",
            (mdl.file_path,),
        )
        for c_row in cte_rows:
            c_node = store._row_to_node(c_row)
            ctes.append(
                {
                    "cte": c_node.qualified_name,
                    "grain": c_node.grain,
                    "filters": list(c_node.filters),
                    "joins": list(c_node.joins),
                }
            )
            for f in c_node.filters:
                all_filters.append(
                    {
                        "location": c_node.qualified_name,
                        "predicate": f,
                        "conjunct_norm": normalize_sql_expr_alias_independent(f),
                    }
                )
            for j in c_node.joins:
                all_joins.append(
                    {
                        "location": c_node.qualified_name,
                        "join": j,
                        "fan_out_risk": _assess_join_fan_out_risk(store, j),
                    }
                )

            for alias, expr_sql, ref_cols, is_agg in c_node.metadata.get("projections", []):
                if (
                    any(wt in alias.lower() for wt in watched_terms)
                    or any(wt in rc.lower() for wt in watched_terms for rc in ref_cols)
                    or "amount" in expr_sql.lower()
                    or "revenue" in alias.lower()
                    or "arr" in alias.lower()
                ):
                    metric_transformations.append(
                        {
                            "step": c_node.qualified_name,
                            "column": alias,
                            "expression": expr_sql,
                            "expr_norm": normalize_sql_expr_alias_independent(expr_sql),
                            "is_aggregation": bool(is_agg),
                        }
                    )

        cte_filter_norms = {
            normalize_sql_expr_alias_independent(f)
            for c_row in cte_rows
            for f in store._row_to_node(c_row).filters
        }
        for mf in mdl.filters:
            mf_norm = normalize_sql_expr_alias_independent(mf)
            if mf_norm not in cte_filter_norms:
                all_filters.append(
                    {
                        "location": mdl.qualified_name,
                        "predicate": mf,
                        "conjunct_norm": mf_norm,
                    }
                )
        cte_joins = {
            j
            for c_row in cte_rows
            for j in store._row_to_node(c_row).joins
        }
        for mj in mdl.joins:
            if mj not in cte_joins:
                all_joins.append(
                    {
                        "location": mdl.qualified_name,
                        "join": mj,
                        "fan_out_risk": _assess_join_fan_out_risk(store, mj),
                    }
                )

        col_rows = store.rows(
            "SELECT * FROM nodes WHERE kind = 'column' AND file_path = ?",
            (mdl.file_path,),
        )
        for col_r in col_rows:
            col_n = store._row_to_node(col_r)
            if col_n.name.lower() not in watched_terms:
                continue
            metric_transformations.append(
                {
                    "step": mdl.qualified_name,
                    "column": col_n.name,
                    "expression": col_n.formula,
                    "expr_norm": normalize_sql_expr_alias_independent(col_n.formula),
                    "is_aggregation": bool(col_n.metadata.get("is_agg")),
                }
            )

    invariant = ""
    if sem_view:
        m_rows = store.rows(
            "SELECT * FROM nodes WHERE kind = 'measure' AND file_path = ? AND LOWER(name) = LOWER(?)",
            (sem_view.file_path, metric),
        )
        if m_rows:
            m_node = store._row_to_node(m_rows[0])
            invariant = m_node.critical_invariant
            metric_transformations.append(
                {
                    "step": sem_view.name,
                    "column": m_node.name,
                    "expression": m_node.formula,
                    "expr_norm": normalize_sql_expr_alias_independent(m_node.formula),
                    "is_aggregation": True,
                }
            )

    return {
        "endpoint": node.name,
        "primary_model": primary_model.name,
        "semantic_view": sem_view.name if sem_view else "",
        "grain": primary_model.grain or (sem_view.grain if sem_view else ""),
        "upstream_models": [m.name for m in visited],
        "ctes": ctes,
        "filters": all_filters,
        "joins": all_joins,
        "transformations": metric_transformations,
        "critical_invariant": invariant,
    }


def trace_flow(
    store: DataGraphStore,
    *,
    metric: str,
    from_target: str | None = None,
    to_target: str | None = None,
    direction: str = "backward",
    data_only: bool = False,
    fmt: str = "markdown",
    check_freshness: bool = False,
) -> dict[str, Any]:
    """Trace column-level CTE flow or run a comparative RCA flow diff between two warehouse endpoints."""
    with store.read_snapshot(check_freshness=check_freshness):
        if from_target and to_target:
            left_node = _resolve_flow_endpoint(store, from_target, metric)
            right_node = _resolve_flow_endpoint(
                store, to_target, metric, exclude_node_id=left_node.node_id
            )
            left_chain = _collect_lineage_chain(store, left_node, metric)
            right_chain = _collect_lineage_chain(store, right_node, metric)

            left_up = set(left_chain["upstream_models"])
            right_up = set(right_chain["upstream_models"])
            shared_upstreams = [m for m in left_chain["upstream_models"] if m in right_up]

            if left_chain["primary_model"] in right_up or right_chain["primary_model"] in left_up:
                topology_case = "lineal"
            elif shared_upstreams:
                topology_case = "forked"
            else:
                topology_case = "disjoint"

            left_preds = {f["conjunct_norm"]: f for f in left_chain["filters"]}
            right_preds = {f["conjunct_norm"]: f for f in right_chain["filters"]}

            only_in_from = [
                {"predicate": f["predicate"], "location": f["location"]}
                for norm, f in left_preds.items()
                if norm not in right_preds
            ]
            only_in_to = [
                {"predicate": f["predicate"], "location": f["location"]}
                for norm, f in right_preds.items()
                if norm not in left_preds
            ]

            payload: dict[str, Any] = {
                "schema": "datagraph-flow-v1",
                "mode": "comparative_rca",
                "case": topology_case,
                "topology_case": topology_case,
                "lca_models": [f"model:{m}" for m in shared_upstreams],
                "metric": metric,
                "from": left_chain,
                "to": right_chain,
                "shared_upstream_models": shared_upstreams,
                "filter_divergences": {
                    "only_in_from": only_in_from,
                    "only_in_to": only_in_to,
                },
                "grain_comparison": {
                    "from_grain": left_chain["grain"],
                    "to_grain": right_chain["grain"],
                },
            }
            payload["rendered"] = render_flow_output(payload, fmt=fmt, data_only=data_only)
            return payload

        target_str = from_target or to_target or metric
        target_node = _resolve_flow_endpoint(store, target_str, metric)
        chain = _collect_lineage_chain(store, target_node, metric)
        if data_only:
            chain["filters"] = []
            chain["joins"] = []
        steps = [
            {
                "step": t["step"],
                "column": t["column"],
                "expression": t["expression"],
                "filter_predicates": [] if data_only else [f["predicate"] for f in chain["filters"] if f["location"] == t["step"]],
                "joins": [] if data_only else [j["join"] for j in chain["joins"] if j["location"] == t["step"]],
            }
            for t in chain["transformations"]
        ]
        if direction == "backward":
            steps = list(reversed(steps))
        payload = {
            "schema": "datagraph-flow-v1",
            "mode": "single_lineage",
            "direction": direction,
            "data_only": data_only,
            "metric": metric,
            "chain": chain,
            "steps": steps,
        }
        payload["rendered"] = render_flow_output(payload, fmt=fmt, data_only=data_only)
        return payload


def render_flow_output(payload: dict[str, Any], *, fmt: str = "markdown", data_only: bool = False) -> str:
    if fmt == "json":
        clean = {k: v for k, v in payload.items() if k != "rendered"}
        return json.dumps(clean, indent=2)

    if payload.get("mode") == "comparative_rca":
        left = payload["from"]
        right = payload["to"]
        divs = payload["filter_divergences"]
        lines = [
            f"# DataFlow RCA: `{payload['metric']}` (`{left['primary_model']}` vs. `{right['semantic_view'] or right['primary_model']}`) · case=`{payload.get('case', 'forked')}`",
            "",
            "## 1. Shared Upstream Lineage & Grain Comparison",
            f"- **Shared Upstream Models**: {', '.join(f'`{m}`' for m in payload['shared_upstream_models']) or 'None'}",
            f"- **From (`{left['primary_model']}` → `{left['semantic_view']}`) Grain**: `{left['grain']}`",
            f"- **To (`{right['primary_model']}` → `{right['semantic_view']}`) Grain**: `{right['grain']}`",
        ]
        if not data_only:
            lines.extend(["", "## 2. Root-Cause Filter Divergences (Where Rows Drop Out)"])
            if divs["only_in_from"]:
                lines.append(
                    f"### Predicates applied in `{left['primary_model']}` (dropped before `{left['semantic_view']}`):"
                )
                for item in divs["only_in_from"]:
                    lines.append(f"- `{item['location']}`: `WHERE {item['predicate']}`")
            if divs["only_in_to"]:
                lines.append(
                    f"### Predicates applied only in `{right['primary_model']}` (`{right['semantic_view']}`):"
                )
                for item in divs["only_in_to"]:
                    lines.append(f"- `{item['location']}`: `WHERE {item['predicate']}`")

        lines.extend(
            [
                "",
                f"## 3. CTE Transformation Path: `{left['primary_model']}` → `{left['semantic_view']}`",
            ]
        )
        for t in left["transformations"]:
            lines.append(f"- `{t['step']}.{t['column']}` = `{t['expression']}`")
        for j in left["joins"]:
            lines.append(
                f"  - Join (`{j['location']}`, fan_out_risk=`{j.get('fan_out_risk', 'unknown')}`): `{j['join']}`"
            )

        lines.extend(
            [
                "",
                f"## 4. CTE Transformation Path: `{right['primary_model']}` → `{right['semantic_view']}`",
            ]
        )
        for t in right["transformations"]:
            lines.append(f"- `{t['step']}.{t['column']}` = `{t['expression']}`")
        for j in right["joins"]:
            lines.append(
                f"  - Join (`{j['location']}`, fan_out_risk=`{j.get('fan_out_risk', 'unknown')}`): `{j['join']}`"
            )

        return "\n".join(lines)

    chain = payload["chain"]
    lines = [
        f"# Column Flow Trace: `{payload['metric']}` in `{chain['primary_model']}`",
        f"- **Grain**: `{chain['grain']}`",
        f"- **Upstream Models**: {', '.join(f'`{m}`' for m in chain['upstream_models'])}",
        "",
        "## Transformations",
    ]
    for t in chain["transformations"]:
        lines.append(f"- `{t['step']}.{t['column']}` = `{t['expression']}`")
    if chain["filters"] and not data_only:
        lines.append("\n## Active Filter Predicates")
        for f in chain["filters"]:
            lines.append(f"- `{f['location']}`: `WHERE {f['predicate']}`")
    return "\n".join(lines)
