"""Token-budgeted semantic slicer, PageRank warehouse map, and <25ms prompt router for datagraph-slicer."""

from __future__ import annotations

import json
import math
import re
from typing import Any
import xml.sax.saxutils as saxutils

from .ingestor import DataNode, InvalidBudgetError
from .store import DataGraphStore


def tokens_for_length(char_len: int) -> int:
    if char_len <= 0:
        return 0
    return max(1, math.ceil(char_len / 4))


def _xml_escape(text: str) -> str:
    return saxutils.escape(str(text))


def _xml_attr(val: str) -> str:
    return saxutils.quoteattr(str(val))


def slice_semantic_context(
    store: DataGraphStore,
    targets: list[str],
    *,
    max_tokens: int = 800,
    fmt: str = "xml",
    include_dimensions: bool = False,
    check_freshness: bool = False,
    strict_anchors: bool = False,
) -> dict[str, Any]:
    """Slice bounded semantic context for one or more metrics/views/tables within max_tokens."""
    if not isinstance(max_tokens, int) or isinstance(max_tokens, bool) or max_tokens <= 0:
        raise InvalidBudgetError("max_tokens must be a positive integer")

    with store.read_snapshot(check_freshness=check_freshness):
        slices: list[dict[str, Any]] = []
        for target in targets:
            node = store.resolve_anchor(
                target,
                preferred_kinds=("measure", "semantic_view", "model"),
                strict=strict_anchors,
            )
            if node.kind == "measure":
                slices.append(_build_measure_slice(store, node, include_dimensions=include_dimensions))
            elif node.kind == "semantic_view":
                measures = store.rows(
                    "SELECT * FROM nodes WHERE kind = 'measure' AND file_path = ? ORDER BY name",
                    (node.file_path,),
                )
                if measures:
                    for m_row in measures:
                        m_node = store._row_to_node(m_row)
                        slices.append(
                            _build_measure_slice(store, m_node, include_dimensions=include_dimensions)
                        )
                else:
                    slices.append(_build_view_or_model_slice(store, node))
            else:
                slices.append(_build_view_or_model_slice(store, node))

        primary = slices[0] if len(slices) == 1 else {"slices": slices, "metric": ",".join(targets)}
        rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
        est_tokens = tokens_for_length(len(rendered))
        if est_tokens > max_tokens:
            # First drop 2-hop upstream table column lists and column expressions
            for s in slices:
                if len(s.get("verified_queries", [])) > 1:
                    s["verified_queries"] = s["verified_queries"][:1]
                s.pop("dimensions", None)
                if "columns" in s and len(s["columns"]) > 15:
                    s["columns"] = [{"name": c["name"], "expr": ""} for c in s["columns"]]
                for t in s.get("upstream_dependencies", {}).get("tables", []):
                    if t.get("hop", 1) > 1:
                        t.pop("columns", None)
            rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
            est_tokens = tokens_for_length(len(rendered))
        if est_tokens > max_tokens:
            # Next drop 1-hop upstream table column lists
            for s in slices:
                for t in s.get("upstream_dependencies", {}).get("tables", []):
                    t.pop("columns", None)
            rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
            est_tokens = tokens_for_length(len(rendered))
        if est_tokens > max_tokens:
            for s in slices:
                s.pop("columns", None)
                s.pop("ctes", None)
            rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
            est_tokens = tokens_for_length(len(rendered))
            if est_tokens > max_tokens:
                raise InvalidBudgetError(
                    f"semantic slice requires at least {est_tokens} tokens; rerun with --max-tokens {est_tokens}"
                )
        primary["tokens"] = est_tokens
        primary["rendered"] = rendered
        return primary


def _build_measure_slice(
    store: DataGraphStore,
    measure: DataNode,
    *,
    include_dimensions: bool = False,
) -> dict[str, Any]:
    meta = measure.metadata
    view_name = str(meta.get("view_name") or "")
    view_id = str(meta.get("view_id") or f"semantic_view:{view_name}")
    view_node = store.get_node(view_id)
    view_grain = str(meta.get("view_grain") or (view_node.grain if view_node else "") or measure.grain)
    first_grain = view_grain.split(",")[0].strip() if "," in view_grain else view_grain

    upstream_views: list[dict[str, str]] = []
    if view_name:
        upstream_views.append({"name": view_name, "grain": first_grain})

    upstream_tables: list[dict[str, str]] = []
    seen_tables: set[str] = set()
    for tbl_entry in meta.get("upstream_tables", []):
        t_name = str(tbl_entry.get("table", ""))
        t_key = str(tbl_entry.get("key", ""))
        if not t_key:
            m_rows = store.rows(
                "SELECT primary_key, grain FROM nodes WHERE kind = 'model' AND LOWER(name) = LOWER(?)",
                (t_name,),
            )
            if m_rows:
                t_key = str(m_rows[0]["primary_key"] or m_rows[0]["grain"] or "")
        if t_name and t_name not in seen_tables:
            seen_tables.add(t_name)
            upstream_tables.append({"name": t_name, "key": t_key})

    vqr_rows = store.rows(
        """
        SELECT question, sql_query FROM verified_queries
        WHERE view_id = ? AND (LOWER(metric_name) = LOWER(?) OR metric_name = '')
        ORDER BY query_id
        """,
        (view_id, measure.name),
    )
    verified_queries = [
        {"question": str(r["question"]), "sql": str(r["sql_query"])} for r in vqr_rows
    ]

    result: dict[str, Any] = {
        "metric": measure.name,
        "domain": measure.domain or "general",
        "target_measure": {
            "name": measure.name,
            "grain": measure.grain,
            "formula": measure.formula,
            "additivity": str(meta.get("additivity", "unknown")),
            "critical_invariant": measure.critical_invariant,
            "derived_invariants": list(meta.get("derived_invariants", [])),
        },
        "upstream_dependencies": {
            "views": upstream_views,
            "tables": upstream_tables,
        },
        "verified_queries": verified_queries,
    }

    if include_dimensions and view_node:
        dim_rows = store.rows(
            "SELECT name, formula FROM nodes WHERE kind = 'dimension' AND file_path = ? ORDER BY name",
            (view_node.file_path,),
        )
        result["dimensions"] = [
            {"name": str(r["name"]), "expr": str(r["formula"])} for r in dim_rows
        ]
    return result


def _build_view_or_model_slice(store: DataGraphStore, node: DataNode) -> dict[str, Any]:
    col_rows = store.rows(
        "SELECT name, formula, pii_tag, unmasked_pii FROM nodes WHERE kind = 'column' AND file_path = ? ORDER BY rowid",
        (node.file_path,),
    )
    cte_rows = store.rows(
        "SELECT name, grain, filters_json, joins_json FROM nodes WHERE kind = 'cte' AND file_path = ? ORDER BY rowid",
        (node.file_path,),
    )
    ctes_info: list[dict[str, Any]] = []
    all_joins: list[str] = list(node.joins)
    for cr in cte_rows:
        c_filters = json.loads(str(cr["filters_json"] or "[]"))
        c_joins = json.loads(str(cr["joins_json"] or "[]"))
        all_joins.extend(c_joins)
        if c_filters or c_joins:
            ctes_info.append(
                {
                    "name": str(cr["name"]),
                    "grain": str(cr["grain"] or ""),
                    "filters": c_filters,
                    "joins": c_joins,
                }
            )

    # Traverse 2 hops of upstream dependencies so staging + intermediate columns are visible
    up_tables: list[dict[str, str]] = []
    seen_up: set[str] = set()
    frontier = [node.node_id]
    for hop in range(2):
        next_frontier: list[str] = []
        for curr_id in frontier:
            up_rows = store.rows(
                "SELECT source_id FROM edges WHERE target_id = ? AND kind = 'DEPENDS_ON'",
                (curr_id,),
            )
            for r in up_rows:
                sid = str(r["source_id"])
                if sid in seen_up:
                    continue
                seen_up.add(sid)
                up_node = store.get_node(sid)
                if up_node:
                    up_cols = [
                        str(cr["name"])
                        for cr in store.rows(
                            "SELECT name FROM nodes WHERE kind = 'column' AND file_path = ? ORDER BY rowid",
                            (up_node.file_path,),
                        )
                    ]
                    entry: dict[str, Any] = {
                        "name": up_node.name,
                        "key": up_node.primary_key or up_node.grain or "",
                        "file": up_node.file_path,
                        "hop": hop + 1,
                    }
                    if up_cols:
                        entry["columns"] = ", ".join(up_cols)
                    up_tables.append(entry)
                    next_frontier.append(sid)
        frontier = next_frontier

    return {
        "metric": node.name,
        "domain": node.domain or node.layer or "warehouse",
        "file_path": node.file_path,
        "target_measure": {
            "name": node.name,
            "grain": node.grain,
            "formula": f"TABLE {node.qualified_name} ({len(col_rows)} columns)",
            "additivity": "unknown",
            "critical_invariant": "; ".join(node.filters) if node.filters else "Governed dbt model",
            "derived_invariants": all_joins[:6],
        },
        "columns": [
            {"name": str(r["name"]), "expr": str(r["formula"] or "")}
            for r in col_rows
        ],
        "ctes": ctes_info,
        "upstream_dependencies": {
            "views": [],
            "tables": up_tables,
        },
        "verified_queries": [],
    }


def render_slice_output(payload: dict[str, Any], *, fmt: str = "xml", max_tokens: int = 800) -> str:
    if fmt == "json":
        clean = {k: v for k, v in payload.items() if k != "rendered"}
        return json.dumps(clean, indent=2)
    if fmt == "markdown":
        tm = payload.get("target_measure", {})
        lines = [
            f"# Semantic Slice: `{payload.get('metric')}` (`{payload.get('domain')}`)",
            f"- **Target Measure**: `{tm.get('name')}` (grain: `{tm.get('grain')}`, additivity: `{tm.get('additivity', 'unknown')}`)",
            f"- **Formula**: `{tm.get('formula')}`",
        ]
        if tm.get("critical_invariant"):
            lines.append(f"- **Critical Invariant**: {tm.get('critical_invariant')}")
        for d_inv in tm.get("derived_invariants", []):
            lines.append(f"- **Derived Invariant**: `{d_inv}`")
        lines.append("\n## Upstream Dependencies")
        for v in payload.get("upstream_dependencies", {}).get("views", []):
            lines.append(f"- View `{v['name']}` (grain: `{v['grain']}`)")
        for t in payload.get("upstream_dependencies", {}).get("tables", []):
            lines.append(f"- Table `{t['name']}` (key: `{t['key']}`)")
        if payload.get("verified_queries"):
            lines.append("\n## Verified Queries")
            for q in payload["verified_queries"]:
                lines.append(f"- **{q['question']}**:\n  ```sql\n  {q['sql']}\n  ```")
        return "\n".join(lines)

    if "slices" in payload:
        blocks = [render_slice_output(s, fmt="xml", max_tokens=max_tokens) for s in payload["slices"]]
        return "<semantic_slices>\n" + "\n".join(blocks) + "\n</semantic_slices>"

    tm = payload.get("target_measure", {})
    file_attr = f' file={_xml_attr(payload["file_path"])}' if payload.get("file_path") else ""
    lines = [
        f'<semantic_slice metric={_xml_attr(payload.get("metric", ""))} domain={_xml_attr(payload.get("domain", ""))}{file_attr}>',
        f'  <target_measure name={_xml_attr(tm.get("name", ""))} grain={_xml_attr(tm.get("grain", ""))}>',
        f'    <formula>{_xml_escape(tm.get("formula", ""))}</formula>',
    ]
    if tm.get("critical_invariant"):
        lines.append(
            f'    <critical_invariant>{_xml_escape(tm.get("critical_invariant", ""))}</critical_invariant>'
        )
    lines.append("  </target_measure>")
    if payload.get("columns"):
        lines.append("  <columns>")
        for c in payload["columns"]:
            expr_attr = f' expr={_xml_attr(c["expr"])}' if c.get("expr") and c["expr"] != c["name"] else ""
            lines.append(f'    <column name={_xml_attr(c["name"])}{expr_attr} />')
        lines.append("  </columns>")
    lines.append("  <upstream_dependencies>")
    for v in payload.get("upstream_dependencies", {}).get("views", []):
        lines.append(
            f'    <view name={_xml_attr(v.get("name", ""))} grain={_xml_attr(v.get("grain", ""))} />'
        )
    for t in payload.get("upstream_dependencies", {}).get("tables", []):
        extra_attrs = ""
        if t.get("file"):
            extra_attrs += f' file={_xml_attr(t["file"])}'
        if t.get("columns"):
            extra_attrs += f' columns={_xml_attr(t["columns"])}'
        lines.append(
            f'    <table name={_xml_attr(t.get("name", ""))} key={_xml_attr(t.get("key", ""))}{extra_attrs} />'
        )
    lines.append("  </upstream_dependencies>")
    lines.append("  <verified_queries>")
    for q in payload.get("verified_queries", []):
        lines.append(
            f'    <query question={_xml_attr(q.get("question", ""))}>{_xml_escape(q.get("sql", ""))}</query>'
        )
    lines.append("  </verified_queries>")
    lines.append("</semantic_slice>")
    return "\n".join(lines)


def build_data_map(
    store: DataGraphStore,
    *,
    max_tokens: int = 2000,
    fmt: str = "markdown",
    check_freshness: bool = False,
) -> dict[str, Any]:
    """Compute layer-prior PageRank centrality across semantic views, models, and measures."""
    with store.read_snapshot(check_freshness=check_freshness):
        node_rows = store.rows(
            "SELECT * FROM nodes WHERE kind IN ('semantic_view', 'model', 'measure', 'source', 'exposure')"
        )
        nodes = [str(r["node_id"]) for r in node_rows]
        by_id = {str(r["node_id"]): store._row_to_node(r) for r in node_rows}
        graph: dict[str, set[str]] = {n: set() for n in nodes}
        for e in store.rows("SELECT source_id, target_id FROM edges"):
            s, t = str(e["source_id"]), str(e["target_id"])
            if s in graph and t in graph:
                graph[s].add(t)
                graph[t].add(s)

        # Layer-prior personalization per Fable 5.2 §4.5
        layer_weights = {
            "semantic": 4.0,
            "marts": 4.0,
            "intermediate": 2.0,
            "staging": 1.0,
            "source": 0.5,
            "exposure": 2.0,
        }
        raw_p = {
            n: layer_weights.get(by_id[n].layer, 1.0)
            for n in nodes
        }
        total_p = sum(raw_p.values()) or 1.0
        pers = {n: raw_p[n] / total_p for n in nodes}

        scores = pers.copy()
        alpha = 0.85
        for _ in range(30):
            nxt = {n: (1.0 - alpha) * pers[n] for n in nodes}
            for s in nodes:
                if graph[s]:
                    share = alpha * scores[s] / len(graph[s])
                    for t in graph[s]:
                        nxt[t] += share
            scores = nxt

        ranked = sorted(
            (n for n in nodes if by_id[n].kind in {"semantic_view", "model", "measure"}),
            key=lambda nid: (-scores[nid], nid),
        )
        items = []
        for nid in ranked:
            n = by_id[nid]
            items.append(
                {
                    "node_id": n.node_id,
                    "kind": n.kind,
                    "name": n.name,
                    "domain": n.domain or n.layer,
                    "grain": n.grain,
                    "formula": n.formula,
                    "score": round(scores[nid], 4),
                }
            )
        return {"tokens": tokens_for_length(len(json.dumps(items))), "items": items}


def route_data_prompt(
    store: DataGraphStore,
    prompt: str,
    *,
    check_freshness: bool = False,
) -> dict[str, Any]:
    """Localize prompt tokens and intent (slice vs flow vs impact) in <25ms."""
    with store.read_snapshot(check_freshness=check_freshness):
        low_prompt = prompt.lower()
        words = set(re.findall(r"[A-Za-z0-9_]{2,}", low_prompt))
        candidates = [
            store._row_to_node(r)
            for r in store.rows(
                "SELECT * FROM nodes WHERE kind IN ('measure', 'semantic_view', 'model', 'column')"
            )
        ]
        scored: list[tuple[float, DataNode]] = []
        for m in candidates:
            score = 0.0
            if m.name.lower() in words or m.name.lower() in low_prompt:
                score += 12.0 if m.kind != "column" else 9.0
            for tok in m.name.lower().split("_"):
                if len(tok) > 2 and tok in words:
                    score += 3.0 if m.kind != "column" else 1.5
            if m.domain and m.domain.lower() in low_prompt:
                score += 4.0
            for syn in m.metadata.get("synonyms", []):
                if str(syn).lower() in low_prompt:
                    score += 8.0
            if score > 0:
                scored.append((score, m))
        kind_rank = {"measure": 0, "model": 1, "semantic_view": 2, "column": 3}
        scored.sort(key=lambda pair: (-pair[0], kind_rank.get(pair[1].kind, 9), pair[1].name))
        top_anchors = [pair[1].node_id for pair in scored[:6]]

        is_reconcile = any(
            w in low_prompt for w in ("vs", "variance", "reconcile", "lower", "higher", "differs", "why is")
        )
        is_impact = any(
            w in low_prompt for w in ("what breaks", "downstream", "blast radius", "impact", "who uses")
        )

        mode = "view_fallback"
        if is_reconcile and len(scored) >= 2:
            mode = "reconcile_flow"
            rec_cmd = f"datagraph-slicer flow --metric {scored[0][1].name} --from {scored[0][1].name} --to {scored[1][1].name}"
        elif is_impact and scored:
            mode = "impact_query"
            rec_cmd = f"datagraph-slicer impact --table {scored[0][1].name}"
        elif scored:
            mode = "metric_slice"
            rec_cmd = f"datagraph-slicer slice --metric {scored[0][1].name} --format xml --max-tokens 800"
        else:
            rec_cmd = "datagraph-slicer map --format markdown"

        return {
            "schema": "datagraph-route-v1",
            "prompt": prompt,
            "mode": mode,
            "resolved_anchors": top_anchors,
            "recommended_command": rec_cmd,
            "recommended_max_tokens": 800,
        }
