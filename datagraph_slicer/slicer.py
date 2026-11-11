"""Token-budgeted semantic slicer, PageRank warehouse map, and <25ms prompt router for datagraph-slicer."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import heapq
import json
import math
import re
from typing import Any
import xml.sax.saxutils as saxutils

from .ingestor import DataNode, InvalidBudgetError
from .store import DataGraphStore


@dataclass(frozen=True)
class RelationLink:
    edge_id: str
    u: str
    v: str
    kind: str  # 'FK' or 'DEPENDS_ON'
    child_id: str | None = None
    parent_id: str | None = None
    column_pairs: tuple[tuple[str, str], ...] = ()
    cost: int = 1


@dataclass(frozen=True)
class InducedContext:
    terminals: frozenset[str]
    relation_ids: frozenset[str]
    connector_edge_ids: tuple[str, ...]
    legacy_view_ids: tuple[str, ...]
    algorithm: str  # 'exact_dp' or 'kmb'
    optimality: str  # 'proven' or 'approximate'
    connector_cost: int
    complete: bool


def _induce_relation_context(
    store: DataGraphStore,
    terminal_ids: set[str] | list[str],
    *,
    include_connected_legacy_views: bool = True,
) -> InducedContext:
    """Compute a minimum Steiner tree (Dreyfus-Wagner exact DP for k<=8, KMB fallback for k>8) over FK + DEPENDS_ON edges."""
    model_rows = store.rows("SELECT * FROM nodes WHERE kind IN ('model', 'source') ORDER BY node_id")
    relation_by_id: dict[str, DataNode] = {
        str(r["node_id"]): store._row_to_node(r) for r in model_rows
    }
    name_to_id: dict[str, str] = {}
    for nid, n in relation_by_id.items():
        name_to_id[n.qualified_name.lower()] = nid
        if n.name.lower() not in name_to_id:
            name_to_id[n.name.lower()] = nid

    links_by_id: dict[str, RelationLink] = {}
    adj: dict[str, list[tuple[str, int, str]]] = {nid: [] for nid in relation_by_id}
    upstreams: dict[str, set[str]] = {nid: set() for nid in relation_by_id}
    consumers: dict[str, set[str]] = {nid: set() for nid in relation_by_id}

    def _add_link(link: RelationLink) -> None:
        if link.u not in adj or link.v not in adj or link.u == link.v:
            return
        links_by_id[link.edge_id] = link
        adj[link.u].append((link.v, link.cost, link.edge_id))
        adj[link.v].append((link.u, link.cost, link.edge_id))

    # 1. FK links from DDL metadata
    for nid, n in sorted(relation_by_id.items()):
        for idx, fk in enumerate(n.metadata.get("foreign_keys", [])):
            if fk.get("is_self_reference"):
                continue
            p_qual = str(fk.get("parent_qualified") or fk.get("parent_table") or "").lower()
            p_short = str(fk.get("parent_table") or "").lower()
            p_id = name_to_id.get(p_qual) or name_to_id.get(p_short)
            if not p_id or p_id == nid:
                continue
            fk_cols = [str(c) for c in fk.get("fk_columns", [])]
            pk_cols = [str(c) for c in fk.get("pk_columns", [])]
            eid = f"fk:{nid}->{p_id}:{idx}"
            _add_link(
                RelationLink(
                    edge_id=eid,
                    u=nid,
                    v=p_id,
                    kind="FK",
                    child_id=nid,
                    parent_id=p_id,
                    column_pairs=tuple(zip(fk_cols, pk_cols)),
                    cost=1,
                )
            )

    # 2. DEPENDS_ON edges
    for idx, e_row in enumerate(
        store.rows("SELECT source_id, target_id FROM edges WHERE kind = 'DEPENDS_ON'")
    ):
        src, tgt = str(e_row["source_id"]), str(e_row["target_id"])
        if src in relation_by_id and tgt in relation_by_id and src != tgt:
            upstreams[tgt].add(src)
            consumers[src].add(tgt)
            eid = f"dep:{src}->{tgt}:{idx}"
            _add_link(
                RelationLink(
                    edge_id=eid,
                    u=src,
                    v=tgt,
                    kind="DEPENDS_ON",
                    cost=1,
                )
            )

    resolved_terminals: set[str] = set()
    unresolved_terminals: set[str] = set()
    for t in terminal_ids:
        t_str = str(t).strip()
        if not t_str:
            continue
        if t_str in relation_by_id:
            resolved_terminals.add(t_str)
        elif t_str.lower() in name_to_id:
            resolved_terminals.add(name_to_id[t_str.lower()])
        else:
            unresolved_terminals.add(t_str)

    def _is_legacy_view_node(n: DataNode) -> bool:
        return (
            "view" in n.file_path.lower() or n.name.lower().startswith(("v_", "vw_", "rpt_"))
        ) and not n.metadata.get("ddl_table")

    def _transitive_upstreams(start_id: str) -> set[str]:
        seen_up: set[str] = set()
        queue_up = list(upstreams.get(start_id, set()))
        while queue_up:
            cur_up = queue_up.pop(0)
            if cur_up in seen_up:
                continue
            seen_up.add(cur_up)
            for nxt_up in upstreams.get(cur_up, set()):
                if nxt_up not in seen_up:
                    queue_up.append(nxt_up)
        return seen_up

    # 3. Discover connected legacy views (including transitive upstream physical tables)
    legacy_view_ids: list[str] = []
    if include_connected_legacy_views and resolved_terminals:
        for nid, n in sorted(relation_by_id.items()):
            if not _is_legacy_view_node(n):
                continue
            lv_ups = _transitive_upstreams(nid)
            if nid in resolved_terminals or (lv_ups & resolved_terminals):
                if nid not in legacy_view_ids:
                    legacy_view_ids.append(nid)
                for up_id in lv_ups:
                    up_node = relation_by_id.get(up_id)
                    if up_node and not _is_legacy_view_node(up_node):
                        resolved_terminals.add(up_id)
    elif resolved_terminals:
        # Even when include_connected_legacy_views is False, if a caller explicitly passed a legacy view as a terminal,
        # expand its transitive upstream physical tables so physical_terminals is non-empty.
        for nid in list(resolved_terminals):
            n = relation_by_id.get(nid)
            if n and _is_legacy_view_node(n):
                if nid not in legacy_view_ids:
                    legacy_view_ids.append(nid)
                for up_id in _transitive_upstreams(nid):
                    up_node = relation_by_id.get(up_id)
                    if up_node and not _is_legacy_view_node(up_node):
                        resolved_terminals.add(up_id)

    physical_terminals = sorted(
        nid for nid in resolved_terminals if not _is_legacy_view_node(relation_by_id[nid])
    )
    has_all_requested = len(unresolved_terminals) == 0 and len(physical_terminals) > 0

    if len(physical_terminals) <= 1:
        return InducedContext(
            terminals=frozenset(physical_terminals),
            relation_ids=frozenset(physical_terminals),
            connector_edge_ids=(),
            legacy_view_ids=tuple(legacy_view_ids),
            algorithm="exact_dp",
            optimality="proven",
            connector_cost=0,
            complete=has_all_requested,
        )

    # Filter vertices to physical relations for FK/bridge Steiner induction
    vertices = sorted(
        nid
        for nid, n in relation_by_id.items()
        if not (
            ("view" in n.file_path.lower() or n.name.lower().startswith(("v_", "vw_", "rpt_")))
            and not n.metadata.get("ddl_table")
        )
    )
    v_idx = {v: i for i, v in enumerate(vertices)}
    n_verts = len(vertices)
    k = len(physical_terminals)
    INF = 10**9

    if k <= 8 and (1 << k) * n_verts <= 250_000:
        # Exact Dreyfus-Wagner subset DP with multi-source Dijkstra closure
        dp = [[INF] * n_verts for _ in range(1 << k)]
        choice: list[list[tuple[str, int, int, str] | None]] = [
            [None] * n_verts for _ in range(1 << k)
        ]
        for bit, t_nid in enumerate(physical_terminals):
            ti = v_idx[t_nid]
            dp[1 << bit][ti] = 0
            choice[1 << bit][ti] = ("term", 0, ti, "")

        for mask in range(1, 1 << k):
            # Subset merge: M[mask][v] = min(dp[sub][v] + dp[mask ^ sub][v])
            lsb = mask & -mask
            sub = (mask - 1) & mask
            while sub > 0:
                if sub & lsb:
                    comp = mask ^ sub
                    row_sub = dp[sub]
                    row_comp = dp[comp]
                    row_mask = dp[mask]
                    for vi in range(n_verts):
                        cand = row_sub[vi] + row_comp[vi]
                        if cand < row_mask[vi]:
                            row_mask[vi] = cand
                            choice[mask][vi] = ("split", sub, comp, "")
                sub = (sub - 1) & mask

            # Multi-source Dijkstra closure for mask
            pq: list[tuple[int, int]] = []
            row_mask = dp[mask]
            for vi in range(n_verts):
                if row_mask[vi] < INF:
                    heapq.heappush(pq, (row_mask[vi], vi))
            while pq:
                d_u, ui = heapq.heappop(pq)
                if d_u > row_mask[ui]:
                    continue
                u_nid = vertices[ui]
                for v_nid, w, eid in sorted(adj.get(u_nid, [])):
                    if v_nid not in v_idx:
                        continue
                    vi = v_idx[v_nid]
                    nd = d_u + w
                    if nd < row_mask[vi]:
                        row_mask[vi] = nd
                        choice[mask][vi] = ("edge", mask, ui, eid)
                        heapq.heappush(pq, (nd, vi))

        full_mask = (1 << k) - 1
        best_root = min(range(n_verts), key=lambda vi: (dp[full_mask][vi], vertices[vi]))
        best_cost = dp[full_mask][best_root]
        if best_cost >= INF:
            return InducedContext(
                terminals=frozenset(physical_terminals),
                relation_ids=frozenset(physical_terminals),
                connector_edge_ids=(),
                legacy_view_ids=tuple(legacy_view_ids),
                algorithm="exact_dp",
                optimality="proven",
                connector_cost=0,
                complete=False,
            )

        induced_nodes: set[str] = set(physical_terminals)
        induced_edges: list[str] = []
        stack: list[tuple[int, int]] = [(full_mask, best_root)]
        visited_states: set[tuple[int, int]] = set()
        while stack:
            m_cur, v_cur = stack.pop()
            if (m_cur, v_cur) in visited_states:
                continue
            visited_states.add((m_cur, v_cur))
            induced_nodes.add(vertices[v_cur])
            ch = choice[m_cur][v_cur]
            if ch is None or ch[0] == "term":
                continue
            if ch[0] == "split":
                stack.append((ch[1], v_cur))
                stack.append((ch[2], v_cur))
            elif ch[0] == "edge":
                _, prev_mask, prev_vi, eid = ch
                if eid and eid not in induced_edges:
                    induced_edges.append(eid)
                stack.append((prev_mask, prev_vi))

        return InducedContext(
            terminals=frozenset(physical_terminals),
            relation_ids=frozenset(induced_nodes),
            connector_edge_ids=tuple(sorted(induced_edges)),
            legacy_view_ids=tuple(legacy_view_ids),
            algorithm="exact_dp",
            optimality="proven",
            connector_cost=int(best_cost),
            complete=has_all_requested,
        )

    # Kou-Markowsky-Berman (KMB) 2-approximation for k > 8:
    # 1. Compute shortest paths from each terminal to all physical vertices
    term_dist: dict[str, dict[str, int]] = {}
    term_prev: dict[str, dict[str, tuple[str, str]]] = {}
    for t_nid in physical_terminals:
        dist_map: dict[str, int] = {v: INF for v in vertices}
        prev_map: dict[str, tuple[str, str]] = {}
        dist_map[t_nid] = 0
        pq_kmb: list[tuple[int, str]] = [(0, t_nid)]
        while pq_kmb:
            d_u, u_nid = heapq.heappop(pq_kmb)
            if d_u > dist_map[u_nid]:
                continue
            for v_nid, w, eid in sorted(adj.get(u_nid, [])):
                if v_nid not in dist_map:
                    continue
                nd = d_u + w
                if nd < dist_map[v_nid]:
                    dist_map[v_nid] = nd
                    prev_map[v_nid] = (u_nid, eid)
                    heapq.heappush(pq_kmb, (nd, v_nid))
        term_dist[t_nid] = dist_map
        term_prev[t_nid] = prev_map

    # 2. Build metric closure edges between terminal pairs and run Kruskal MST
    closure_edges: list[tuple[int, str, str]] = []
    for i in range(k):
        ti = physical_terminals[i]
        for j in range(i + 1, k):
            tj = physical_terminals[j]
            d_ij = term_dist[ti].get(tj, INF)
            if d_ij < INF:
                closure_edges.append((d_ij, ti, tj))
    closure_edges.sort()

    uf_parent = {t: t for t in physical_terminals}

    def _uf_find(x: str) -> str:
        while uf_parent[x] != x:
            uf_parent[x] = uf_parent[uf_parent[x]]
            x = uf_parent[x]
        return x

    induced_kmb_nodes: set[str] = set(physical_terminals)
    induced_kmb_edges: set[str] = set()
    mst_merges = 0
    for _, ti, tj in closure_edges:
        ri, rj = _uf_find(ti), _uf_find(tj)
        if ri != rj:
            uf_parent[ri] = rj
            mst_merges += 1
            # Expand shortest path from ti to tj
            cur = tj
            while cur != ti and cur in term_prev[ti]:
                p_node, eid = term_prev[ti][cur]
                induced_kmb_nodes.add(cur)
                induced_kmb_nodes.add(p_node)
                if eid:
                    induced_kmb_edges.add(eid)
                cur = p_node

    kmb_complete = has_all_requested and (mst_merges == k - 1)
    kmb_cost = sum(links_by_id[eid].cost for eid in induced_kmb_edges if eid in links_by_id)
    return InducedContext(
        terminals=frozenset(physical_terminals),
        relation_ids=frozenset(induced_kmb_nodes),
        connector_edge_ids=tuple(sorted(induced_kmb_edges)),
        legacy_view_ids=tuple(legacy_view_ids),
        algorithm="kmb",
        optimality="approximate",
        connector_cost=int(kmb_cost),
        complete=kmb_complete,
    )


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
