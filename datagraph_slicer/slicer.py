# Copyright 2026 Chris Cholette
# SPDX-License-Identifier: Apache-2.0

"""Token-budgeted semantic slicer, PageRank warehouse map, and <25ms prompt router for datagraph-slicer."""

from __future__ import annotations

from dataclasses import dataclass
import heapq
import json
import math
import re
import shlex
from typing import Any
import xml.sax.saxutils as saxutils

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from .coverage import (
    AnchorFallback,
    collect_coverage,
    column_anchor_fallback,
    coverage_markdown,
    coverage_reserve,
    coverage_xml_lines,
    detect_anchor_fallback,
    fit_coverage,
)
from .ingestor import DataNode, InvalidBudgetError
from .store import DataGraphStore

_EMAIL_LITERAL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_SSN_LITERAL_RE = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")


def _redact_verified_query(text: str) -> str:
    """Redact common PII literals in examples shown in slices."""
    return _SSN_LITERAL_RE.sub("[REDACTED_PII]", _EMAIL_LITERAL_RE.sub("[REDACTED_PII]", text))


def _verified_query_matches_metric(sql: str, measure: DataNode, view: DataNode | None) -> bool:
    """Conservatively infer relevance from SQL identifiers or the source expression."""
    try:
        query = sqlglot.parse_one(sql, read="snowflake")
    except SqlglotError:
        return False
    if query is None:
        return False
    name = measure.name.lower()
    query_tables = list(query.find_all(exp.Table))
    if view and any(table.name.lower() == view.name.lower() for table in query_tables) and any(col.name.lower() == name for col in query.find_all(exp.Column)):
        return True
    if not measure.formula or not view:
        return False
    try:
        formula = sqlglot.parse_one(measure.formula, read="snowflake")
    except SqlglotError:
        return False
    if formula is None:
        return False
    aliases = view.metadata.get("table_aliases", {})
    qualifiers = {col.table.lower() for col in formula.find_all(exp.Column) if col.table}
    if not qualifiers or any(q not in aliases for q in qualifiers):
        return False
    formula_bindings = {alias.lower(): str(item.get("table", "")).lower() for alias, item in aliases.items()}
    expected = {formula_bindings[q] for q in qualifiers}
    tables = query_tables
    actual = {table.name.lower() for table in tables}
    if not expected.issubset(actual):
        return False
    query_bindings = {table.alias_or_name.lower(): table.name.lower() for table in tables}
    query_bindings.update({table.name.lower(): table.name.lower() for table in tables})

    def canonical(expression: exp.Expression, bindings: dict[str, str], default: str = "") -> str | None:
        expression = expression.copy()
        for col in expression.find_all(exp.Column):
            table = bindings.get(col.table.lower(), "") if col.table else default
            if not table:
                return None
            col.set("table", exp.to_identifier(table))
        return expression.sql(dialect="snowflake").lower()

    normalized = canonical(formula, formula_bindings)
    if normalized is None:
        return False
    default = next(iter(actual)) if len(actual) == 1 else ""
    return any(
        type(node) is type(formula)
        and canonical(node, query_bindings, default) == normalized
        for node in query.walk()
    )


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


def _is_legacy_view_node(n: DataNode) -> bool:
    return (
        "view" in n.file_path.lower() or n.name.lower().startswith(("v_", "vw_", "rpt_"))
    ) and not n.metadata.get("ddl_table")


def _transitive_upstreams(start_id: str, upstreams: dict[str, set[str]]) -> set[str]:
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


def _expand_legacy_view_terminals(
    relation_by_id: dict[str, DataNode],
    upstreams: dict[str, set[str]],
    resolved_terminals: set[str],
    *,
    include_connected_legacy_views: bool,
) -> list[str]:
    """Expand legacy views connected to (or explicitly listed in) resolved_terminals."""
    legacy_view_ids: list[str] = []
    if not resolved_terminals:
        return legacy_view_ids
    candidates = (
        sorted(relation_by_id.items())
        if include_connected_legacy_views
        else [(nid, relation_by_id[nid]) for nid in sorted(resolved_terminals) if nid in relation_by_id]
    )
    for nid, n in candidates:
        if not _is_legacy_view_node(n):
            continue
        lv_ups = _transitive_upstreams(nid, upstreams)
        if nid in resolved_terminals or (include_connected_legacy_views and (lv_ups & resolved_terminals)):
            if nid not in legacy_view_ids:
                legacy_view_ids.append(nid)
            for up_id in lv_ups:
                up_node = relation_by_id.get(up_id)
                if up_node and not _is_legacy_view_node(up_node):
                    resolved_terminals.add(up_id)
    return legacy_view_ids


def _run_dreyfus_wagner_steiner(
    physical_terminals: list[str],
    vertices: list[str],
    adj: dict[str, list[tuple[str, int, str]]],
    legacy_view_ids: list[str],
    *,
    has_all_requested: bool,
) -> InducedContext:
    """Exact Dreyfus-Wagner subset DP with multi-source Dijkstra closure for k <= 8."""
    v_idx = {v: i for i, v in enumerate(vertices)}
    n_verts = len(vertices)
    k = len(physical_terminals)
    inf = 10**9

    dp = [[inf] * n_verts for _ in range(1 << k)]
    choice: list[list[tuple[str, int, int, str] | None]] = [
        [None] * n_verts for _ in range(1 << k)
    ]
    for bit, t_nid in enumerate(physical_terminals):
        ti = v_idx[t_nid]
        dp[1 << bit][ti] = 0
        choice[1 << bit][ti] = ("term", 0, ti, "")

    for mask in range(1, 1 << k):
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

        pq: list[tuple[int, int]] = []
        row_mask = dp[mask]
        for vi in range(n_verts):
            if row_mask[vi] < inf:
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
    if best_cost >= inf:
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


def _run_kmb_steiner_2approx(
    physical_terminals: list[str],
    vertices: list[str],
    adj: dict[str, list[tuple[str, int, str]]],
    links_by_id: dict[str, RelationLink],
    legacy_view_ids: list[str],
    *,
    has_all_requested: bool,
) -> InducedContext:
    """Kou-Markowsky-Berman (KMB) 2-approximation for k > 8 terminals."""
    inf = 10**9
    k = len(physical_terminals)
    term_dist: dict[str, dict[str, int]] = {}
    term_prev: dict[str, dict[str, tuple[str, str]]] = {}
    for t_nid in physical_terminals:
        dist_map: dict[str, int] = {v: inf for v in vertices}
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

    closure_edges: list[tuple[int, str, str]] = []
    for i in range(k):
        ti = physical_terminals[i]
        for j in range(i + 1, k):
            tj = physical_terminals[j]
            d_ij = term_dist[ti].get(tj, inf)
            if d_ij < inf:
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

    def _add_link(link: RelationLink) -> None:
        if link.u not in adj or link.v not in adj or link.u == link.v:
            return
        links_by_id[link.edge_id] = link
        adj[link.u].append((link.v, link.cost, link.edge_id))
        adj[link.v].append((link.u, link.cost, link.edge_id))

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
            _add_link(
                RelationLink(
                    edge_id=f"fk:{nid}->{p_id}:{idx}",
                    u=nid,
                    v=p_id,
                    kind="FK",
                    child_id=nid,
                    parent_id=p_id,
                    column_pairs=tuple(zip(fk_cols, pk_cols)),
                    cost=1,
                )
            )

    for idx, e_row in enumerate(
        store.rows("SELECT source_id, target_id FROM edges WHERE kind = 'DEPENDS_ON'")
    ):
        src, tgt = str(e_row["source_id"]), str(e_row["target_id"])
        if src in relation_by_id and tgt in relation_by_id and src != tgt:
            upstreams[tgt].add(src)
            _add_link(
                RelationLink(
                    edge_id=f"dep:{src}->{tgt}:{idx}",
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

    legacy_view_ids = _expand_legacy_view_terminals(
        relation_by_id,
        upstreams,
        resolved_terminals,
        include_connected_legacy_views=include_connected_legacy_views,
    )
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

    vertices = sorted(
        nid for nid, n in relation_by_id.items() if not _is_legacy_view_node(n)
    )
    k = len(physical_terminals)
    if k <= 8 and (1 << k) * len(vertices) <= 250_000:
        return _run_dreyfus_wagner_steiner(
            physical_terminals,
            vertices,
            adj,
            legacy_view_ids,
            has_all_requested=has_all_requested,
        )
    return _run_kmb_steiner_2approx(
        physical_terminals,
        vertices,
        adj,
        links_by_id,
        legacy_view_ids,
        has_all_requested=has_all_requested,
    )


def tokens_for_length(char_len: int) -> int:
    if char_len <= 0:
        return 0
    return max(1, math.ceil(char_len / 4))


# XML 1.0 forbids most C0 control characters even when escaped; strip them from model text.
_XML_INVALID_RE = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]")


def _xml_escape(text: str) -> str:
    return saxutils.escape(_XML_INVALID_RE.sub("", str(text)))


def _xml_attr(val: str) -> str:
    return saxutils.quoteattr(_XML_INVALID_RE.sub("", str(val)))


def _query_semantic_view_measures(store: DataGraphStore, file_path: str) -> list[DataNode]:
    rows = store.rows(
        "SELECT * FROM nodes WHERE kind = 'measure' AND file_path = ? ORDER BY name",
        (file_path,),
    )
    return [store._row_to_node(r) for r in rows]


def _append_induced_bridge_slices(
    store: DataGraphStore,
    slices: list[dict[str, Any]],
    slice_nodes: list[DataNode],
    seen_model_ids: set[str],
    terminal_model_ids: list[str],
) -> None:
    if len(terminal_model_ids) < 2:
        return
    induced = _induce_relation_context(
        store,
        terminal_model_ids,
        include_connected_legacy_views=False,
    )
    for rid in sorted(induced.relation_ids):
        if rid not in seen_model_ids:
            b_node = store.get_node(rid)
            if b_node:
                slices.append(_build_view_or_model_slice(store, b_node))
                slice_nodes.append(b_node)
                seen_model_ids.add(rid)


@dataclass
class _CollectedSlices:
    slices: list[dict[str, Any]]
    nodes: list[DataNode]  # nodes[i] is the node behind slices[i]
    target_count: int
    fallbacks: list[AnchorFallback]
    anchors: list[DataNode]  # resolved anchor per target (after the column -> model swap)


def _collect_target_and_induced_slices(
    store: DataGraphStore,
    targets: list[str],
    *,
    include_dimensions: bool = False,
    strict_anchors: bool = False,
) -> _CollectedSlices:
    """Resolve target anchors and induce any intermediate Steiner bridge slices."""
    slices: list[dict[str, Any]] = []
    slice_nodes: list[DataNode] = []
    fallbacks: list[AnchorFallback] = []
    anchor_nodes: list[DataNode] = []
    seen_model_ids: set[str] = set()
    terminal_model_ids: list[str] = []
    for target in targets:
        node = store.resolve_anchor(
            target,
            preferred_kinds=("measure", "semantic_view", "model"),
            strict=strict_anchors,
        )
        fallback = detect_anchor_fallback(store, target, node)
        if node.kind in {"column", "cte"}:
            # A column/CTE has no lineage edges of its own; slice the model that defines it.
            parent = store.get_node(str(node.metadata.get("parent_model") or ""))
            if parent is not None:
                col_fallback = column_anchor_fallback(target, node, parent)
                if fallback is not None:
                    col_fallback = AnchorFallback(
                        target, col_fallback.resolved, f"{fallback.reason}; {col_fallback.reason}"
                    )
                fallback = col_fallback
                node = parent
        if fallback is not None:
            fallbacks.append(fallback)
        anchor_nodes.append(node)
        if node.kind == "measure":
            slices.append(_build_measure_slice(store, node, include_dimensions=include_dimensions))
            slice_nodes.append(node)
        elif node.kind == "semantic_view":
            measures = _query_semantic_view_measures(store, node.file_path)
            if measures:
                for m_node in measures:
                    slices.append(
                        _build_measure_slice(store, m_node, include_dimensions=include_dimensions)
                    )
                    slice_nodes.append(m_node)
            else:
                slices.append(_build_view_or_model_slice(store, node))
                slice_nodes.append(node)
                seen_model_ids.add(node.node_id)
        elif node.node_id in seen_model_ids:
            continue
        else:
            slices.append(_build_view_or_model_slice(store, node))
            slice_nodes.append(node)
            seen_model_ids.add(node.node_id)
            terminal_model_ids.append(node.node_id)

    target_slice_count = len(slices)
    _append_induced_bridge_slices(store, slices, slice_nodes, seen_model_ids, terminal_model_ids)
    return _CollectedSlices(slices, slice_nodes, target_slice_count, fallbacks, anchor_nodes)


def _note_drop(drops: dict[str, list[str]], s: dict[str, Any], part: str) -> None:
    parts = drops.setdefault(str(s.get("metric", "")), [])
    if part not in parts:
        parts.append(part)


def _compact_columns(s: dict[str, Any], drops: dict[str, list[str]]) -> None:
    if any(c.get("expr") for c in s.get("columns", [])):
        _note_drop(drops, s, "column expressions")
    s["columns"] = [{"name": c["name"], "expr": "", "type": c.get("type", "")} for c in s["columns"]]


def _fit_slices_to_budget(
    collected: _CollectedSlices,
    targets: list[str],
    *,
    fmt: str,
    max_tokens: int,
    budget: int,
) -> tuple[dict[str, Any], str, int, list[str]]:
    """Shed slice content stage by stage until the rendered slice fits ``budget`` tokens.

    Returns (primary payload, rendered text, estimated tokens, budget-dropped descriptions).
    """
    slices = collected.slices
    target_slice_count = collected.target_count
    drops: dict[str, list[str]] = {}
    primary = slices[0] if len(slices) == 1 else {"slices": slices, "metric": ",".join(targets)}
    rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
    est_tokens = tokens_for_length(len(rendered))
    if est_tokens > budget:
        # Stage 1: Shed redundant non-target bridge slices, 2-hop upstream tables, and duplicate upstream column lists
        if len(slices) > target_slice_count and target_slice_count >= 2:
            for bridge in slices[target_slice_count:]:
                _note_drop(drops, bridge, "bridge slice")
            slices = slices[:target_slice_count]
            collected.slices = slices
            collected.nodes = collected.nodes[:target_slice_count]
            primary = {"slices": slices, "metric": ",".join(targets)}
        seen_up_cols: set[str] = {str(s.get("metric", "")) for s in slices}
        for s in slices:
            if len(s.get("verified_queries", [])) > 1:
                _note_drop(drops, s, f"{len(s['verified_queries']) - 1} verified queries")
                s["verified_queries"] = s["verified_queries"][:1]
            if s.pop("dimensions", None):
                _note_drop(drops, s, "dimensions")
            if "sql_definition" in s:
                s["sql_definition"] = re.sub(r"\s+", " ", str(s["sql_definition"])).strip()
                if "columns" in s:
                    _compact_columns(s, drops)
            elif "columns" in s and len(s["columns"]) > 25:
                _compact_columns(s, drops)
            all_up = s.get("upstream_dependencies", {}).get("tables", [])
            up_tables = [t for t in all_up if t.get("hop", 1) <= 1]
            hop2 = [str(t.get("name", "")) for t in all_up if t.get("hop", 1) > 1]
            if hop2:
                _note_drop(drops, s, "hop-2 upstream " + ", ".join(hop2[:4]) + (f" (+{len(hop2) - 4})" if len(hop2) > 4 else ""))
            for t in up_tables:
                t_name = str(t.get("name", ""))
                if len(slices) >= 6:
                    t.pop("file", None)
                if t_name in seen_up_cols:
                    t.pop("columns", None)
                else:
                    seen_up_cols.add(t_name)
            if "upstream_dependencies" in s:
                s["upstream_dependencies"]["tables"] = up_tables
        rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
        est_tokens = tokens_for_length(len(rendered))
    if est_tokens > budget and len(slices) >= 6:
        # Stage 1b: For wide multi-model slices, omit <columns> on SQL views that already embed <sql_definition>
        for s in slices:
            if "sql_definition" in s and s.pop("columns", None):
                _note_drop(drops, s, "columns")
        rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
        est_tokens = tokens_for_length(len(rendered))
    if est_tokens > budget:
        # Stage 2: Drop sql_definition, sample_row, and 1-hop upstream table column lists before touching target columns
        for s in slices:
            if s.pop("sql_definition", None):
                _note_drop(drops, s, "sql_definition")
            if s.pop("sample_row", None):
                _note_drop(drops, s, "sample_row")
            for t in s.get("upstream_dependencies", {}).get("tables", []):
                if t.pop("columns", None):
                    _note_drop(drops, s, "upstream column lists")
        rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
        est_tokens = tokens_for_length(len(rendered))
    if est_tokens > budget:
        # Compact target columns to names only before dropping them
        for s in slices:
            if "columns" in s:
                _compact_columns(s, drops)
            if s.pop("ctes", None):
                _note_drop(drops, s, "ctes")
        rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
        est_tokens = tokens_for_length(len(rendered))
    if est_tokens > budget:
        for s in slices:
            if s.pop("columns", None):
                _note_drop(drops, s, "columns")
        rendered = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
        est_tokens = tokens_for_length(len(rendered))
        if est_tokens > budget:
            raise InvalidBudgetError(
                f"semantic slice requires at least {est_tokens} tokens; rerun with --max-tokens {est_tokens}"
            )
    dropped = [f"{name}: {', '.join(parts)}" for name, parts in drops.items()]
    return primary, rendered, est_tokens, dropped


def _render_with_coverage(primary: dict[str, Any], fmt: str, max_tokens: int, block: dict[str, Any]) -> str:
    if fmt == "json":
        return render_slice_output({**primary, "coverage": block}, fmt="json", max_tokens=max_tokens)
    base = render_slice_output(primary, fmt=fmt, max_tokens=max_tokens)
    if fmt == "markdown":
        return base + "\n\n" + coverage_markdown(block)
    head, _sep, closing = base.rpartition("\n")
    return "\n".join([head, *coverage_xml_lines(block), closing])


def slice_semantic_context(
    store: DataGraphStore,
    targets: list[str],
    *,
    max_tokens: int = 800,
    fmt: str = "xml",
    include_dimensions: bool = False,
    check_freshness: bool = False,
    strict_anchors: bool = False,
    outline: bool = False,
    no_coverage: bool = False,
    coverage_extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Slice bounded semantic context for one or more metrics/views/tables within max_tokens.

    Unless ``no_coverage`` is set, a ``coverage`` block (see ``coverage.py``) reporting where
    the slice stopped is attached inside the same ``max_tokens`` budget. ``coverage_extra``
    (lazy-mode provider metadata) is always merged into ``coverage``; JSON output renders it,
    and the budget accounts for it.
    """
    if not isinstance(max_tokens, int) or isinstance(max_tokens, bool) or max_tokens <= 0:
        raise InvalidBudgetError("max_tokens must be a positive integer")

    def _collect() -> _CollectedSlices:
        collected = _collect_target_and_induced_slices(
            store,
            targets,
            include_dimensions=include_dimensions,
            strict_anchors=strict_anchors,
        )
        if outline:
            for s in collected.slices:
                s.pop("sql_definition", None)
                s.pop("sample_row", None)
                s.pop("ctes", None)
                if "columns" in s:
                    s["columns"] = [
                        {"name": c["name"], "expr": "", "type": c.get("type", "")}
                        for c in s["columns"]
                    ]
        return collected

    extra = dict(coverage_extra or {})
    # JSON renders the extra keys inside "coverage"; hold their cost out of the slice budget.
    extra_cost = tokens_for_length(len(json.dumps({"coverage": extra}, indent=2))) + 2 if extra and fmt == "json" else 0
    reserve = coverage_reserve(max_tokens, enabled=not no_coverage)
    with store.read_snapshot(check_freshness=check_freshness):
        collected = _collect()
        try:
            primary, rendered, est_tokens, dropped = _fit_slices_to_budget(
                collected, targets, fmt=fmt, max_tokens=max_tokens, budget=max_tokens - reserve - extra_cost
            )
        except InvalidBudgetError:
            if not reserve:
                raise
            # Required content needs the reservation: fall back to leftover-only coverage.
            collected = _collect()
            primary, rendered, est_tokens, dropped = _fit_slices_to_budget(
                collected, targets, fmt=fmt, max_tokens=max_tokens, budget=max_tokens - extra_cost
            )

        def _final(block: dict[str, Any] | None) -> str:
            if fmt == "json" and (block or extra):
                return _render_with_coverage(primary, fmt, max_tokens, {**(block or {}), **extra})
            if block:
                return _render_with_coverage(primary, fmt, max_tokens, block)
            return rendered

        block: dict[str, Any] | None = None
        if not no_coverage:
            record = collect_coverage(
                store,
                slice_nodes=collected.nodes,
                shown_upstream=[
                    {
                        str(t.get("name", "")).lower()
                        for t in [
                            *s.get("upstream_dependencies", {}).get("tables", []),
                            *s.get("upstream_dependencies", {}).get("views", []),
                        ]
                    }
                    for s in collected.slices
                ],
                fallbacks=collected.fallbacks,
                dropped=dropped,
                anchor_nodes=collected.anchors,
            )
            block = fit_coverage(
                record,
                fmt=fmt,
                fits=lambda b: tokens_for_length(len(_final(b))) <= max_tokens,
                tokens=lambda text: tokens_for_length(len(text)),
            )
        rendered = _final(block)
        est_tokens = tokens_for_length(len(rendered))
        if est_tokens > max_tokens:
            raise InvalidBudgetError(
                f"semantic slice requires at least {est_tokens} tokens; rerun with --max-tokens {est_tokens}"
            )
        if block or extra:
            primary["coverage"] = {**(block or {}), **extra}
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
        SELECT question, sql_query, metric_name FROM verified_queries
        WHERE view_id = ? AND (LOWER(metric_name) = LOWER(?) OR metric_name = '')
        ORDER BY query_id
        """,
        (view_id, measure.name),
    )
    verified_queries = [
        {"question": _redact_verified_query(str(r["question"])), "sql": _redact_verified_query(str(r["sql_query"]))}
        for r in vqr_rows
        if r["metric_name"] or _verified_query_matches_metric(str(r["sql_query"]), measure, view_node)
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
        "verified_queries_not_selected_count": len(vqr_rows) - len(verified_queries),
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


def _query_node_columns(store: DataGraphStore, node: DataNode) -> list[Any]:
    col_rows = store.rows(
        """
        SELECT n.name, n.formula, n.data_type, n.pii_tag, n.unmasked_pii
        FROM nodes n
        JOIN edges e ON e.target_id = n.node_id
        WHERE e.source_id = ? AND e.kind IN ('HAS_COLUMN', 'PROJECTS_COLUMN') AND n.kind = 'column'
        ORDER BY n.rowid
        """,
        (node.node_id,),
    )
    if col_rows:
        seen_names: set[str] = set()
        deduped: list[Any] = []
        for r in col_rows:
            nm = str(r["name"])
            if nm not in seen_names:
                seen_names.add(nm)
                deduped.append(r)
        return deduped
    return store.rows(
        "SELECT name, formula, data_type, pii_tag, unmasked_pii FROM nodes WHERE kind = 'column' AND file_path = ? ORDER BY rowid",
        (node.file_path,),
    )


def _build_view_or_model_slice(store: DataGraphStore, node: DataNode) -> dict[str, Any]:
    col_rows = _query_node_columns(store, node)
    cte_rows = store.rows(
        "SELECT name, grain, filters_json, joins_json FROM nodes WHERE kind = 'cte' AND file_path = ? ORDER BY rowid",
        (node.file_path,),
    )
    ctes_info: list[dict[str, Any]] = []
    all_invariants: list[str] = list(node.metadata.get("derived_invariants", []))
    for j_str in node.joins:
        if j_str not in all_invariants:
            all_invariants.append(j_str)
    for cr in cte_rows:
        c_filters = json.loads(str(cr["filters_json"] or "[]"))
        c_joins = json.loads(str(cr["joins_json"] or "[]"))
        for cj in c_joins:
            if cj not in all_invariants:
                all_invariants.append(cj)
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
    up_tables: list[dict[str, Any]] = []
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
                    up_cols = [str(cr["name"]) for cr in _query_node_columns(store, up_node)]
                    up_key = up_node.primary_key or up_node.grain or ""
                    target_grain = (node.grain or node.primary_key or "").strip().lower()
                    is_mysql_node = node.metadata.get("dialect") == "mysql" or node.domain == "mysql"
                    entry: dict[str, Any] = {
                        "name": up_node.name,
                        "key": up_key,
                        "file": up_node.file_path,
                        "hop": hop + 1,
                    }
                    if not is_mysql_node and target_grain and up_key and up_key.strip().lower() != target_grain:
                        sql_txt = node.sql_text or ""
                        has_group_by = bool(re.search(r"\bgroup\s+by\b", sql_txt, re.IGNORECASE))
                        has_left_join = bool(re.search(r"\bleft\s+join\b", sql_txt, re.IGNORECASE))
                        if has_group_by and not has_left_join:
                            entry["grain_change"] = "aggregated"
                        else:
                            entry["fan_out_risk"] = "true"
                    if up_cols:
                        if len(up_cols) > 15:
                            key_set = [
                                k.strip()
                                for k in (up_node.primary_key or up_node.grain or "").split(",")
                                if k.strip() and k.strip() in up_cols
                            ]
                            sql_idents = {
                                tok.lower()
                                for tok in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", node.sql_text or "")
                            }
                            ref_cols = [c for c in up_cols if c.lower() in sql_idents]
                            head_cols = list(dict.fromkeys([*key_set, *ref_cols[:12], *up_cols[:12]]))[:14]
                            rem = len(up_cols) - len(head_cols)
                            entry["columns"] = ", ".join(head_cols) + (f" (+{rem} more)" if rem > 0 else "")
                        else:
                            entry["columns"] = ", ".join(up_cols)
                    up_tables.append(entry)
                    next_frontier.append(sid)
        frontier = next_frontier

    col_descs: dict[str, str] = node.metadata.get("column_descriptions", {})
    cols_payload: list[dict[str, str]] = []
    for r in col_rows:
        c_name = str(r["name"])
        c_expr = str(r["formula"] or "")
        c_type = str(r["data_type"] or "")
        c_desc = col_descs.get(c_name, "")
        c_entry: dict[str, str] = {"name": c_name, "expr": c_expr}
        if c_type:
            c_entry["type"] = c_type
        if c_desc and c_desc == c_expr:
            c_entry["expr"] = ""
        cols_payload.append(c_entry)

    is_mysql = node.metadata.get("dialect") == "mysql" or node.domain == "mysql"
    default_invariant = "MySQL OLTP table" if is_mysql else "Governed dbt model"
    display_filters = node.metadata.get("scoped_filters") or node.filters
    res: dict[str, Any] = {
        "metric": node.name,
        "domain": node.domain or node.layer or "warehouse",
        "file_path": node.file_path,
        "target_measure": {
            "name": node.name,
            "grain": node.grain,
            "formula": f"TABLE {node.qualified_name} ({len(col_rows)} columns)",
            "additivity": "unknown",
            "critical_invariant": "; ".join(display_filters) if display_filters else default_invariant,
            "derived_invariants": all_invariants[:8],
        },
        "columns": cols_payload,
        "ctes": ctes_info,
        "upstream_dependencies": {
            "views": [],
            "tables": up_tables,
        },
        "verified_queries": [],
    }
    if node.metadata.get("indexes"):
        res["indexes"] = node.metadata["indexes"]
    if node.metadata.get("unindexed_foreign_keys"):
        res["unindexed_foreign_keys"] = node.metadata["unindexed_foreign_keys"]
    if node.metadata.get("sample_row"):
        res["sample_row"] = node.metadata["sample_row"]
    if not node.metadata.get("ddl_table") and node.sql_text and len(node.sql_text) <= 2000:
        res["sql_definition"] = node.sql_text.strip()
    return res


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
        if payload.get("verified_queries_not_selected_count"):
            lines.append(f"- {payload['verified_queries_not_selected_count']} view-level examples not selected; metric relevance was not established.")
        return "\n".join(lines)

    if "slices" in payload:
        sub_fmt = "hybrid" if fmt == "hybrid" else "xml"
        blocks = [render_slice_output(s, fmt=sub_fmt, max_tokens=max_tokens) for s in payload["slices"]]
        return "<semantic_slices>\n" + "\n".join(blocks) + "\n</semantic_slices>"

    is_hybrid = fmt == "hybrid"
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
    for d_inv in tm.get("derived_invariants", []):
        lines.append(f'    <derived_invariant>{_xml_escape(str(d_inv))}</derived_invariant>')
    lines.append("  </target_measure>")
    if payload.get("columns"):
        lines.append("  <columns>")
        for c in payload["columns"]:
            if is_hybrid:
                line = _xml_escape(str(c["name"]))
                if c.get("type"):
                    line += f': {_xml_escape(str(c["type"]))}'
                if c.get("expr") and c["expr"] != c["name"]:
                    line += f' = {_xml_escape(str(c["expr"]))}'
                lines.append(f"    {line}")
            else:
                type_attr = f' type={_xml_attr(c["type"])}' if c.get("type") else ""
                expr_attr = f' expr={_xml_attr(c["expr"])}' if c.get("expr") and c["expr"] != c["name"] else ""
                lines.append(f'    <column name={_xml_attr(c["name"])}{type_attr}{expr_attr} />')
        lines.append("  </columns>")
    if payload.get("indexes"):
        lines.append("  <indexes>")
        for ix in payload["indexes"]:
            cols_str = ", ".join(ix.get("columns", []))
            if is_hybrid:
                prefix = "UNIQUE " if ix.get("unique") else ""
                lines.append(f'    {prefix}{ix.get("name", "")}({cols_str})')
            else:
                uniq_str = "true" if ix.get("unique") else "false"
                lines.append(
                    f'    <index name={_xml_attr(ix.get("name", ""))} columns={_xml_attr(cols_str)} unique="{uniq_str}" />'
                )
        lines.append("  </indexes>")
    if payload.get("unindexed_foreign_keys"):
        lines.append("  <unindexed_foreign_keys>")
        for ufk in payload["unindexed_foreign_keys"]:
            lines.append(f'    <foreign_key>{_xml_escape(str(ufk))}</foreign_key>')
        lines.append("  </unindexed_foreign_keys>")
    if payload.get("sample_row"):
        lines.append(f'  <sample_row>{_xml_escape(json.dumps(payload["sample_row"]))}</sample_row>')
    if payload.get("sql_definition"):
        lines.append(f'  <sql_definition>{_xml_escape(str(payload["sql_definition"]))}</sql_definition>')
    lines.append("  <upstream_dependencies>")
    for v in payload.get("upstream_dependencies", {}).get("views", []):
        lines.append(
            f'    <view name={_xml_attr(v.get("name", ""))} grain={_xml_attr(v.get("grain", ""))} />'
        )
    for t in payload.get("upstream_dependencies", {}).get("tables", []):
        extra_attrs = ""
        if t.get("file"):
            extra_attrs += f' file={_xml_attr(t["file"])}'
        if t.get("fan_out_risk"):
            extra_attrs += f' fan_out_risk={_xml_attr(t["fan_out_risk"])}'
        if t.get("grain_change"):
            extra_attrs += f' grain_change={_xml_attr(t["grain_change"])}'
        if t.get("columns"):
            extra_attrs += f' columns={_xml_attr(t["columns"])}'
        lines.append(
            f'    <table name={_xml_attr(t.get("name", ""))} key={_xml_attr(t.get("key", ""))}{extra_attrs} />'
        )
    lines.append("  </upstream_dependencies>")
    if payload.get("verified_queries"):
        lines.append("  <verified_queries>")
        for q in payload["verified_queries"]:
            lines.append(
                f'    <query question={_xml_attr(q.get("question", ""))}>{_xml_escape(q.get("sql", ""))}</query>'
            )
        lines.append("  </verified_queries>")
    if payload.get("verified_queries_not_selected_count"):
        lines.append(f'  <verified_queries_not_selected count="{int(payload["verified_queries_not_selected_count"])}" reason="metric relevance not established" />')
    lines.append("</semantic_slice>")
    return "\n".join(lines)


def _compute_scale_recommendation(store: DataGraphStore) -> dict[str, Any]:
    file_rows = store.rows("SELECT COUNT(*) AS n, COALESCE(SUM(loc), 0) AS total_loc FROM files")
    files_indexed = int(file_rows[0]["n"]) if file_rows else 0
    total_loc = int(file_rows[0]["total_loc"]) if file_rows else 0
    kind_counts = {
        str(r["kind"]): int(r["n"])
        for r in store.rows("SELECT kind, COUNT(*) AS n FROM nodes GROUP BY kind")
    }
    models = kind_counts.get("model", 0)
    semantic_views = kind_counts.get("semantic_view", 0)
    measures = kind_counts.get("measure", 0)
    unmasked_pii = int(
        store.rows("SELECT COUNT(*) AS n FROM nodes WHERE unmasked_pii = 1")[0]["n"]
    )
    large_models: list[str] = []
    for r in store.rows("SELECT qualified_name, sql_text FROM nodes WHERE kind = 'model'"):
        sql_lines = len((r["sql_text"] or "").splitlines())
        if sql_lines >= 150:
            large_models.append(str(r["qualified_name"]))

    compact = (
        (models + semantic_views) < 15
        and total_loc < 1500
        and not large_models
        and semantic_views == 0
    )
    return {
        "mode": "map_then_read" if compact else "slice_first",
        "bypass_slicer": compact,
        "files_indexed": files_indexed,
        "total_loc": total_loc,
        "models": models,
        "semantic_views": semantic_views,
        "measures": measures,
        "unmasked_pii_count": unmasked_pii,
        "large_models": large_models[:10],
    }


def build_data_map(
    store: DataGraphStore,
    *,
    max_tokens: int = 2000,
    fmt: str = "markdown",
    check_freshness: bool = False,
    recommend_workflow: bool = False,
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
        payload: dict[str, Any] = {
            "tokens": tokens_for_length(len(json.dumps(items))),
            "items": items,
        }
        if recommend_workflow:
            payload["workflow_recommendation"] = _compute_scale_recommendation(store)
        return payload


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
        # Expand minimal morphological singular/plural stems and standard domain aliases
        expanded_words = set(words)
        for w in list(words):
            if w.endswith("s") and len(w) > 3:
                expanded_words.add(w[:-1])
            if w in {"bank", "banks", "fdic"}:
                expanded_words.update({"financial", "institution", "entities", "timeseries", "attributes"})
        asks_limit_ties = bool(words & {"ties", "tie", "inconsistent"}) or "top-n" in low_prompt
        candidates = [
            store._row_to_node(r)
            for r in store.rows(
                "SELECT * FROM nodes WHERE kind IN ('measure', 'semantic_view', 'model', 'column')"
            )
        ]
        # Map parent model -> column names for column-aware table scoring
        model_cols: dict[str, list[str]] = {}
        for er in store.rows(
            """
            SELECT e.source_id, n.name FROM edges e
            JOIN nodes n ON n.node_id = e.target_id
            WHERE e.kind IN ('HAS_COLUMN', 'PROJECTS_COLUMN') AND n.kind = 'column'
            """
        ):
            model_cols.setdefault(str(er["source_id"]), []).append(str(er["name"]).lower())

        scored: list[tuple[float, DataNode]] = []
        for m in candidates:
            m_low = m.name.lower()
            if m.kind == "column" and len(m_low) < 2 and m_low not in expanded_words:
                continue
            score = 0.0
            if m_low in expanded_words or (len(m_low) >= 4 and m_low in low_prompt):
                score += 12.0 if m.kind != "column" else 9.0
            m_tokens = [tok for tok in m.name.lower().split("_") if len(tok) > 2]
            matched_toks = 0
            for tok in m_tokens:
                if tok in expanded_words:
                    score += 3.0 if m.kind != "column" else 1.5
                    matched_toks += 1
            if len(m_tokens) >= 2 and matched_toks == len(m_tokens):
                score += 6.0
            elif matched_toks >= 2:
                score += 3.0
            if m.domain and m.domain.lower() in low_prompt:
                score += 4.0
            for syn in m.metadata.get("synonyms", []):
                if str(syn).lower() in low_prompt:
                    score += 8.0
            if m.kind == "model":
                for col_name in model_cols.get(m.node_id, []):
                    if col_name in expanded_words or (len(col_name) > 4 and col_name in low_prompt):
                        score += 2.5
                c_descs = m.metadata.get("column_descriptions")
                if isinstance(c_descs, dict):
                    d_blob = " ".join(str(v).lower() for v in c_descs.values())
                    for w in words:
                        if len(w) > 4 and w in d_blob:
                            score += 1.0
                s_row = m.metadata.get("sample_row")
                if isinstance(s_row, dict):
                    s_blob = json.dumps(s_row).lower()
                    for w in words:
                        if len(w) > 4 and w in s_blob:
                            score += 2.0
                if asks_limit_ties and m.metadata.get("has_limit_clause"):
                    score += 20.0
            if score > 0:
                scored.append((score, m))
        kind_rank = {"measure": 0, "model": 1, "semantic_view": 2, "column": 3}
        scored.sort(key=lambda pair: (-pair[0], kind_rank.get(pair[1].kind, 9), pair[1].name))
        confident = bool(scored) and scored[0][0] >= 4.0
        top_anchors = [pair[1].node_id for pair in scored[:8]] if confident else []
        # Select high-confidence models (grouping tables sharing the top model's prefix family)
        model_pairs = [(sc, nd) for sc, nd in scored if nd.kind == "model"] if confident else []
        if model_pairs:
            lead_toks = [t for t in model_pairs[0][1].name.lower().split("_") if len(t) > 2]
            if len(lead_toks) >= 2:
                lead_prefix = f"{lead_toks[0]}_{lead_toks[1]}_"
                model_pairs = [
                    (sc + (6.0 if nd.name.lower().startswith(lead_prefix) else 0.0), nd)
                    for sc, nd in model_pairs
                ]
                model_pairs.sort(key=lambda pair: (-pair[0], pair[1].name))
            best_m_score = model_pairs[0][0]
            max_m = 8 if asks_limit_ties else 4
            min_ratio = 0.40 if asks_limit_ties else 0.55
            top_models = [
                nd.name
                for sc, nd in model_pairs[:max_m]
                if sc >= best_m_score * min_ratio
                or nd.name.lower() in expanded_words
                or (len(nd.name) >= 5 and nd.name.lower() in low_prompt)
            ]
            if not top_models:
                top_models = [model_pairs[0][1].name]
        else:
            top_models = []

        is_reconcile = any(
            w in low_prompt for w in ("vs", "variance", "reconcile", "lower", "higher", "differs", "why is")
        )
        is_impact = any(
            w in low_prompt for w in ("what breaks", "downstream", "blast radius", "impact", "who uses")
        )

        mode = "view_fallback"
        if confident and is_reconcile and len(scored) >= 2:
            mode = "reconcile_flow"
            rec_cmd = shlex.join(["datagraph-slicer", "flow", "--metric", scored[0][1].name, "--from", scored[0][1].name, "--to", scored[1][1].name])
        elif confident and is_impact and scored:
            mode = "impact_query"
            rec_cmd = shlex.join(["datagraph-slicer", "impact", "--table", scored[0][1].name])
        elif confident and scored:
            mode = "metric_slice"
            rec_cmd = shlex.join(["datagraph-slicer", "slice", "--metric", scored[0][1].name, "--format", "xml", "--max-tokens", "800"])
        else:
            rec_cmd = "datagraph-slicer map --format markdown"

        return {
            "schema": "datagraph-route-v1",
            "prompt": prompt,
            "mode": mode,
            "resolved_anchors": top_anchors,
            "resolved_models": top_models,
            "recommended_command": rec_cmd,
            "recommended_max_tokens": 800,
        }
