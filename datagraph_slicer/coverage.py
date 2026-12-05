# Copyright 2026 Chris Cholette
# SPDX-License-Identifier: Apache-2.0

"""Slice coverage: what a bounded data slice left out, and why.

A slice is a bounded answer. This module records where the bound fell so a consuming
model can decide whether to expand instead of assuming the slice is complete:

* ``depth`` -- slices expand two hops of upstream ``DEPENDS_ON`` lineage and no
  downstream lineage; ``frontier`` names included nodes whose upstream or downstream
  neighbours were not expanded.
* ``unresolved`` -- ``ref()`` targets, physical tables, undeclared ``source()`` tables,
  unrendered Jinja macros, and column references the extractor could not bind, each
  with up to three name-matched candidates (hints only; never added to the slice).
* ``incomplete`` -- included models whose own definition is partial: Jinja placeholders
  (columns shown as ``1``), ``SELECT *`` from an upstream relation, SQL that did not
  parse, or a SQL body too long to embed.
* ``anchor_fallbacks`` -- anchors that resolved to something other than what was asked
  (a column anchor widened to its model, an ignored qualifier, an ambiguous name).
* ``budget`` -- content cut to satisfy ``--max-tokens``.
* ``next`` -- ready-to-run anchors that would extend the slice.

The block is additive and budgeted: it is rendered inside the same ``--max-tokens``
budget as the slice, trimmed list-by-list, with a ``more`` count for anything trimmed.
"""

from __future__ import annotations

import difflib
import json
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from xml.sax import saxutils

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from .ingestor import DataNode
from .store import DataGraphStore

MAX_COVERAGE_TOKENS = 600
# The reference sibling reserves from 2000; this tool defaults to --max-tokens 800, so reserve from there.
COVERAGE_RESERVE_MIN_BUDGET = 800
COVERAGE_RESERVE_CAP = 400
SQL_DEFINITION_CHAR_LIMIT = 2000
UPSTREAM_HOPS = 2

_FRONTIER_ENTRY_CAP = 8
_FRONTIER_NODE_CAP = 6
_UNRESOLVED_CAP = 8
_CANDIDATE_CAP = 3
_INCOMPLETE_CAP = 6
_FALLBACK_CAP = 3
_DROPPED_CAP = 6
_NEXT_CAP = 3
_NAME_LIST_CAP = 4

_LINEAGE_KINDS = ("model", "source", "semantic_view")
_DOWNSTREAM_EDGE_KINDS = ("DEPENDS_ON", "EXPOSES")
_JINJA_BUILTINS = frozenset(
    {"ref", "source", "config", "var", "is_incremental", "this", "env_var", "log", "return", "adapter",
     "run_query", "target", "exceptions", "statement", "load_result", "caller", "super", "range", "loop"}
)
_MACRO_CALL_RE = re.compile(r"\{\{-?\s*([A-Za-z_][\w.]*)\s*\(")
_MACRO_DEF_RE = re.compile(r"\{%-?\s*macro\s+([A-Za-z_]\w*)\s*\(")
# XML 1.0 forbids most C0 control characters even when escaped.
_XML_INVALID_RE = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f￾￿]")


@dataclass(frozen=True)
class FrontierEntry:
    node: str
    direction: str  # 'upstream' | 'downstream'
    unexpanded: tuple[str, ...]


@dataclass(frozen=True)
class UnresolvedEntry:
    source: str
    kind: str  # 'ref' | 'relation' | 'source' | 'macro' | 'column'
    name: str
    candidates: tuple[str, ...] = ()
    reason: str = ""


@dataclass(frozen=True)
class IncompleteEntry:
    node: str
    reason: str


@dataclass(frozen=True)
class AnchorFallback:
    anchor: str
    resolved: str
    reason: str


@dataclass(frozen=True)
class SliceCoverage:
    """Immutable coverage record; the serialized block is derived via ``to_dict``."""

    upstream_hops: int = UPSTREAM_HOPS
    downstream_hops: int = 0
    frontier: tuple[FrontierEntry, ...] = ()
    unresolved: tuple[UnresolvedEntry, ...] = ()
    incomplete: tuple[IncompleteEntry, ...] = ()
    fallbacks: tuple[AnchorFallback, ...] = ()
    dropped: tuple[str, ...] = ()
    next_anchors: tuple[str, ...] = ()
    more: tuple[tuple[str, int], ...] = ()

    def is_empty(self) -> bool:
        """True when the slice reached everything the graph knows about."""
        return not (
            self.frontier or self.unresolved or self.incomplete or self.fallbacks or self.dropped or self.next_anchors
        )

    def to_dict(self) -> dict:
        depth: dict = {"upstream_hops": self.upstream_hops, "downstream_hops": self.downstream_hops}
        if self.frontier:
            depth["frontier"] = [
                {"node": f.node, "direction": f.direction, "unexpanded": list(f.unexpanded)} for f in self.frontier
            ]
        block: dict = {"depth": depth}
        if self.unresolved:
            block["unresolved"] = [
                {
                    "from": u.source,
                    "kind": u.kind,
                    "name": u.name,
                    "candidates": list(u.candidates),
                    **({"reason": u.reason} if u.reason else {}),
                }
                for u in self.unresolved
            ]
        if self.incomplete:
            block["incomplete"] = [{"node": i.node, "reason": i.reason} for i in self.incomplete]
        if self.fallbacks:
            block["anchor_fallbacks"] = [
                {"anchor": f.anchor, "resolved": f.resolved, "reason": f.reason} for f in self.fallbacks
            ]
        if self.dropped:
            block["budget"] = {"dropped": list(self.dropped)}
        if self.next_anchors:
            block["next"] = list(self.next_anchors)
        if self.more:
            block["more"] = dict(self.more)
        return block


# --------------------------------------------------------------------------------------
# Collection
# --------------------------------------------------------------------------------------


def _label(node: DataNode) -> str:
    return node.name if node.kind in {"model", "semantic_view", "measure"} else node.qualified_name


def _short_list(names: Iterable[str], cap: int = _NAME_LIST_CAP) -> str:
    items = list(dict.fromkeys(names))
    head = ", ".join(items[:cap])
    return head + (f" (+{len(items) - cap})" if len(items) > cap else "")


class _Graph:
    """Read-through cache over the store for one coverage pass."""

    def __init__(self, store: DataGraphStore):
        self.store = store
        self._nodes: dict[str, DataNode | None] = {}
        self._ups: dict[str, tuple[list[str], list[str]]] = {}
        self._downs: dict[str, list[str]] = {}
        self._names: list[tuple[str, str, str]] | None = None
        self._dist: dict[str, dict[str, int]] = {}

    def node(self, node_id: str) -> DataNode | None:
        if node_id not in self._nodes:
            self._nodes[node_id] = self.store.get_node(node_id)
        return self._nodes[node_id]

    def ups(self, node_id: str) -> tuple[list[str], list[str]]:
        """(indexed upstream ids, dangling upstream ids) over DEPENDS_ON."""
        if node_id not in self._ups:
            real: list[str] = []
            dangling: list[str] = []
            for r in self.store.rows(
                "SELECT DISTINCT source_id FROM edges WHERE target_id = ? AND kind = 'DEPENDS_ON'", (node_id,)
            ):
                sid = str(r["source_id"])
                if sid == node_id:
                    continue
                (real if self.node(sid) is not None else dangling).append(sid)
            self._ups[node_id] = (sorted(real), sorted(dangling))
        return self._ups[node_id]

    def downs(self, node_id: str) -> list[str]:
        if node_id not in self._downs:
            placeholders = ",".join("?" * len(_DOWNSTREAM_EDGE_KINDS))
            out = [
                str(r["target_id"])
                for r in self.store.rows(
                    f"SELECT DISTINCT target_id FROM edges WHERE source_id = ? AND kind IN ({placeholders})",
                    (node_id, *_DOWNSTREAM_EDGE_KINDS),
                )
                if str(r["target_id"]) != node_id
            ]
            self._downs[node_id] = sorted(t for t in out if self.node(t) is not None)
        return self._downs[node_id]

    def relation_names(self) -> list[tuple[str, str, str]]:
        """(node_id, kind, lowercase leaf name) for every relation-like node."""
        if self._names is None:
            self._names = [
                (str(r["node_id"]), str(r["kind"]), str(r["name"]).lower())
                for r in self.store.rows(
                    "SELECT node_id, kind, name FROM nodes WHERE kind IN ('model', 'source', 'semantic_view') ORDER BY node_id"
                )
            ]
        return self._names

    def upstream_distances(self, node_id: str, max_hops: int = 6) -> dict[str, int]:
        if node_id in self._dist:
            return self._dist[node_id]
        dist: dict[str, int] = {node_id: 0}
        self._dist[node_id] = dist
        layer = [node_id]
        for hop in range(1, max_hops + 1):
            nxt: list[str] = []
            for cur in layer:
                for up in self.ups(cur)[0]:
                    if up not in dist:
                        dist[up] = hop
                        nxt.append(up)
            layer = nxt
            if not layer:
                break
        return dist


def rank_relation_candidates(graph: _Graph, name: str, *, exclude: Iterable[str] = ()) -> tuple[str, ...]:
    """Up to three relation node ids whose leaf name best matches ``name`` (hints only)."""
    leaf = name.split(".")[-1].strip().strip('"`').lower()
    if not leaf:
        return ()
    skip = set(exclude)
    scored: list[tuple[float, str]] = []
    for node_id, _kind, nm in graph.relation_names():
        if node_id in skip:
            continue
        if nm == leaf:
            score = 3.0
        elif leaf in nm or nm in leaf:
            score = 2.0 - abs(len(nm) - len(leaf)) / 100.0
        else:
            ratio = difflib.SequenceMatcher(None, leaf, nm).ratio()
            if ratio < 0.75:
                continue
            score = 1.0 + ratio
        scored.append((score, node_id))
    scored.sort(key=lambda pair: (-pair[0], pair[1]))
    return tuple(node_id for _score, node_id in scored[:_CANDIDATE_CAP])


def _column_candidates(graph: _Graph, model_id: str, leaf: str) -> tuple[str, ...]:
    rows = graph.store.rows(
        "SELECT node_id, metadata_json FROM nodes WHERE kind = 'column' AND LOWER(name) = LOWER(?) ORDER BY node_id",
        (leaf,),
    )
    if not rows:
        return ()
    dist = graph.upstream_distances(model_id)
    ranked: list[tuple[int, str]] = []
    for r in rows:
        parent = str(json.loads(r["metadata_json"] or "{}").get("parent_model") or "")
        if parent == model_id:
            continue
        ranked.append((dist.get(parent, 99), str(r["node_id"])))
    ranked.sort()
    return tuple(cid for _d, cid in ranked[:_CANDIDATE_CAP])


def _local_aliases(store: DataGraphStore, model: DataNode) -> set[str]:
    aliases: set[str] = set()
    for r in store.rows(
        "SELECT name, metadata_json FROM nodes WHERE kind = 'cte' AND file_path = ?", (model.file_path,)
    ):
        aliases.add(str(r["name"]).lower())
        for proj in json.loads(r["metadata_json"] or "{}").get("projections", []):
            if proj and proj[0] != "*":
                aliases.add(str(proj[0]).lower())
    return aliases


def _unbound_columns(graph: _Graph, model: DataNode) -> list[UnresolvedEntry]:
    rows = graph.store.rows(
        """
        SELECT DISTINCT e.source_id FROM edges e
        JOIN nodes c ON c.node_id = e.target_id
        LEFT JOIN nodes s ON s.node_id = e.source_id
        WHERE c.kind = 'column' AND c.file_path = ? AND s.node_id IS NULL
          AND e.kind IN ('PROJECTS_COLUMN', 'AGGREGATES_COLUMN')
        ORDER BY e.source_id
        """,
        (model.file_path,),
    )
    if not rows:
        return []
    local = _local_aliases(graph.store, model)
    with_hint: list[UnresolvedEntry] = []
    without_hint: list[str] = []
    for r in rows:
        leaf = str(r["source_id"]).split(":", 1)[-1].split(".")[-1]
        if not leaf or leaf.lower() in local or leaf.lower() == model.name.lower():
            continue
        cands = _column_candidates(graph, model.node_id, leaf)
        if cands:
            with_hint.append(UnresolvedEntry(_label(model), "column", leaf, cands))
        else:
            without_hint.append(leaf)
    if without_hint:
        with_hint.append(
            UnresolvedEntry(
                _label(model),
                "column",
                _short_list(without_hint),
                (),
                "no indexed upstream column (upstream schema not declared)",
            )
        )
    return with_hint


def _macro_entries(graph: _Graph, model: DataNode) -> list[UnresolvedEntry]:
    names = [
        m for m in dict.fromkeys(_MACRO_CALL_RE.findall(model.sql_text or ""))
        if m.split(".")[0] not in _JINJA_BUILTINS
    ]
    entries: list[UnresolvedEntry] = []
    for name in names:
        leaf = name.split(".")[-1]
        cands: list[str] = []
        if "." not in name:
            for r in graph.store.rows(
                "SELECT DISTINCT file_path, sql_text FROM nodes WHERE kind = 'model' AND sql_text LIKE ? ORDER BY file_path",
                (f"%macro%{leaf}%",),
            ):
                if leaf in _MACRO_DEF_RE.findall(str(r["sql_text"] or "")):
                    cands.append(str(r["file_path"]))
        reason = "macro not rendered" if cands or "." not in name else "package macro not rendered"
        entries.append(UnresolvedEntry(_label(model), "macro", name, tuple(cands[:_CANDIDATE_CAP]), reason))
    return entries


def _unresolved_for(graph: _Graph, model: DataNode, *, include_columns: bool) -> list[UnresolvedEntry]:
    entries: list[UnresolvedEntry] = []
    real_ups, dangling = graph.ups(model.node_id)
    for sid in dangling:
        name = sid.split(":", 1)[-1]
        kind = "ref" if sid.startswith("model:") else "relation"
        entries.append(
            UnresolvedEntry(
                _label(model), kind, name, rank_relation_candidates(graph, name), "no indexed model with this name"
            )
        )
    for d in graph.store.rows(
        "SELECT DISTINCT message FROM diagnostics WHERE node_id = ? AND code = 'UNRESOLVED_RELATION' ORDER BY message",
        (model.node_id,),
    ):
        name = str(d["message"])
        entries.append(
            UnresolvedEntry(
                _label(model), "relation", name, rank_relation_candidates(graph, name), "table is not an indexed model"
            )
        )
    for up in real_ups:
        up_node = graph.node(up)
        if up_node and up_node.kind == "source" and not up_node.file_path.endswith((".yml", ".yaml")):
            cands = rank_relation_candidates(graph, up_node.name, exclude={up})
            entries.append(
                UnresolvedEntry(_label(model), "source", up_node.qualified_name, cands, "not declared in a sources yml")
            )
    if model.metadata.get("ingest_mode") == "opaque":
        entries.extend(_macro_entries(graph, model))
    if include_columns:
        entries.extend(_unbound_columns(graph, model))
    return entries


def _star_targets(select: exp.Select) -> tuple[bool, list[str]]:
    """(has a star projection, relation names the stars expand) for one SELECT."""
    tables = [t for t in select.find_all(exp.Table) if t.name]
    by_alias = {t.alias_or_name.lower(): t.name for t in tables}
    targets: list[str] = []
    has_star = False
    for proj in select.expressions:
        if isinstance(proj, exp.Star):
            has_star = True
            targets.extend(t.name for t in tables)
        elif isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star):
            has_star = True
            qual = str(proj.table or "").lower()
            targets.append(by_alias.get(qual, qual) if qual else "")
    return has_star, [t for t in targets if t]


def _star_sources(graph: _Graph, model: DataNode) -> list[str]:
    """External relations whose columns reach the model's output only through ``SELECT *``.

    A CTE is lossy when it star-selects an external relation (its columns are unknown at
    parse time) or another lossy CTE. The model's column list is incomplete when a CTE no
    other CTE reads (the one the final SELECT reads) is lossy. Returns [] when complete.
    """
    ctes: list[tuple[str, exp.Select | None]] = []
    for r in graph.store.rows(
        "SELECT name, sql_text FROM nodes WHERE kind = 'cte' AND file_path = ? ORDER BY rowid",
        (model.file_path,),
    ):
        try:
            tree = sqlglot.parse_one(str(r["sql_text"] or ""), read="snowflake")
        except SqlglotError:
            tree = None
        select = tree if isinstance(tree, exp.Select) else (tree.find(exp.Select) if tree is not None else None)
        ctes.append((str(r["name"]).lower(), select))
    ups = [n for n in (graph.node(u) for u in graph.ups(model.node_id)[0]) if n]
    rendered_names: dict[str, str] = {}
    for up in ups:
        rendered_names[up.name.lower()] = _label(up)
        src = str(up.metadata.get("source_name") or "")
        if up.kind == "source" and src:
            rendered_names[f"{src}__{up.name}".lower()] = _label(up)
    if not ctes:
        return [_label(n) for n in ups]
    local = {name for name, _ in ctes}
    lossy: dict[str, list[str]] = {}
    referenced: set[str] = set()
    for name, select in ctes:
        if select is None:
            continue
        referenced.update(t.name.lower() for t in select.find_all(exp.Table) if t.name.lower() in local)
        has_star, targets = _star_targets(select)
        if not has_star:
            continue
        roots: list[str] = []
        for t in targets:
            key = t.lower()
            if key in lossy:
                roots.extend(lossy[key])
            elif key not in local:
                roots.append(rendered_names.get(key, t))
        if roots:
            lossy[name] = list(dict.fromkeys(roots))
    terminal = [name for name, _ in ctes if name not in referenced]
    out: list[str] = []
    for name in terminal:
        out.extend(lossy.get(name, []))
    return list(dict.fromkeys(out))


def _incomplete_for(graph: _Graph, model: DataNode) -> list[IncompleteEntry]:
    entries: list[IncompleteEntry] = []
    meta = model.metadata
    label = _label(model)
    if meta.get("ingest_mode") == "opaque":
        placeholders = [
            str(r["name"])
            for r in graph.store.rows(
                "SELECT name, formula FROM nodes WHERE kind = 'column' AND file_path = ? ORDER BY rowid",
                (model.file_path,),
            )
            if str(r["formula"] or "").strip() == "1"
        ]
        if placeholders:
            reason = (
                f"Jinja not rendered; {len(placeholders)} column expressions shown as 1 are placeholders: "
                + _short_list(placeholders)
            )
        else:
            reason = "Jinja not rendered; lineage came from a regex fallback"
        entries.append(IncompleteEntry(label, reason))
    elif meta.get("schema_complete") is False and model.kind == "model" and not meta.get("ddl_table"):
        stars = _star_sources(graph, model)
        if stars:
            entries.append(IncompleteEntry(label, f"SELECT * from {_short_list(stars)}: inherited columns not listed"))
    for d in graph.store.rows(
        "SELECT code FROM diagnostics WHERE node_id = ? AND code IN ('sql_parse_error', 'SQLGLOT_FALLBACK_SYNTAX') LIMIT 1",
        (model.node_id,),
    ):
        entries.append(IncompleteEntry(label, f"SQL did not parse ({d['code']}); CTEs and columns may be missing"))
    if (
        model.kind == "model"
        and not meta.get("ddl_table")
        and model.sql_text
        and len(model.sql_text) > SQL_DEFINITION_CHAR_LIMIT
    ):
        entries.append(
            IncompleteEntry(
                label,
                f"sql_definition omitted ({len(model.sql_text)} chars > {SQL_DEFINITION_CHAR_LIMIT}); read {model.file_path}",
            )
        )
    return entries


def collect_coverage(
    store: DataGraphStore,
    *,
    slice_nodes: list[DataNode],
    shown_upstream: list[set[str]],
    fallbacks: list[AnchorFallback],
    dropped: list[str],
) -> SliceCoverage:
    """Gather the untrimmed coverage record for a finished slice (all DB reads happen here).

    ``slice_nodes[i]`` is the node behind the i-th emitted slice; ``shown_upstream[i]`` the
    lowercase names of upstream relations that slice still lists after budget trimming.
    """
    graph = _Graph(store)
    included: set[str] = set()
    rank: dict[str, int] = {}

    def _add(node_id: str, r: int) -> None:
        included.add(node_id)
        rank[node_id] = min(rank.get(node_id, r), r)

    for node, shown in zip(slice_nodes, shown_upstream):
        _add(node.node_id, 0)
        if node.kind == "measure":
            view_id = str(node.metadata.get("view_id") or "")
            if view_id and graph.node(view_id):
                _add(view_id, 1)
            for entry in node.metadata.get("upstream_tables", []):
                t_name = str(entry.get("table", "")).lower()
                for nid, kind, nm in graph.relation_names():
                    if kind == "model" and nm == t_name.split(".")[-1]:
                        _add(nid, 1)
            continue
        layer = [node.node_id]
        for hop in range(1, UPSTREAM_HOPS + 1):
            nxt: list[str] = []
            for cur in layer:
                for up in graph.ups(cur)[0]:
                    up_node = graph.node(up)
                    if up_node and up_node.name.lower() in shown:
                        _add(up, hop)
                        nxt.append(up)
            layer = nxt

    slice_ids = {n.node_id for n in slice_nodes}
    frontier: list[tuple[int, int, str, FrontierEntry]] = []
    frontier_omitted = 0
    for nid in sorted(included):
        node = graph.node(nid)
        if node is None or node.kind not in _LINEAGE_KINDS:
            continue
        unexpanded = [u for u in graph.ups(nid)[0] if u not in included]
        if unexpanded:
            labels = [_label(n) for n in (graph.node(u) for u in unexpanded) if n]
            frontier.append(
                (rank[nid], 0, nid, FrontierEntry(_label(node), "upstream", tuple(labels[:_FRONTIER_NODE_CAP])))
            )
            frontier_omitted += max(0, len(labels) - _FRONTIER_NODE_CAP)
        if nid in slice_ids:
            downs = [d for d in graph.downs(nid) if d not in included]
            if downs:
                labels = [_label(n) for n in (graph.node(d) for d in downs) if n]
                frontier.append(
                    (rank[nid], 1, nid, FrontierEntry(_label(node), "downstream", tuple(labels[:_FRONTIER_NODE_CAP])))
                )
                frontier_omitted += max(0, len(labels) - _FRONTIER_NODE_CAP)
    frontier.sort(key=lambda item: (item[0], item[1], item[2]))
    frontier_omitted += sum(len(item[3].unexpanded) for item in frontier[_FRONTIER_ENTRY_CAP:])
    frontier_entries = [item[3] for item in frontier[:_FRONTIER_ENTRY_CAP]]

    unresolved_all: list[UnresolvedEntry] = []
    incomplete_all: list[IncompleteEntry] = []
    for nid in sorted(included, key=lambda i: (rank[i], i)):
        node = graph.node(nid)
        if node is None or node.kind not in {"model", "semantic_view"}:
            continue
        unresolved_all.extend(_unresolved_for(graph, node, include_columns=nid in slice_ids))
        if nid in slice_ids:
            incomplete_all.extend(_incomplete_for(graph, node))
    unresolved_all = list(dict.fromkeys(unresolved_all))

    next_all: list[str] = []
    for item in frontier:
        if item[3].direction != "upstream":
            continue
        for u in graph.ups(item[2])[0]:
            if u not in included and u not in next_all:
                next_all.append(u)
    for entry in unresolved_all:
        for cand in entry.candidates:
            target = cand
            if cand.startswith("col:"):
                col = graph.node(cand)
                target = str(col.metadata.get("parent_model") or "") if col else ""
            if target and target not in included and target not in next_all and graph.node(target):
                next_all.append(target)
    for item in frontier:
        if item[3].direction != "downstream":
            continue
        for d in graph.downs(item[2]):
            d_node = graph.node(d)
            if d not in included and d not in next_all and d_node is not None and d_node.kind in _LINEAGE_KINDS:
                next_all.append(d)

    more = {
        "frontier": frontier_omitted,
        "unresolved": max(0, len(unresolved_all) - _UNRESOLVED_CAP),
        "incomplete": max(0, len(incomplete_all) - _INCOMPLETE_CAP),
        "anchor_fallbacks": max(0, len(fallbacks) - _FALLBACK_CAP),
        "dropped": max(0, len(dropped) - _DROPPED_CAP),
        "next": max(0, len(next_all) - _NEXT_CAP),
    }
    return SliceCoverage(
        frontier=tuple(frontier_entries),
        unresolved=tuple(unresolved_all[:_UNRESOLVED_CAP]),
        incomplete=tuple(incomplete_all[:_INCOMPLETE_CAP]),
        fallbacks=tuple(fallbacks[:_FALLBACK_CAP]),
        dropped=tuple(dropped[:_DROPPED_CAP]),
        next_anchors=tuple(next_all[:_NEXT_CAP]),
        more=tuple(sorted((k, v) for k, v in more.items() if v)),
    )


def detect_anchor_fallback(store: DataGraphStore, anchor: str, node: DataNode) -> AnchorFallback | None:
    """Explain when ``anchor`` resolved to something other than an exact match."""
    raw = anchor.strip()
    if store.get_node(raw) is not None:
        return None
    clean = raw.split(":", 1)[1] if re.match(r"^[a-z_]+:", raw, re.IGNORECASE) else raw
    if clean.lower() in {node.qualified_name.lower(), node.node_id.lower()} or node.node_id.lower().endswith(
        ":" + clean.lower()
    ):
        return None
    reasons: list[str] = []
    leaf = clean.split(".")[-1].lower()
    if "." in clean:
        qualifier = clean.rsplit(".", 1)[0]
        haystack = f"{node.qualified_name} {node.node_id} {node.metadata.get('parent_model', '')}".lower()
        if qualifier.lower().split(".")[-1] not in re.split(r"[^a-z0-9_]+", haystack):
            reasons.append(f"qualifier {qualifier} did not match; matched leaf name {leaf}")
    if node.name.lower() != leaf:
        reasons.append("matched a measure synonym")
    # Resolved by leaf name: say when the pick was one of several same-kind nodes.
    same = [
        str(r["qualified_name"])
        for r in store.rows(
            "SELECT qualified_name FROM nodes WHERE kind = ? AND LOWER(name) = LOWER(?) AND node_id != ? ORDER BY node_id",
            (node.kind, node.name, node.node_id),
        )
    ]
    if same:
        reasons.append(f"{len(same) + 1} {node.kind}s share this name; picked first, also {_short_list(same, 3)}")
    if not reasons:
        return None
    return AnchorFallback(anchor, node.qualified_name, "; ".join(reasons))


def column_anchor_fallback(anchor: str, column: DataNode, model: DataNode) -> AnchorFallback:
    return AnchorFallback(
        anchor,
        model.qualified_name,
        f"{column.kind} anchor {column.qualified_name}: slice shows its whole model (use flow for column lineage)",
    )


# --------------------------------------------------------------------------------------
# Budget fitting
# --------------------------------------------------------------------------------------


def coverage_reserve(max_tokens: int, enabled: bool = True) -> int:
    """Tokens held back from slice selection so a budget-filling slice still reports coverage."""
    if not enabled or max_tokens < COVERAGE_RESERVE_MIN_BUDGET:
        return 0
    return min(COVERAGE_RESERVE_CAP, max_tokens * 8 // 100)


def _inc(more: tuple[tuple[str, int], ...], key: str, n: int = 1) -> tuple[tuple[str, int], ...]:
    counts = dict(more)
    counts[key] = counts.get(key, 0) + n
    return tuple(sorted(counts.items()))


def _trim_step(cov: SliceCoverage) -> SliceCoverage | None:
    """One step smaller, least decision-relevant list first; None when nothing optional is left."""
    if cov.dropped:
        return replace(cov, dropped=cov.dropped[:-1], more=_inc(cov.more, "dropped"))
    if cov.unresolved:
        return replace(cov, unresolved=cov.unresolved[:-1], more=_inc(cov.more, "unresolved"))
    if cov.frontier:
        last = cov.frontier[-1]
        if len(last.unexpanded) > 1:
            frontier = cov.frontier[:-1] + (replace(last, unexpanded=last.unexpanded[:-1]),)
        else:
            frontier = cov.frontier[:-1]
        return replace(cov, frontier=frontier, more=_inc(cov.more, "frontier"))
    if cov.incomplete:
        return replace(cov, incomplete=cov.incomplete[:-1], more=_inc(cov.more, "incomplete"))
    if cov.next_anchors:
        return replace(cov, next_anchors=cov.next_anchors[:-1], more=_inc(cov.more, "next"))
    if cov.fallbacks:
        return replace(cov, fallbacks=cov.fallbacks[:-1], more=_inc(cov.more, "anchor_fallbacks"))
    return None


def fit_coverage(
    cov: SliceCoverage,
    *,
    fmt: str,
    fits: Callable[[dict], bool],
    tokens: Callable[[str], int],
) -> dict | None:
    """Largest trimmed block (<= MAX_COVERAGE_TOKENS on its own) for which ``fits(block)`` holds."""
    if cov.is_empty():
        return None
    current: SliceCoverage | None = cov
    while current is not None:
        block = current.to_dict()
        if tokens(render_coverage(block, fmt)) <= MAX_COVERAGE_TOKENS and fits(block):
            return block
        current = _trim_step(current)
    return None


# --------------------------------------------------------------------------------------
# Rendering
# --------------------------------------------------------------------------------------


def _attr(value: object) -> str:
    return saxutils.quoteattr(_XML_INVALID_RE.sub("", str(value)))


def coverage_xml_lines(block: dict, indent: str = "  ") -> list[str]:
    depth = block.get("depth") or {}
    lines = [
        f'{indent}<coverage upstream_hops="{int(depth.get("upstream_hops", UPSTREAM_HOPS))}" '
        f'downstream_hops="{int(depth.get("downstream_hops", 0))}">'
    ]
    inner = indent + "  "
    for f in depth.get("frontier") or []:
        lines.append(
            f'{inner}<frontier node={_attr(f["node"])} direction={_attr(f["direction"])} '
            f'unexpanded={_attr(", ".join(f["unexpanded"]))} />'
        )
    for u in block.get("unresolved") or []:
        extra = f' candidates={_attr(" ".join(u["candidates"]))}' if u.get("candidates") else ""
        extra += f' reason={_attr(u["reason"])}' if u.get("reason") else ""
        lines.append(
            f'{inner}<unresolved from={_attr(u["from"])} kind={_attr(u["kind"])} name={_attr(u["name"])}{extra} />'
        )
    for i in block.get("incomplete") or []:
        lines.append(f'{inner}<incomplete node={_attr(i["node"])} reason={_attr(i["reason"])} />')
    for f in block.get("anchor_fallbacks") or []:
        lines.append(
            f'{inner}<anchor_fallback anchor={_attr(f["anchor"])} resolved={_attr(f["resolved"])} reason={_attr(f["reason"])} />'
        )
    for d in (block.get("budget") or {}).get("dropped") or []:
        lines.append(f"{inner}<budget_dropped item={_attr(d)} />")
    if block.get("next"):
        lines.append(f'{inner}<next anchors={_attr(" ".join(block["next"]))} />')
    if block.get("more"):
        attrs = " ".join(f'{re.sub(r"[^a-z_]", "", k)}="{int(v)}"' for k, v in sorted(block["more"].items()))
        lines.append(f"{inner}<more {attrs} />")
    lines.append(f"{indent}</coverage>")
    return lines


def coverage_markdown(block: dict) -> str:
    depth = block.get("depth") or {}
    lines = [
        "## Coverage",
        f"- Depth: {int(depth.get('upstream_hops', UPSTREAM_HOPS))} upstream hops, "
        f"{int(depth.get('downstream_hops', 0))} downstream; frontier nodes are not expanded.",
    ]
    for f in depth.get("frontier") or []:
        lines.append(f"- Frontier `{f['node']}` {f['direction']}: " + ", ".join(f"`{n}`" for n in f["unexpanded"]))
    if block.get("unresolved"):
        lines.append("- Unresolved (hints only; not added to the slice):")
        for u in block["unresolved"]:
            hint = ", ".join(f"`{c}`" for c in u.get("candidates") or [])
            reason = f" ({u['reason']})" if u.get("reason") else ""
            lines.append(f"  - `{u['from']}` {u['kind']} `{u['name']}`{reason}" + (f" -> {hint}" if hint else ""))
    for i in block.get("incomplete") or []:
        lines.append(f"- Incomplete `{i['node']}`: {i['reason']}")
    for f in block.get("anchor_fallbacks") or []:
        lines.append(f"- Anchor `{f['anchor']}` resolved to `{f['resolved']}` ({f['reason']})")
    dropped = (block.get("budget") or {}).get("dropped") or []
    if dropped:
        lines.append("- Dropped by --max-tokens: " + "; ".join(dropped))
    if block.get("next"):
        lines.append("- Next anchors: " + ", ".join(f"`{n}`" for n in block["next"]))
    if block.get("more"):
        lines.append("- Not shown: " + ", ".join(f"{k} +{v}" for k, v in sorted(block["more"].items())))
    return "\n".join(lines)


def render_coverage(block: dict, fmt: str) -> str:
    if fmt == "json":
        return json.dumps({"coverage": block}, indent=2)
    if fmt == "markdown":
        return coverage_markdown(block)
    return "\n".join(coverage_xml_lines(block))
