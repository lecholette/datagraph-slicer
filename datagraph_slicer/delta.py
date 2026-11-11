# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""Static base-vs-head DataGraph delta engine: metric drift, grain changes, dropped filters, PII exposure, cycles, and layer violations."""

from __future__ import annotations

import json
from typing import Any

from .ingestor import normalize_sql_expr_alias_independent
from .store import DataGraphStore


def _tarjan_cycles(graph: dict[str, set[str]]) -> list[list[str]]:
    index: dict[str, int] = {}
    low: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    cycles: list[list[str]] = []

    for root in sorted(graph):
        if root in index:
            continue
        index[root] = low[root] = len(index)
        stack.append(root)
        on_stack.add(root)
        work: list[tuple[str, Any]] = [(root, iter(sorted(graph.get(root, ()))))]
        while work:
            node, children = work[-1]
            child = next(children, None)
            if child is not None:
                if child not in index:
                    index[child] = low[child] = len(index)
                    stack.append(child)
                    on_stack.add(child)
                    work.append((child, iter(sorted(graph.get(child, ())))))
                elif child in on_stack:
                    low[node] = min(low[node], index[child])
                continue
            work.pop()
            if work:
                parent = work[-1][0]
                low[parent] = min(low[parent], low[node])
            if low[node] == index[node]:
                comp: list[str] = []
                while True:
                    member = stack.pop()
                    on_stack.remove(member)
                    comp.append(member)
                    if member == node:
                        break
                if len(comp) > 1 or node in graph.get(node, ()):
                    cycles.append(sorted(comp))
    return sorted(cycles)


def _model_dependency_graph(store: DataGraphStore) -> dict[str, set[str]]:
    graph: dict[str, set[str]] = {
        str(r["node_id"]): set()
        for r in store.rows("SELECT node_id FROM nodes WHERE kind IN ('model', 'semantic_view')")
    }
    for e in store.rows("SELECT source_id, target_id FROM edges WHERE kind = 'DEPENDS_ON'"):
        src, tgt = str(e["source_id"]), str(e["target_id"])
        if src in graph and tgt in graph:
            graph[tgt].add(src)
    return graph


def _upstream_column_signature(store: DataGraphStore, nodes: dict[str, Any], measure_id: str) -> dict[str, str]:
    """Return a mapping of upstream column node_id -> normalized formula reachable from measure_id."""
    adj: dict[str, set[str]] = {}
    for e in store.rows(
        "SELECT source_id, target_id FROM edges WHERE kind IN ('AGGREGATES_COLUMN', 'PROJECTS_COLUMN')"
    ):
        src, tgt = str(e["source_id"]), str(e["target_id"])
        adj.setdefault(tgt, set()).add(src)

    sig: dict[str, str] = {}
    queue = list(adj.get(measure_id, set()))
    visited: set[str] = set()
    while queue:
        cid = queue.pop(0)
        if cid in visited:
            continue
        visited.add(cid)
        cnode = nodes.get(cid)
        if cnode is not None and cnode.kind == "column":
            sig[cid] = normalize_sql_expr_alias_independent(cnode.formula or cnode.name)
        for up_cid in sorted(adj.get(cid, set())):
            if up_cid not in visited:
                queue.append(up_cid)
    return sig


def _classify_formula_drift(
    base_formula: str,
    head_formula: str,
    *,
    base_alias_map: dict[str, str] | None = None,
    head_alias_map: dict[str, str] | None = None,
) -> tuple[str, str]:
    """Return (sub_kind, severity) for a metric formula change."""
    b_norm = normalize_sql_expr_alias_independent(base_formula, alias_map=base_alias_map)
    h_norm = normalize_sql_expr_alias_independent(head_formula, alias_map=head_alias_map)
    b_unqual = normalize_sql_expr_alias_independent(base_formula)
    h_unqual = normalize_sql_expr_alias_independent(head_formula)
    if b_unqual == h_unqual and b_norm != h_norm:
        return "source_table_changed", "breaking"
    if ("nullif" in b_norm.lower() or "div0" in b_norm.lower()) and (
        "nullif" not in h_norm.lower() and "div0" not in h_norm.lower()
    ):
        return "null_guard_removed", "breaking"
    if "/" in b_norm and "/" in h_norm:
        b_num, b_den = [p.strip() for p in b_norm.split("/", 1)]
        h_num, h_den = [p.strip() for p in h_norm.split("/", 1)]
        if b_den != h_den and b_num == h_num:
            return "denominator_changed", "breaking"
        if b_num != h_num and b_den == h_den:
            return "numerator_changed", "review"
        return "ratio_formula_changed", "breaking"
    return "formula_changed", "review"


def compute_data_delta(
    base_store: DataGraphStore,
    head_store: DataGraphStore,
    *,
    forbid_layer_rules: tuple[tuple[str, str], ...] = (("staging", "marts"),),
    fmt: str = "markdown",
) -> dict[str, Any]:
    """Compare base and head DataGraph snapshots and detect breaking schema/semantic changes."""
    with base_store.read_snapshot(), head_store.read_snapshot():
        base_nodes = {
            str(r["node_id"]): base_store._row_to_node(r)
            for r in base_store.rows("SELECT * FROM nodes")
        }
        head_nodes = {
            str(r["node_id"]): head_store._row_to_node(r)
            for r in head_store.rows("SELECT * FROM nodes")
        }

        metric_drift: list[dict[str, Any]] = []
        grain_changes: list[dict[str, Any]] = []
        dropped_filters: list[dict[str, Any]] = []
        pii_exposures: list[dict[str, Any]] = []

        # 1. Metric formula & denominator drift (alias-independent)
        for nid, b_node in sorted(base_nodes.items()):
            if b_node.kind != "measure":
                continue
            h_node = head_nodes.get(nid)
            if h_node is None:
                metric_drift.append(
                    {
                        "kind": "measure_removed",
                        "severity": "breaking",
                        "metric": b_node.qualified_name,
                        "base_formula": b_node.formula,
                        "head_formula": None,
                        "file": b_node.file_path,
                    }
                )
                continue
            b_alias_map = b_node.metadata.get("alias_map")
            h_alias_map = h_node.metadata.get("alias_map")
            b_norm = normalize_sql_expr_alias_independent(b_node.formula, alias_map=b_alias_map)
            h_norm = normalize_sql_expr_alias_independent(h_node.formula, alias_map=h_alias_map)
            if b_norm != h_norm:
                sub_kind, sev = _classify_formula_drift(
                    b_node.formula,
                    h_node.formula,
                    base_alias_map=b_alias_map,
                    head_alias_map=h_alias_map,
                )
                metric_drift.append(
                    {
                        "kind": sub_kind,
                        "severity": sev,
                        "metric": h_node.qualified_name,
                        "base_formula": " ".join(b_node.formula.split()),
                        "head_formula": " ".join(h_node.formula.split()),
                        "file": h_node.file_path,
                    }
                )
            else:
                b_up_sig = _upstream_column_signature(base_store, base_nodes, nid)
                h_up_sig = _upstream_column_signature(head_store, head_nodes, nid)
                changed_up_cols = [
                    cid for cid in sorted(set(b_up_sig) & set(h_up_sig)) if b_up_sig[cid] != h_up_sig[cid]
                ]
                if changed_up_cols:
                    cid0 = changed_up_cols[0]
                    metric_drift.append(
                        {
                            "kind": "upstream_formula_changed",
                            "severity": "breaking",
                            "metric": h_node.qualified_name,
                            "upstream_column": cid0,
                            "base_formula": b_up_sig[cid0],
                            "head_formula": h_up_sig[cid0],
                            "file": h_node.file_path,
                        }
                    )
                elif set(b_up_sig) != set(h_up_sig):
                    metric_drift.append(
                        {
                            "kind": "lineage_source_changed",
                            "severity": "breaking",
                            "metric": h_node.qualified_name,
                            "base_formula": ", ".join(sorted(b_up_sig)),
                            "head_formula": ", ".join(sorted(h_up_sig)),
                            "file": h_node.file_path,
                        }
                    )
                elif b_node.critical_invariant != h_node.critical_invariant:
                    metric_drift.append(
                        {
                            "kind": "invariant_changed",
                            "severity": "review",
                            "metric": h_node.qualified_name,
                            "base_invariant": b_node.critical_invariant,
                            "head_invariant": h_node.critical_invariant,
                            "file": h_node.file_path,
                        }
                    )

        # 2. Grain changes & dropped filters (alias-independent conjunct comparison)
        for nid, b_node in sorted(base_nodes.items()):
            h_node = head_nodes.get(nid)
            if h_node is None:
                continue
            if b_node.kind in {"model", "semantic_view", "measure"} and b_node.grain != h_node.grain:
                if b_node.grain or h_node.grain:
                    grain_changes.append(
                        {
                            "kind": "grain_key_changed",
                            "severity": "breaking",
                            "node": h_node.qualified_name,
                            "base_grain": b_node.grain,
                            "head_grain": h_node.grain,
                            "file": h_node.file_path,
                        }
                    )
            if b_node.kind in {"model", "cte"}:
                b_preds = {normalize_sql_expr_alias_independent(p): p for p in b_node.filters}
                h_preds = {normalize_sql_expr_alias_independent(p): p for p in h_node.filters}
                for dropped_norm in sorted(set(b_preds) - set(h_preds)):
                    raw_dropped = b_preds[dropped_norm]
                    if b_node.kind == "model" and any(
                        normalize_sql_expr_alias_independent(df["predicate"]) == dropped_norm
                        and df["file"] == b_node.file_path
                        for df in dropped_filters
                    ):
                        continue
                    dropped_filters.append(
                        {
                            "kind": "filter_dropped",
                            "severity": "breaking",
                            "scope": h_node.qualified_name,
                            "predicate": raw_dropped,
                            "file": h_node.file_path,
                        }
                    )

        # 3. Unmasked PII column exposures in head (including downstream taint propagation)
        for nid, h_node in sorted(head_nodes.items()):
            if h_node.kind != "column" or not h_node.unmasked_pii:
                continue
            b_node = base_nodes.get(nid)
            if b_node is None or not b_node.unmasked_pii:
                pii_exposures.append(
                    {
                        "kind": "new_unmasked_pii" if b_node is None else "mask_removed",
                        "severity": "breaking",
                        "column": h_node.qualified_name,
                        "pii_type": h_node.pii_tag,
                        "expression": h_node.formula,
                        "file": h_node.file_path,
                    }
                )

        # 4. Circular ref() cycles in head minus base
        base_cycles = {tuple(c) for c in _tarjan_cycles(_model_dependency_graph(base_store))}
        head_cycles = {tuple(c) for c in _tarjan_cycles(_model_dependency_graph(head_store))}
        new_cycles = [list(c) for c in sorted(head_cycles - base_cycles)]

        # 5. Layer boundary violations in head
        boundary_violations: list[dict[str, str]] = []
        for e in head_store.rows("SELECT source_id, target_id FROM edges WHERE kind = 'DEPENDS_ON'"):
            producer = head_nodes.get(str(e["source_id"]))
            consumer = head_nodes.get(str(e["target_id"]))
            if not producer or not consumer:
                continue
            for forbidden_consumer_layer, forbidden_producer_layer in forbid_layer_rules:
                if (
                    consumer.layer == forbidden_consumer_layer
                    and producer.layer == forbidden_producer_layer
                ):
                    boundary_violations.append(
                        {
                            "severity": "breaking",
                            "consumer": consumer.qualified_name,
                            "consumer_layer": consumer.layer,
                            "producer": producer.qualified_name,
                            "producer_layer": producer.layer,
                        }
                    )

        severities = [
            *(item["severity"] for item in metric_drift),
            *(item["severity"] for item in grain_changes),
            *(item["severity"] for item in dropped_filters),
            *(item["severity"] for item in pii_exposures),
            *(["breaking"] if new_cycles or boundary_violations else []),
        ]
        max_severity = (
            "breaking"
            if "breaking" in severities
            else "review"
            if "review" in severities
            else "none"
        )

        payload: dict[str, Any] = {
            "schema": "datagraph-delta-v1",
            "max_severity": max_severity,
            "totals": {
                "metric_drift": len(metric_drift),
                "grain_changes": len(grain_changes),
                "dropped_filters": len(dropped_filters),
                "pii_exposures": len(pii_exposures),
                "new_cycles": len(new_cycles),
                "boundary_violations": len(boundary_violations),
            },
            "metric_drift": metric_drift,
            "grain_changes": grain_changes,
            "dropped_filters": dropped_filters,
            "pii_exposures": pii_exposures,
            "new_cycles": new_cycles,
            "boundary_violations": boundary_violations,
        }
        payload["rendered"] = render_delta_output(payload, fmt=fmt)
        return payload


def render_delta_output(payload: dict[str, Any], *, fmt: str = "markdown") -> str:
    if fmt == "json":
        clean = {k: v for k, v in payload.items() if k != "rendered"}
        return json.dumps(clean, indent=2)

    t = payload["totals"]
    lines = [
        f"# DataGraph Delta Audit (Max Severity: `{payload['max_severity'].upper()}`)",
        "",
        f"- **Metric Formula / Denominator Drift**: {t['metric_drift']}",
        f"- **Grain Changes**: {t['grain_changes']}",
        f"- **Dropped Filter Predicates**: {t['dropped_filters']}",
        f"- **Unmasked PII Exposures**: {t['pii_exposures']}",
        f"- **New Circular dbt Refs**: {t['new_cycles']}",
        f"- **Layer Boundary Violations**: {t['boundary_violations']}",
    ]

    if payload["metric_drift"]:
        lines.append("\n## Metric Formula & Denominator Drift")
        for item in payload["metric_drift"]:
            lines.append(
                f"- **[{item['severity'].upper()}] `{item['metric']}`** (`{item['kind']}` in `{item['file']}`):\n"
                f"  - Base: `{item.get('base_formula') or item.get('base_invariant')}`\n"
                f"  - Head: `{item.get('head_formula') or item.get('head_invariant')}`"
            )

    if payload["grain_changes"]:
        lines.append("\n## Grain Changes")
        for item in payload["grain_changes"]:
            lines.append(
                f"- **[{item['severity'].upper()}] `{item['node']}`** (`{item['file']}`): "
                f"`{item['base_grain']}` → `{item['head_grain']}`"
            )

    if payload["dropped_filters"]:
        lines.append("\n## Dropped Filter Predicates")
        for item in payload["dropped_filters"]:
            lines.append(
                f"- **[{item['severity'].upper()}] `{item['scope']}`** (`{item['file']}`): "
                f"dropped `WHERE {item['predicate']}`"
            )

    if payload["pii_exposures"]:
        lines.append("\n## Unmasked PII Exposures")
        for item in payload["pii_exposures"]:
            lines.append(
                f"- **[{item['severity'].upper()}] `{item['column']}`** (`{item['pii_type']}` in `{item['file']}`): "
                f"unmasked expression `{item['expression']}`"
            )

    if payload["new_cycles"]:
        lines.append("\n## New Circular dbt `ref()` Cycles")
        for cyc in payload["new_cycles"]:
            lines.append(f"- Cycle: `{' -> '.join(cyc)}`")

    if payload["boundary_violations"]:
        lines.append("\n## Layer Boundary Violations")
        for bv in payload["boundary_violations"]:
            lines.append(
                f"- `{bv['consumer']}` (`{bv['consumer_layer']}`) illegally references `{bv['producer']}` (`{bv['producer_layer']}`)"
            )

    return "\n".join(lines)
