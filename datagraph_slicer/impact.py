# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""Transitive upstream and downstream blast-radius analyzer across dbt models, Semantic Views, Cortex Agents, and BI liveboards."""

from __future__ import annotations

import json
from typing import Any

from .ingestor import DataNode
from .store import DataGraphStore


def compute_impact(
    store: DataGraphStore,
    target: str,
    *,
    max_depth: int = 5,
    max_nodes: int = 200,
    fmt: str = "markdown",
    check_freshness: bool = False,
) -> dict[str, Any]:
    """Compute upstream dependencies and downstream blast radius for a table, view, or metric."""
    with store.read_snapshot(check_freshness=check_freshness):
        root_node = store.resolve_anchor(
            target, preferred_kinds=("model", "semantic_view", "source", "measure")
        )

        # 1. Upstream dependencies (1-hop and transitive)
        upstream_staging: list[DataNode] = []
        upstream_sources: list[DataNode] = []
        seen_up: set[str] = {root_node.node_id}
        up_queue: list[tuple[str, int]] = [(root_node.node_id, 0)]
        while up_queue:
            curr_id, depth = up_queue.pop(0)
            if depth >= max_depth:
                continue
            rows = store.rows(
                "SELECT source_id FROM edges WHERE target_id = ? AND kind IN ('DEPENDS_ON', 'EXPOSES', 'DEFINES_MEASURE')",
                (curr_id,),
            )
            for r in rows:
                sid = str(r["source_id"])
                if sid in seen_up:
                    continue
                seen_up.add(sid)
                n = store.get_node(sid)
                if n is None:
                    continue
                if n.kind == "model" and (n.layer == "staging" or n.name.startswith("stg_")):
                    upstream_staging.append(n)
                elif n.kind == "source":
                    upstream_sources.append(n)
                if len(seen_up) < max_nodes:
                    up_queue.append((sid, depth + 1))

        # 2. Downstream dependents (transitive across DEPENDS_ON and EXPOSES)
        downstream_models: list[DataNode] = []
        downstream_views: list[DataNode] = []
        downstream_agents: list[DataNode] = []
        downstream_liveboards: list[DataNode] = []

        seen_down: set[str] = {root_node.node_id}
        down_queue: list[tuple[str, int]] = [(root_node.node_id, 0)]
        while down_queue:
            curr_id, depth = down_queue.pop(0)
            if depth >= max_depth:
                continue
            rows = store.rows(
                "SELECT target_id FROM edges WHERE source_id = ? AND kind IN ('DEPENDS_ON', 'EXPOSES', 'DEFINES_MEASURE')",
                (curr_id,),
            )
            for r in rows:
                tid = str(r["target_id"])
                if tid in seen_down:
                    continue
                seen_down.add(tid)
                n = store.get_node(tid)
                if n is None:
                    continue
                if n.kind == "model":
                    downstream_models.append(n)
                elif n.kind == "semantic_view":
                    downstream_views.append(n)
                elif n.kind == "exposure":
                    exp_type = str(n.metadata.get("exposure_type", "")).lower()
                    if "agent" in exp_type or "cortex" in exp_type:
                        downstream_agents.append(n)
                    else:
                        downstream_liveboards.append(n)
                if len(seen_down) < max_nodes:
                    down_queue.append((tid, depth + 1))

        upstream_staging.sort(key=lambda x: x.name)
        downstream_models.sort(key=lambda x: x.name)
        downstream_views.sort(key=lambda x: x.name)
        downstream_agents.sort(key=lambda x: x.name)
        downstream_liveboards.sort(key=lambda x: x.name)

        payload: dict[str, Any] = {
            "target": root_node.qualified_name,
            "node_id": root_node.node_id,
            "kind": root_node.kind,
            "grain": root_node.grain,
            "summary": {
                "upstream_staging_models": len(upstream_staging),
                "downstream_dbt_models": len(downstream_models),
                "downstream_semantic_views": len(downstream_views),
                "downstream_cortex_agents": len(downstream_agents),
                "downstream_liveboards": len(downstream_liveboards),
            },
            "upstream_staging_models": [n.name for n in upstream_staging],
            "upstream_sources": [n.qualified_name for n in upstream_sources],
            "downstream_dbt_models": [n.name for n in downstream_models],
            "downstream_semantic_views": [n.name for n in downstream_views],
            "downstream_cortex_agents": [n.name for n in downstream_agents],
            "downstream_liveboards": [n.name for n in downstream_liveboards],
        }
        payload["rendered"] = render_impact_output(payload, fmt=fmt)
        return payload


def render_impact_output(payload: dict[str, Any], *, fmt: str = "markdown") -> str:
    if fmt == "json":
        clean = {k: v for k, v in payload.items() if k != "rendered"}
        return json.dumps(clean, indent=2)

    s = payload["summary"]
    st_names = ", ".join(payload["upstream_staging_models"])
    sv_names = ", ".join(payload["downstream_semantic_views"])
    ag_names = ", ".join(payload["downstream_cortex_agents"])
    lines = [
        f"# Blast Radius & Impact Report: `{payload['target']}`",
        "",
        f"- **{s['upstream_staging_models']} upstream dbt staging models** ({st_names})",
        f"- **{s['downstream_semantic_views']} downstream semantic views** ({sv_names})",
        f"- **{s['downstream_cortex_agents']} Cortex Agent** ({ag_names})",
        f"- **{s['downstream_liveboards']} ThoughtSpot/Streamlit liveboards**",
    ]
    if payload["downstream_dbt_models"]:
        lines.append(
            f"- **{s['downstream_dbt_models']} downstream dbt marts** ({', '.join(payload['downstream_dbt_models'])})"
        )
    if payload["downstream_liveboards"]:
        lines.append("\n## Downstream Liveboards")
        for lb in payload["downstream_liveboards"]:
            lines.append(f"- `{lb}`")
    return "\n".join(lines)
