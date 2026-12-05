# Copyright 2026 Chris Cholette
# SPDX-License-Identifier: Apache-2.0

"""Target-seeded lazy slicing for local unindexed workspaces and remote GitHub repos."""

from __future__ import annotations

import json
from pathlib import Path, PurePosixPath
import re
import tempfile
from typing import Any

from .ingestor import DataGraphError, extract_workspace
from .slicer import slice_semantic_context
from .source_provider import SourceProvider, build_source_provider
from .store import DataGraphStore

_DBT_REF_RE = re.compile(r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}", re.IGNORECASE)
_DBT_SOURCE_RE = re.compile(r"\{\{\s*source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}", re.IGNORECASE)


def _strip_prefix(anchor: str) -> str:
    clean = anchor.strip()
    for prefix in (
        "metric:",
        "measure:",
        "dim:",
        "dimension:",
        "view:",
        "semantic_view:",
        "table:",
        "model:",
        "source:",
        "col:",
        "column:",
    ):
        if clean.lower().startswith(prefix):
            return clean[len(prefix) :]
    return clean


def _find_seed_paths(
    targets: list[str],
    all_files: list[str],
    provider: SourceProvider,
) -> tuple[list[str], list[str]]:
    """Resolve target anchors to repository-relative file paths and normalized slice anchors."""
    file_set = set(all_files)
    by_stem: dict[str, list[str]] = {}
    for rel in all_files:
        stem = PurePosixPath(rel).stem.lower()
        by_stem.setdefault(stem, []).append(rel)

    seed_paths: list[str] = []
    slice_anchors: list[str] = []
    for raw_t in targets:
        t = _strip_prefix(raw_t)
        if ":" in t and (t.split(":", 1)[0] in file_set or "/" in t.split(":", 1)[0]):
            fpath, sym = t.split(":", 1)
            if fpath in file_set and fpath not in seed_paths:
                seed_paths.append(fpath)
            slice_anchors.append(sym or PurePosixPath(fpath).stem)
            continue
        if t in file_set:
            if t not in seed_paths:
                seed_paths.append(t)
            slice_anchors.append(PurePosixPath(t).stem)
            continue
        leaf = t.split(".")[-1].lower()
        matches = by_stem.get(leaf, [])
        if matches:
            for m in matches[:4]:
                if m not in seed_paths:
                    seed_paths.append(m)
            slice_anchors.append(raw_t)
        else:
            hits = provider.grep(t.split(".")[-1], limit=6)
            for h in hits:
                if h not in seed_paths:
                    seed_paths.append(h)
            slice_anchors.append(raw_t)
    return seed_paths, slice_anchors


def lazy_slice_data_graph(
    targets: list[str],
    *,
    root: str | Path | None = None,
    repo: str | None = None,
    ref: str | None = None,
    source_mode: str = "auto",
    cache_dir: str | Path | None = None,
    no_cache: bool = False,
    refresh_cache: bool = False,
    max_files: int = 40,
    max_hops: int = 2,
    no_callers: bool = False,
    max_tokens: int = 800,
    fmt: str = "xml",
    include_dimensions: bool = False,
    strict_anchors: bool = False,
    outline: bool = False,
    dialect: str = "auto",
    no_coverage: bool = False,
) -> dict[str, Any]:
    """Slice bounded semantic/SQL context directly from --root or --repo without upfront full-repo sync."""
    if not targets:
        raise DataGraphError("lazy slice requires at least one target anchor")

    provider = build_source_provider(
        root=root,
        repo=repo,
        ref=ref,
        source_mode=source_mode,
        cache_dir=cache_dir,
        no_cache=no_cache,
        refresh_cache=refresh_cache,
    )
    all_files = provider.list_files()
    by_stem: dict[str, list[str]] = {}
    for rel in all_files:
        by_stem.setdefault(PurePosixPath(rel).stem.lower(), []).append(rel)

    seed_paths, slice_anchors = _find_seed_paths(targets, all_files, provider)
    if not seed_paths:
        raise DataGraphError(f"could not locate any matching files for targets: {', '.join(targets)}")

    fetched_blobs: dict[str, bytes] = {}
    frontier = list(dict.fromkeys(seed_paths))[:max_files]
    hops = 0
    while frontier and len(fetched_blobs) < max_files:
        to_fetch = [p for p in frontier if p not in fetched_blobs][: max(0, max_files - len(fetched_blobs))]
        if not to_fetch:
            break
        batch = provider.read_files_batch(to_fetch)
        fetched_blobs.update(batch)
        if hops >= max_hops:
            break
        hops += 1
        next_frontier: list[str] = []
        for rel, raw in batch.items():
            text = raw.decode("utf-8", errors="replace")
            for m in _DBT_REF_RE.finditer(text):
                ref_name = m.group(1).strip().lower()
                for cand in by_stem.get(ref_name, []):
                    if cand not in fetched_blobs and cand not in next_frontier:
                        next_frontier.append(cand)
            # Fetch cross-directory sources YAML when {{ source(pkg, tbl) }} is referenced
            source_pkgs = {m.group(1).strip().lower() for m in _DBT_SOURCE_RE.finditer(text)}
            if source_pkgs:
                for cand in all_files:
                    if not cand.endswith((".yml", ".yaml")):
                        continue
                    cl = cand.lower()
                    stem_l = PurePosixPath(cand).stem.lower()
                    if "source" in cl or stem_l in source_pkgs:
                        if cand not in fetched_blobs and cand not in next_frontier:
                            next_frontier.append(cand)
            # Include sibling schema/sources YAML in the same directory when within budget
            parent_dir = str(PurePosixPath(rel).parent)
            for cand in all_files:
                if cand.endswith((".yml", ".yaml")) and str(PurePosixPath(cand).parent) == parent_dir:
                    if cand not in fetched_blobs and cand not in next_frontier:
                        next_frontier.append(cand)
        frontier = next_frontier

    caller_discovery = "skipped" if no_callers else "grep"
    if not no_callers and len(fetched_blobs) < max_files:
        caller_hits: list[str] = []
        for sp in seed_paths:
            stem = PurePosixPath(sp).stem
            for h in provider.grep(stem, limit=8):
                if h not in fetched_blobs and h not in caller_hits:
                    caller_hits.append(h)
        if caller_hits:
            fetched_blobs.update(
                provider.read_files_batch(caller_hits[: max(0, max_files - len(fetched_blobs))])
            )

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_db = Path(tmpdir) / "lazy.sqlite"
        with DataGraphStore(tmp_db, read_only=False) as store:
            root_path = Path(root).resolve() if root else Path(tmpdir)
            extraction = extract_workspace(root_path, file_blobs=fetched_blobs, dialect=dialect)
            with store.db:
                store.db.executemany(
                    "INSERT INTO meta(key, value) VALUES (?, ?)",
                    [
                        ("workspace_root", str(root_path)),
                        ("project_name", extraction.project_name),
                        ("revision", provider.resolve_ref()),
                        ("extraction_version", "5"),
                    ],
                )
                store.db.executemany(
                    "INSERT INTO verified_queries(query_id, view_id, metric_name, question, sql_query) VALUES (?, ?, ?, ?, ?)",
                    [
                        (vq.query_id, vq.view_id, vq.metric_name, vq.question, vq.sql_query)
                        for vq in extraction.verified_queries
                    ],
                )
                store.db.executemany(
                    "INSERT INTO diagnostics(code, file_path, node_id, message) VALUES (?, ?, ?, ?)",
                    [
                        (d.code, d.file_path, d.node_id, d.message)
                        for d in extraction.diagnostics
                    ],
                )
                store.db.executemany(
                    "INSERT INTO files(path, sha256, kind, loc) VALUES (?, ?, ?, ?)",
                    [(r, s, k, l) for r, (s, k, l) in sorted(extraction.files.items())],
                )
                store.db.executemany(
                    """
                    INSERT INTO nodes(
                        node_id, kind, name, qualified_name, domain, layer, file_path,
                        grain, primary_key, formula, critical_invariant, data_type,
                        pii_tag, unmasked_pii, sql_text, filters_json, joins_json, metadata_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            n.node_id, n.kind, n.name, n.qualified_name, n.domain, n.layer,
                            n.file_path, n.grain, n.primary_key, n.formula, n.critical_invariant,
                            n.data_type, n.pii_tag, 1 if n.unmasked_pii else 0, n.sql_text,
                            json.dumps(list(n.filters)), json.dumps(list(n.joins)),
                            json.dumps(n.metadata, sort_keys=True),
                        )
                        for n in extraction.nodes.values()
                    ],
                )
                store.db.executemany(
                    """
                    INSERT INTO edges(
                        source_id, target_id, kind, expression, join_type, join_condition, predicate, line
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (e.source_id, e.target_id, e.kind, e.expression, e.join_type, e.join_condition, e.predicate, e.line)
                        for e in extraction.edges
                    ],
                )
            cov = provider.coverage_metadata()
            cov.update(
                {
                    "mode": "lazy_target_seeded",
                    "caller_discovery": caller_discovery,
                    "explored_files": len(fetched_blobs),
                    "max_files": max_files,
                    "max_hops": max_hops,
                }
            )
            # Provider/exploration keys sit beside the slice coverage block (disjoint key sets)
            # and are budgeted with it, so JSON output stays within max_tokens.
            res = slice_semantic_context(
                store,
                slice_anchors,
                max_tokens=max_tokens,
                fmt=fmt,
                include_dimensions=include_dimensions,
                strict_anchors=strict_anchors,
                outline=outline,
                check_freshness=False,
                no_coverage=no_coverage,
                coverage_extra=cov,
            )

    return res
