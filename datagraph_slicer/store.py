# Copyright 2026 Chris Cholette
# SPDX-License-Identifier: Apache-2.0

"""SQLite storage, incremental SHA-256 sync, snapshot freshness checking, git revision indexing, and anchor resolution for datagraph-slicer."""

from __future__ import annotations

import contextlib
import difflib
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
from time import monotonic
from typing import Any

from .ingestor import (
    AmbiguousAnchorError,
    AnchorNotFoundError,
    DataGraphError,
    DataNode,
    StaleSnapshotError,
    extract_workspace,
)

# Increment whenever extraction semantics change so unchanged source files are reindexed.
EXTRACTION_VERSION = "8"


def _git_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(
        GIT_NO_REPLACE_OBJECTS="1",
        GIT_CONFIG_NOSYSTEM="1",
        GIT_CONFIG_GLOBAL=os.devnull,
    )
    return env


def _normalize_scopes(scope: list[str] | tuple[str, ...] | None) -> tuple[str, ...]:
    if not scope:
        return ()
    cleaned = [s.strip().strip("/").replace("\\", "/") for s in scope if s and s.strip()]
    return tuple(sorted(dict.fromkeys(cleaned)))


def _matches_scope(rel: str, scopes: tuple[str, ...]) -> bool:
    if not scopes:
        return True
    return any(rel == s or rel.startswith(f"{s}/") for s in scopes)


def _read_git_revision_blobs(
    root: Path,
    revision: str,
    *,
    scope: tuple[str, ...] = (),
) -> dict[str, bytes]:
    try:
        proc = subprocess.run(
            ["git", "-C", str(root), "ls-tree", "-r", "-z", revision],
            capture_output=True,
            check=True,
            env=_git_env(),
        )
    except subprocess.CalledProcessError as exc:
        raise DataGraphError(
            f"invalid git revision '{revision}': {exc.stderr.decode('utf-8', 'replace').strip()}"
        ) from exc

    blobs: dict[str, bytes] = {}
    for entry in proc.stdout.split(b"\x00"):
        if not entry:
            continue
        meta_part, _, rel_bytes = entry.partition(b"\t")
        rel = rel_bytes.decode("utf-8", errors="replace")
        if not _is_indexed_relpath(rel) or not _matches_scope(rel, scope):
            continue
        parts = meta_part.decode("ascii", errors="ignore").split()
        if len(parts) < 3 or parts[1] != "blob":
            continue
        blob_sha = parts[2]
        cat_proc = subprocess.run(
            ["git", "-C", str(root), "cat-file", "blob", blob_sha],
            capture_output=True,
            check=True,
            env=_git_env(),
        )
        blobs[rel] = cat_proc.stdout
    return blobs


_SKIP_DIRS = frozenset({".venv", "venv", "__pycache__", "node_modules", "dbt_packages", ".git", "build", "dist"})


def _is_indexed_relpath(rel: str) -> bool:
    return rel.endswith((".sql", ".ddl", ".yml", ".yaml", "manifest.json")) or rel.lower().endswith("ddl.csv")


def _scan_workspace_blobs(
    root: Path,
    *,
    scope: tuple[str, ...] = (),
) -> dict[str, bytes]:
    file_blobs: dict[str, bytes] = {}
    root_resolved = root.resolve()
    for dirpath, dirnames, filenames in os.walk(root_resolved, followlinks=False):
        dirnames[:] = sorted(
            d for d in dirnames if not d.startswith(".") and d not in _SKIP_DIRS
        )
        dir_rel = Path(dirpath).relative_to(root_resolved)
        for fname in sorted(filenames):
            if fname.startswith("."):
                continue
            rel = (dir_rel / fname).as_posix() if dir_rel != Path(".") else fname
            if _is_indexed_relpath(rel) and _matches_scope(rel, scope):
                fpath = Path(dirpath) / fname
                if fpath.is_symlink():
                    continue
                try:
                    if not fpath.resolve().is_relative_to(root_resolved):
                        continue
                except OSError:
                    continue
                file_blobs[rel] = fpath.read_bytes()
    return file_blobs


class DataGraphStore:
    """Transactional SQLite store for DataGraph nodes, edges, diagnostics, and verified queries."""

    def __init__(self, db_path: str | Path, read_only: bool = False):
        self.db_path = Path(db_path)
        self.read_only = read_only
        self._snapshot_conns: list[sqlite3.Connection] = []
        if read_only:
            if not self.db_path.is_file():
                raise DataGraphError(f"database does not exist: {self.db_path}")
            uri = f"file:{self.db_path.resolve()}?mode=ro"
            self.db = sqlite3.connect(uri, uri=True)
        else:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            self.db = sqlite3.connect(str(self.db_path))
        self.db.row_factory = sqlite3.Row
        if not read_only:
            self._init_schema()

    def close(self) -> None:
        while self._snapshot_conns:
            conn = self._snapshot_conns.pop()
            with contextlib.suppress(Exception):
                conn.close()
        self.db.close()

    def __enter__(self) -> "DataGraphStore":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def _init_schema(self) -> None:
        self.db.execute("PRAGMA journal_mode=WAL")
        with self.db:
            self.db.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS files (
                    path TEXT PRIMARY KEY,
                    sha256 TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    loc INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS nodes (
                    node_id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    name TEXT NOT NULL,
                    qualified_name TEXT NOT NULL,
                    domain TEXT NOT NULL DEFAULT '',
                    layer TEXT NOT NULL DEFAULT '',
                    file_path TEXT NOT NULL DEFAULT '',
                    grain TEXT NOT NULL DEFAULT '',
                    primary_key TEXT NOT NULL DEFAULT '',
                    formula TEXT NOT NULL DEFAULT '',
                    critical_invariant TEXT NOT NULL DEFAULT '',
                    data_type TEXT NOT NULL DEFAULT '',
                    pii_tag TEXT NOT NULL DEFAULT '',
                    unmasked_pii INTEGER NOT NULL DEFAULT 0,
                    sql_text TEXT NOT NULL DEFAULT '',
                    filters_json TEXT NOT NULL DEFAULT '[]',
                    joins_json TEXT NOT NULL DEFAULT '[]',
                    metadata_json TEXT NOT NULL DEFAULT '{}'
                );
                CREATE INDEX IF NOT EXISTS idx_nodes_kind ON nodes(kind);
                CREATE INDEX IF NOT EXISTS idx_nodes_name ON nodes(LOWER(name));
                CREATE INDEX IF NOT EXISTS idx_nodes_qual ON nodes(LOWER(qualified_name));

                CREATE TABLE IF NOT EXISTS edges (
                    source_id TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    expression TEXT NOT NULL DEFAULT '',
                    join_type TEXT NOT NULL DEFAULT '',
                    join_condition TEXT NOT NULL DEFAULT '',
                    predicate TEXT NOT NULL DEFAULT '',
                    line INTEGER NOT NULL DEFAULT 1
                );
                CREATE INDEX IF NOT EXISTS idx_edges_src ON edges(source_id, kind);
                CREATE INDEX IF NOT EXISTS idx_edges_tgt ON edges(target_id, kind);

                CREATE TABLE IF NOT EXISTS verified_queries (
                    query_id TEXT PRIMARY KEY,
                    view_id TEXT NOT NULL,
                    metric_name TEXT NOT NULL DEFAULT '',
                    question TEXT NOT NULL,
                    sql_query TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_vqr_view ON verified_queries(view_id);
                CREATE INDEX IF NOT EXISTS idx_vqr_metric ON verified_queries(LOWER(metric_name));

                CREATE TABLE IF NOT EXISTS diagnostics (
                    code TEXT NOT NULL,
                    file_path TEXT NOT NULL,
                    node_id TEXT NOT NULL,
                    message TEXT NOT NULL,
                    line INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE IF NOT EXISTS file_cache (
                    path TEXT PRIMARY KEY,
                    cache_key TEXT NOT NULL,
                    extraction_version TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                """
            )

    def rows(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        active_db = self._snapshot_conns[-1] if self._snapshot_conns else self.db
        return list(active_db.execute(sql, params).fetchall())

    def sync(
        self,
        workspace_root: str | Path,
        *,
        revision: str | None = None,
        scope: list[str] | tuple[str, ...] | None = None,
        dialect: str = "auto",
    ) -> dict[str, Any]:
        t0 = monotonic()
        root = Path(workspace_root).resolve()
        if not root.is_dir():
            raise DataGraphError(f"workspace directory not found: {root}")

        scopes = _normalize_scopes(scope)
        scope_key = json.dumps(scopes)
        file_blobs = (
            _read_git_revision_blobs(root, revision, scope=scopes)
            if revision
            else _scan_workspace_blobs(root, scope=scopes)
        )
        new_shas = {
            rel: hashlib.sha256(raw).hexdigest()
            for rel, raw in file_blobs.items()
        }
        old_shas = {
            str(r["path"]): str(r["sha256"])
            for r in self.rows("SELECT path, sha256 FROM files")
        }
        old_meta = {str(r["key"]): str(r["value"]) for r in self.rows("SELECT key, value FROM meta")}
        target_rev = revision or "WORKING_TREE"

        changed_files = [
            rel for rel, sha in new_shas.items() if old_shas.get(rel) != sha
        ] + [rel for rel in old_shas if rel not in new_shas]

        if (
            old_shas
            and not changed_files
            and old_meta.get("workspace_root") == str(root)
            and old_meta.get("revision") == target_rev
            and old_meta.get("scope") == scope_key
            and old_meta.get("extraction_version") == EXTRACTION_VERSION
        ):
            elapsed_ms = round((monotonic() - t0) * 1000.0, 2)
            counts: dict[str, int] = {}
            for row in self.rows("SELECT kind, COUNT(*) AS n FROM nodes GROUP BY kind"):
                counts[str(row["kind"])] = int(row["n"])
            return {
                "project": old_meta.get("project_name", "dbt_warehouse"),
                "workspace_root": str(root),
                "revision": target_rev,
                "incremental_noop": True,
                "files_indexed": len(new_shas),
                "files_reparsed": 0,
                "nodes_indexed": sum(counts.values()),
                "edges_indexed": int(self.rows("SELECT COUNT(*) AS n FROM edges")[0]["n"]),
                "verified_queries_indexed": int(
                    self.rows("SELECT COUNT(*) AS n FROM verified_queries")[0]["n"]
                ),
                "diagnostics_count": int(
                    self.rows("SELECT COUNT(*) AS n FROM diagnostics")[0]["n"]
                ),
                "diagnostics_recorded": int(
                    self.rows("SELECT COUNT(*) AS n FROM diagnostics")[0]["n"]
                ),
                "node_counts_by_kind": counts,
                "elapsed_ms": elapsed_ms,
            }

        existing_cache: dict[str, tuple[str, dict[str, Any]]] = {}
        for cr in self.rows(
            "SELECT path, cache_key, payload_json FROM file_cache WHERE extraction_version = ?",
            (EXTRACTION_VERSION,),
        ):
            p = str(cr["path"])
            if p in file_blobs:
                with contextlib.suppress(Exception):
                    existing_cache[p] = (str(cr["cache_key"]), json.loads(cr["payload_json"]))
        updated_cache: dict[str, tuple[str, dict[str, Any]]] = {}
        extraction = extract_workspace(
            root,
            file_blobs=file_blobs,
            dialect=dialect,
            file_cache=existing_cache,
            updated_cache_out=updated_cache,
        )

        with self.db:
            self.db.execute("DELETE FROM files")
            self.db.execute("DELETE FROM nodes")
            self.db.execute("DELETE FROM edges")
            self.db.execute("DELETE FROM verified_queries")
            self.db.execute("DELETE FROM diagnostics")
            self.db.execute("DELETE FROM meta")
            self.db.execute("DELETE FROM file_cache WHERE extraction_version != ?", (EXTRACTION_VERSION,))
            removed_paths = [p for p in old_shas if p not in new_shas]
            if removed_paths:
                self.db.executemany("DELETE FROM file_cache WHERE path = ?", [(p,) for p in removed_paths])
            if updated_cache:
                self.db.executemany(
                    """
                    INSERT INTO file_cache(path, cache_key, extraction_version, payload_json)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(path) DO UPDATE SET
                        cache_key = excluded.cache_key,
                        extraction_version = excluded.extraction_version,
                        payload_json = excluded.payload_json
                    """,
                    [
                        (p, ck, EXTRACTION_VERSION, json.dumps(pl))
                        for p, (ck, pl) in updated_cache.items()
                    ],
                )

            self.db.executemany(
                "INSERT INTO meta(key, value) VALUES (?, ?)",
                [
                    ("workspace_root", str(root)),
                    ("project_name", extraction.project_name),
                    ("revision", target_rev),
                    ("scope", scope_key),
                    ("extraction_version", EXTRACTION_VERSION),
                ],
            )
            self.db.executemany(
                "INSERT INTO files(path, sha256, kind, loc) VALUES (?, ?, ?, ?)",
                [
                    (rel, sha, kind, loc)
                    for rel, (sha, kind, loc) in sorted(extraction.files.items())
                ],
            )
            self.db.executemany(
                """
                INSERT INTO nodes(
                    node_id, kind, name, qualified_name, domain, layer, file_path,
                    grain, primary_key, formula, critical_invariant, data_type,
                    pii_tag, unmasked_pii, sql_text, filters_json, joins_json, metadata_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        n.node_id,
                        n.kind,
                        n.name,
                        n.qualified_name,
                        n.domain,
                        n.layer,
                        n.file_path,
                        n.grain,
                        n.primary_key,
                        n.formula,
                        n.critical_invariant,
                        n.data_type,
                        n.pii_tag,
                        1 if n.unmasked_pii else 0,
                        n.sql_text,
                        json.dumps(list(n.filters)),
                        json.dumps(list(n.joins)),
                        json.dumps(n.metadata, sort_keys=True),
                    )
                    for n in extraction.nodes.values()
                ],
            )
            self.db.executemany(
                """
                INSERT INTO edges(
                    source_id, target_id, kind, expression, join_type, join_condition, predicate, line
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        e.source_id,
                        e.target_id,
                        e.kind,
                        e.expression,
                        e.join_type,
                        e.join_condition,
                        e.predicate,
                        e.line,
                    )
                    for e in extraction.edges
                ],
            )
            self.db.executemany(
                """
                INSERT INTO verified_queries(query_id, view_id, metric_name, question, sql_query)
                VALUES (?, ?, ?, ?, ?)
                """,
                [
                    (v.query_id, v.view_id, v.metric_name, v.question, v.sql_query)
                    for v in extraction.verified_queries
                ],
            )
            self.db.executemany(
                """
                INSERT INTO diagnostics(code, file_path, node_id, message, line)
                VALUES (?, ?, ?, ?, ?)
                """,
                [
                    (d.code, d.file_path, d.node_id, d.message, d.line)
                    for d in extraction.diagnostics
                ],
            )

        elapsed_ms = round((monotonic() - t0) * 1000.0, 2)
        counts = {}
        for row in self.rows("SELECT kind, COUNT(*) AS n FROM nodes GROUP BY kind"):
            counts[str(row["kind"])] = int(row["n"])
        return {
            "project": extraction.project_name,
            "workspace_root": str(root),
            "revision": target_rev,
            "incremental_noop": False,
            "files_indexed": len(extraction.files),
            "files_reparsed": len(changed_files),
            "nodes_indexed": len(extraction.nodes),
            "edges_indexed": len(extraction.edges),
            "verified_queries_indexed": len(extraction.verified_queries),
            "diagnostics_count": len(extraction.diagnostics),
            "diagnostics_recorded": len(extraction.diagnostics),
            "node_counts_by_kind": counts,
            "elapsed_ms": elapsed_ms,
        }

    def list_diagnostics(self) -> list[dict[str, Any]]:
        return [
            {
                "code": str(r["code"]),
                "file_path": str(r["file_path"]),
                "node_id": str(r["node_id"]),
                "message": str(r["message"]),
                "line": int(r["line"]),
            }
            for r in self.rows("SELECT code, file_path, node_id, message, line FROM diagnostics")
        ]

    @contextlib.contextmanager
    def read_snapshot(self, *, check_freshness: bool = False):
        if check_freshness:
            self.verify_freshness()
        snap_conn: sqlite3.Connection | None = None
        if self.db_path.is_file():
            uri = f"file:{self.db_path.resolve()}?mode=ro"
            snap_conn = sqlite3.connect(uri, uri=True, isolation_level=None)
            snap_conn.row_factory = sqlite3.Row
            snap_conn.execute("BEGIN DEFERRED")
            # Execute a dummy read against meta to pin the SQLite WAL snapshot at entry time
            snap_conn.execute("SELECT COUNT(*) FROM meta").fetchall()
            self._snapshot_conns.append(snap_conn)
        try:
            yield self
        finally:
            if snap_conn is not None:
                if self._snapshot_conns and self._snapshot_conns[-1] is snap_conn:
                    self._snapshot_conns.pop()
                with contextlib.suppress(Exception):
                    snap_conn.execute("ROLLBACK")
                with contextlib.suppress(Exception):
                    snap_conn.close()

    def verify_freshness(self) -> None:
        meta_rows = {r["key"]: r["value"] for r in self.rows("SELECT key, value FROM meta")}
        if meta_rows and meta_rows.get("extraction_version") != EXTRACTION_VERSION:
            raise StaleSnapshotError("graph was built with an older extractor (re-run 'datagraph-slicer sync' or pass '--snapshot')")
        if meta_rows.get("revision", "WORKING_TREE") != "WORKING_TREE":
            return
        root_str = meta_rows.get("workspace_root")
        if not root_str:
            return
        root = Path(root_str)
        if not root.is_dir():
            return
        indexed_files = {
            str(row["path"]): str(row["sha256"])
            for row in self.rows("SELECT path, sha256 FROM files")
        }
        raw_scope = meta_rows.get("scope", "[]")
        scopes = tuple(json.loads(raw_scope))
        current_blobs = _scan_workspace_blobs(root, scope=scopes)
        for rel, sha in indexed_files.items():
            if rel not in current_blobs:
                raise StaleSnapshotError(
                    f"indexed file removed since sync: {rel} (re-run 'datagraph-slicer sync' or pass '--snapshot')"
                )
            curr_sha = hashlib.sha256(current_blobs[rel]).hexdigest()
            if curr_sha != sha:
                raise StaleSnapshotError(
                    f"indexed file modified since sync: {rel} (re-run 'datagraph-slicer sync' or pass '--snapshot')"
                )
        for rel in sorted(current_blobs):
            if rel not in indexed_files:
                raise StaleSnapshotError(
                    f"new workspace file added since sync: {rel} (re-run 'datagraph-slicer sync' or pass '--snapshot')"
                )

    def get_node(self, node_id: str) -> DataNode | None:
        rows = self.rows("SELECT * FROM nodes WHERE node_id = ?", (node_id,))
        if not rows:
            return None
        return self._row_to_node(rows[0])

    @staticmethod
    def _row_to_node(db_row: sqlite3.Row) -> DataNode:
        vals = tuple(db_row)
        return DataNode(
            node_id=str(vals[0]),
            kind=str(vals[1]),
            name=str(vals[2]),
            qualified_name=str(vals[3]),
            domain=str(vals[4]),
            layer=str(vals[5]),
            file_path=str(vals[6]),
            grain=str(vals[7]),
            primary_key=str(vals[8]),
            formula=str(vals[9]),
            critical_invariant=str(vals[10]),
            data_type=str(vals[11]),
            pii_tag=str(vals[12]),
            unmasked_pii=bool(vals[13]),
            sql_text=str(vals[14]),
            filters=tuple(json.loads(vals[15] or "[]")),
            joins=tuple(json.loads(vals[16] or "[]")),
            metadata=json.loads(vals[17] or "{}"),
        )

    def resolve_anchor(
        self,
        anchor: str,
        preferred_kinds: tuple[str, ...] = (),
        *,
        strict: bool = False,
    ) -> DataNode:
        clean = anchor.strip()
        for prefix, p_kind in (
            ("metric:", "measure"),
            ("measure:", "measure"),
            ("dim:", "dimension"),
            ("dimension:", "dimension"),
            ("view:", "semantic_view"),
            ("semantic_view:", "semantic_view"),
            ("table:", "model"),
            ("model:", "model"),
            ("source:", "source"),
            ("col:", "column"),
            ("column:", "column"),
            ("cte:", "cte"),
            ("exposure:", "exposure"),
        ):
            if clean.lower().startswith(prefix):
                clean = clean[len(prefix) :]
                preferred_kinds = (p_kind, *preferred_kinds)
                break

        direct = self.get_node(anchor.strip())
        if direct is not None:
            return direct

        # 1. Exact qualified_name match first
        exact_qual = self.rows(
            "SELECT * FROM nodes WHERE LOWER(qualified_name) = LOWER(?) OR LOWER(node_id) = LOWER(?)",
            (clean, clean),
        )
        if exact_qual:
            nodes = [self._row_to_node(r) for r in exact_qual]
            if preferred_kinds:
                for pk in preferred_kinds:
                    matching = [n for n in nodes if n.kind == pk]
                    if matching:
                        return matching[0]
            return nodes[0]

        # 2. Match by leaf name or project-stripped name
        short_leaf = clean.split(".")[-1]
        candidates = self.rows(
            "SELECT * FROM nodes WHERE LOWER(name) = LOWER(?) OR LOWER(name) = LOWER(?)",
            (clean, short_leaf),
        )
        if not candidates:
            for m_row in self.rows("SELECT * FROM nodes WHERE kind = 'measure'"):
                meta = json.loads(m_row["metadata_json"] or "{}")
                syns = [str(s).lower() for s in meta.get("synonyms", [])]
                if clean.lower() in syns or short_leaf.lower() in syns:
                    candidates.append(m_row)

        if not candidates:
            all_rows = self.rows(
                "SELECT name, qualified_name FROM nodes WHERE kind IN ('measure', 'semantic_view', 'model', 'source')"
            )
            all_names = [str(r["qualified_name"]) for r in all_rows]
            exact_leaf = next(
                (str(r["qualified_name"]) for r in all_rows if str(r["name"]).lower() == short_leaf.lower()),
                "",
            )
            substr_hints = [n for n in all_names if short_leaf.lower() in n.lower()]
            lower_to_qual: dict[str, str] = {}
            for r in all_rows:
                q = str(r["qualified_name"])
                lower_to_qual.setdefault(q.lower(), q)
                lower_to_qual.setdefault(str(r["name"]).lower(), q)
            fuzzy_keys = difflib.get_close_matches(
                short_leaf.lower(), list(lower_to_qual.keys()), n=6, cutoff=0.55
            )
            fuzzy_hints = [lower_to_qual[k] for k in fuzzy_keys]
            hints = list(dict.fromkeys([*substr_hints, *fuzzy_hints]))[:6] or all_names[:6]
            rev_rows = self.rows("SELECT value FROM meta WHERE key = 'revision'")
            rev = str(rev_rows[0]["value"]) if rev_rows else ""
            snap_rev = rev if rev and rev != "WORKING_TREE" else ""
            raise AnchorNotFoundError(
                anchor,
                hints,
                exact_leaf_match=exact_leaf,
                snapshot_revision=snap_rev,
            )

        nodes = [self._row_to_node(r) for r in candidates]
        if preferred_kinds:
            for pk in preferred_kinds:
                matching = [n for n in nodes if n.kind == pk]
                if matching:
                    if strict and len(matching) > 1:
                        raise AmbiguousAnchorError(anchor, [m.qualified_name for m in matching])
                    return matching[0]
        if strict and len(nodes) > 1:
            raise AmbiguousAnchorError(anchor, [n.qualified_name for n in nodes])
        return nodes[0]
