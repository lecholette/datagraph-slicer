# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""Source providers and local cache for local Git checkouts and GitHub CLI."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import sqlite3
import subprocess
import time
from typing import Callable, Protocol
from urllib.parse import quote
import uuid

from .ingestor import DataGraphError
from .store import _SKIP_DIRS, _git_env, _is_indexed_relpath, _scan_workspace_blobs

_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
_SLUG_PART_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_TOKEN_RE = re.compile(r"(?:gh[opurs]_[A-Za-z0-9_]+|github_pat_[A-Za-z0-9_]+)")

DEFAULT_CACHE_MAX_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB
TREE_TTL_SECONDS = 30 * 86400
BLOB_TTL_SECONDS = 90 * 86400
GRAPHQL_BATCH_SIZE = 25
DEFAULT_GH_TIMEOUT_SECONDS = 30.0


def default_gh_timeout() -> float:
    raw = os.environ.get("DATAGRAPH_SLICER_GH_TIMEOUT")
    if not raw:
        return DEFAULT_GH_TIMEOUT_SECONDS
    try:
        return max(1.0, float(raw))
    except ValueError:
        return DEFAULT_GH_TIMEOUT_SECONDS


def _redact(text: str) -> str:
    return _TOKEN_RE.sub("[REDACTED]", text)


def _should_skip_rel_path(parts: tuple[str, ...]) -> bool:
    return any(p.startswith(".") or p in _SKIP_DIRS for p in parts)


def parse_github_repo(repo_spec: str) -> tuple[str, str]:
    """Parse 'owner/name' or a GitHub URL into (owner, name)."""
    raw = repo_spec.strip()
    for prefix in (
        "https://github.com/",
        "http://github.com/",
        "git@github.com:",
        "ssh://git@github.com/",
    ):
        if raw.startswith(prefix):
            raw = raw.removeprefix(prefix)
            break
    raw = raw.removesuffix(".git").strip("/")
    parts = raw.split("/")
    if len(parts) != 2 or not all(_SLUG_PART_RE.fullmatch(p) and p not in (".", "..") for p in parts):
        raise DataGraphError(f"invalid GitHub repository specifier: {repo_spec!r}")
    return parts[0], parts[1]


def default_cache_dir() -> Path:
    env_dir = os.environ.get("DATAGRAPH_SLICER_CACHE_DIR")
    if env_dir:
        return Path(env_dir).expanduser()
    xdg = os.environ.get("XDG_CACHE_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".cache"
    return base / "datagraph-slicer"


def default_cache_max_bytes() -> int:
    raw = os.environ.get("DATAGRAPH_SLICER_CACHE_MAX_BYTES")
    if not raw:
        return DEFAULT_CACHE_MAX_BYTES
    try:
        return max(1024, int(raw))
    except ValueError:
        return DEFAULT_CACHE_MAX_BYTES


class NoOpCache:
    """Inert cache implementation used when --no-cache disables persistent reads/writes."""

    def get_tree(self, owner: str, repo: str, commit: str) -> dict | None:
        return None

    def put_tree(self, owner: str, repo: str, commit: str, payload: dict) -> None:
        return None

    def get_blob(self, key: str) -> bytes | None:
        return None

    def put_blob(self, key: str, data: bytes) -> None:
        return None

    def delete_blob(self, key: str) -> None:
        return None


class BlobCache:
    """Disk-backed tree & blob cache with TTL expiration and LRU eviction."""

    def __init__(
        self,
        root: Path | None = None,
        *,
        max_bytes: int | None = None,
        tree_ttl_seconds: int = TREE_TTL_SECONDS,
        blob_ttl_seconds: int = BLOB_TTL_SECONDS,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.root = Path(root) if root is not None else default_cache_dir()
        self.max_bytes = max_bytes if max_bytes is not None else default_cache_max_bytes()
        self.tree_ttl_seconds = tree_ttl_seconds
        self.blob_ttl_seconds = blob_ttl_seconds
        self._clock = clock or time.time
        self.trees_dir = self.root / "trees"
        self.blobs_dir = self.root / "blobs"
        self.trees_dir.mkdir(parents=True, exist_ok=True)
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.root / "index.sqlite"
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 30000")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS blobs ("
                "key TEXT PRIMARY KEY, "
                "disk_rel TEXT NOT NULL, "
                "size_bytes INTEGER NOT NULL, "
                "created_at REAL NOT NULL, "
                "last_accessed_at REAL NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS trees ("
                "cache_key TEXT PRIMARY KEY, "
                "disk_rel TEXT NOT NULL, "
                "size_bytes INTEGER NOT NULL DEFAULT 0, "
                "created_at REAL NOT NULL)"
            )

    def _tree_rel(self, owner: str, repo: str, commit: str) -> str:
        digest = hashlib.sha256(f"github.com/{owner}/{repo}/{commit}".encode("utf-8")).hexdigest()
        return f"{digest[:2]}/{digest}.json"

    def _blob_rel(self, key: str) -> str:
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
        return f"{digest[:2]}/{digest}"

    def get_tree(self, owner: str, repo: str, commit: str) -> dict | None:
        cache_key = f"github.com/{owner}/{repo}/{commit}"
        now = self._clock()
        with self._connect() as conn:
            row = conn.execute(
                "SELECT disk_rel, created_at FROM trees WHERE cache_key = ?", (cache_key,)
            ).fetchone()
            if row is None:
                return None
            if now - float(row["created_at"]) > self.tree_ttl_seconds:
                conn.execute("DELETE FROM trees WHERE cache_key = ?", (cache_key,))
                (self.trees_dir / str(row["disk_rel"])).unlink(missing_ok=True)
                return None
            path = self.trees_dir / str(row["disk_rel"])
            if not path.is_file():
                conn.execute("DELETE FROM trees WHERE cache_key = ?", (cache_key,))
                return None
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                return None

    def put_tree(self, owner: str, repo: str, commit: str, payload: dict) -> None:
        raw_bytes = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if len(raw_bytes) > self.max_bytes:
            return
        cache_key = f"github.com/{owner}/{repo}/{commit}"
        rel = self._tree_rel(owner, repo, commit)
        target = self.trees_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        now = self._clock()
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            tmp = target.with_name(f"{target.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
            try:
                tmp.write_bytes(raw_bytes)
                tmp.replace(target)
            finally:
                tmp.unlink(missing_ok=True)
            conn.execute(
                "INSERT INTO trees(cache_key, disk_rel, size_bytes, created_at) VALUES(?,?,?,?) "
                "ON CONFLICT(cache_key) DO UPDATE SET disk_rel=excluded.disk_rel, "
                "size_bytes=excluded.size_bytes, created_at=excluded.created_at",
                (cache_key, rel, len(raw_bytes), now),
            )
            self._evict_locked(conn, now)

    def get_blob(self, key: str) -> bytes | None:
        now = self._clock()
        with self._connect() as conn:
            row = conn.execute(
                "SELECT disk_rel, created_at, last_accessed_at FROM blobs WHERE key = ?", (key,)
            ).fetchone()
            if row is None:
                return None
            if now - float(row["last_accessed_at"]) > self.blob_ttl_seconds:
                conn.execute("DELETE FROM blobs WHERE key = ?", (key,))
                (self.blobs_dir / str(row["disk_rel"])).unlink(missing_ok=True)
                return None
            path = self.blobs_dir / str(row["disk_rel"])
            if not path.is_file():
                conn.execute("DELETE FROM blobs WHERE key = ?", (key,))
                return None
            try:
                data = path.read_bytes()
            except OSError:
                return None
            conn.execute("UPDATE blobs SET last_accessed_at = ? WHERE key = ?", (now, key))
            return data

    def put_blob(self, key: str, data: bytes) -> None:
        if len(data) > self.max_bytes:
            return
        rel = self._blob_rel(key)
        target = self.blobs_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        now = self._clock()
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            tmp = target.with_name(f"{target.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
            try:
                tmp.write_bytes(data)
                tmp.replace(target)
            finally:
                tmp.unlink(missing_ok=True)
            conn.execute(
                "INSERT INTO blobs(key, disk_rel, size_bytes, created_at, last_accessed_at) VALUES(?,?,?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET disk_rel=excluded.disk_rel, "
                "size_bytes=excluded.size_bytes, last_accessed_at=excluded.last_accessed_at",
                (key, rel, len(data), now, now),
            )
            self._evict_locked(conn, now)

    def delete_blob(self, key: str) -> None:
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT disk_rel FROM blobs WHERE key = ?", (key,)).fetchone()
            if row is not None:
                conn.execute("DELETE FROM blobs WHERE key = ?", (key,))
                (self.blobs_dir / str(row["disk_rel"])).unlink(missing_ok=True)

    def _evict_locked(self, conn: sqlite3.Connection, now: float) -> None:
        for row in conn.execute(
            "SELECT cache_key, disk_rel FROM trees WHERE ? - created_at > ?",
            (now, self.tree_ttl_seconds),
        ).fetchall():
            conn.execute("DELETE FROM trees WHERE cache_key = ?", (row["cache_key"],))
            (self.trees_dir / str(row["disk_rel"])).unlink(missing_ok=True)
        for row in conn.execute(
            "SELECT key, disk_rel FROM blobs WHERE ? - last_accessed_at > ?",
            (now, self.blob_ttl_seconds),
        ).fetchall():
            conn.execute("DELETE FROM blobs WHERE key = ?", (row["key"],))
            (self.blobs_dir / str(row["disk_rel"])).unlink(missing_ok=True)
        total = int(conn.execute("SELECT COALESCE(SUM(size_bytes), 0) FROM blobs").fetchone()[0]) + int(
            conn.execute("SELECT COALESCE(SUM(size_bytes), 0) FROM trees").fetchone()[0]
        )
        if total <= self.max_bytes:
            return
        for row in conn.execute(
            "SELECT 'blob' AS kind, key AS id, disk_rel, size_bytes, last_accessed_at AS ts FROM blobs "
            "UNION ALL "
            "SELECT 'tree' AS kind, cache_key AS id, disk_rel, size_bytes, created_at AS ts FROM trees "
            "ORDER BY ts ASC"
        ).fetchall():
            if total <= self.max_bytes:
                break
            if row["kind"] == "blob":
                conn.execute("DELETE FROM blobs WHERE key = ?", (row["id"],))
                (self.blobs_dir / str(row["disk_rel"])).unlink(missing_ok=True)
            else:
                conn.execute("DELETE FROM trees WHERE cache_key = ?", (row["id"],))
                (self.trees_dir / str(row["disk_rel"])).unlink(missing_ok=True)
            total -= int(row["size_bytes"])


class SourceProvider(Protocol):
    provider_name: str

    def resolve_ref(self) -> str: ...
    def list_files(self) -> list[str]: ...
    def file_exists(self, rel_path: str) -> bool: ...
    def read_files_batch(self, rel_paths: list[str]) -> dict[str, bytes]: ...
    def grep(self, needle: str, limit: int = 15) -> list[str]: ...
    def coverage_metadata(self) -> dict: ...


class LocalGitProvider:
    """Source provider for local directories or specific Git revisions."""

    provider_name = "local"

    def __init__(self, root: str | Path, *, ref: str | None = None) -> None:
        self.root = Path(root).resolve()
        if not self.root.is_dir():
            raise DataGraphError(f"workspace root does not exist: {self.root}")
        self.ref = ref
        self._commit: str | None = None
        self._paths: list[str] | None = None
        self._path_set: set[str] | None = None
        self._blobs_cache: dict[str, bytes] | None = None

    def origin_github_repo(self) -> tuple[str, str] | None:
        if not (self.root / ".git").exists():
            return None
        res = subprocess.run(
            ["git", "-C", str(self.root), "remote", "get-url", "origin"],
            env=_git_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        if res.returncode != 0 or not res.stdout.strip():
            return None
        try:
            return parse_github_repo(res.stdout.strip())
        except DataGraphError:
            return None

    def resolve_ref(self) -> str:
        if self._commit is not None:
            return self._commit
        if self.ref is None:
            return "WORKING_TREE"
        res = subprocess.run(
            ["git", "-C", str(self.root), "rev-parse", "--verify", f"{self.ref}^{{commit}}"],
            env=_git_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        if res.returncode != 0:
            raise DataGraphError(f"invalid git ref {self.ref!r}: {res.stderr.strip()}")
        self._commit = res.stdout.strip()
        return self._commit

    def _ensure_files(self) -> None:
        if self._paths is not None:
            return
        if self.ref is None:
            self._blobs_cache = _scan_workspace_blobs(self.root)
            self._paths = sorted(self._blobs_cache.keys())
            self._path_set = set(self._paths)
            return
        from .store import _read_git_revision_blobs

        commit = self.resolve_ref()
        self._blobs_cache = _read_git_revision_blobs(self.root, commit)
        self._paths = sorted(self._blobs_cache.keys())
        self._path_set = set(self._paths)

    def list_files(self) -> list[str]:
        self._ensure_files()
        return list(self._paths or ())

    def file_exists(self, rel_path: str) -> bool:
        self._ensure_files()
        return rel_path in (self._path_set or ())

    def read_files_batch(self, rel_paths: list[str]) -> dict[str, bytes]:
        self._ensure_files()
        blobs = self._blobs_cache or {}
        return {p: blobs[p] for p in dict.fromkeys(rel_paths) if p in blobs}

    def grep(self, needle: str, limit: int = 15) -> list[str]:
        if not needle or len(needle) < 2:
            return []
        self._ensure_files()
        needle_b = needle.lower().encode("utf-8")
        out: list[str] = []
        for rel, raw in (self._blobs_cache or {}).items():
            if needle_b in raw.lower():
                out.append(rel)
                if len(out) >= limit:
                    break
        return out

    def coverage_metadata(self) -> dict:
        meta: dict = {"provider": self.provider_name}
        if self._commit:
            meta["commit"] = self._commit
        if self.ref is not None:
            meta["ref"] = self.ref
        return meta


class GitHubCliProvider:
    """Source provider backed by the `gh` CLI (REST tree + batched GraphQL blobs) and BlobCache."""

    provider_name = "github_cli"

    def __init__(
        self,
        repo: str,
        *,
        ref: str = "HEAD",
        cache: BlobCache | NoOpCache | None = None,
        refresh_cache: bool = False,
        timeout: float | None = None,
    ) -> None:
        self.owner, self.repo = parse_github_repo(repo)
        self.ref = ref or "HEAD"
        self.cache = cache if cache is not None else BlobCache()
        self.refresh_cache = refresh_cache
        self.timeout = timeout if timeout is not None else default_gh_timeout()
        self._commit: str | None = self.ref if _SHA40_RE.fullmatch(self.ref) else None
        self._pinned_sha = self._commit is not None
        self._default_head_commit: str | None = None
        self._paths: list[str] | None = None
        self._path_set: set[str] | None = None
        self._blob_shas: dict[str, str] = {}
        self._mem_blobs: dict[str, bytes] = {}
        self.tree_truncated = False
        self.api_calls = 0
        self.cache_hits = 0
        self.grep_note: str | None = None

    def _run_gh(self, args: list[str]) -> str:
        cmd = ["gh", *args]
        env = os.environ.copy()
        env["GH_HOST"] = "github.com"
        try:
            res = subprocess.run(
                cmd,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=self.timeout,
                check=False,
            )
        except FileNotFoundError as exc:
            raise DataGraphError("gh CLI is not installed on PATH") from exc
        except subprocess.TimeoutExpired as exc:
            raise DataGraphError(f"gh command timed out after {self.timeout:.1f}s: {' '.join(cmd[:4])}") from exc
        self.api_calls += 1
        if res.returncode != 0:
            err = _redact((res.stderr or res.stdout or "").strip())
            raise DataGraphError(f"gh api failed ({res.returncode}): {err}")
        return res.stdout

    def resolve_ref(self) -> str:
        if self._commit is not None:
            return self._commit
        encoded_ref = quote(self.ref, safe="")
        out = self._run_gh(["api", f"repos/{self.owner}/{self.repo}/commits/{encoded_ref}", "--jq", ".sha"]).strip()
        if not _SHA40_RE.fullmatch(out):
            raise DataGraphError(f"gh api returned invalid commit SHA for {self.owner}/{self.repo}@{self.ref}: {out!r}")
        self._commit = out
        if self.ref == "HEAD":
            self._default_head_commit = out
        return out

    def _resolve_default_head(self) -> str:
        if self._default_head_commit is not None:
            return self._default_head_commit
        out = self._run_gh(["api", f"repos/{self.owner}/{self.repo}/commits/HEAD", "--jq", ".sha"]).strip()
        if not _SHA40_RE.fullmatch(out):
            raise DataGraphError(f"gh api returned invalid HEAD SHA for {self.owner}/{self.repo}: {out!r}")
        self._default_head_commit = out
        return out

    def _ensure_tree(self) -> None:
        if self._paths is not None:
            return
        commit = self.resolve_ref()
        cached = None if self.refresh_cache else self.cache.get_tree(self.owner, self.repo, commit)
        if cached is not None:
            self.cache_hits += 1
            raw_paths = list(cached.get("paths", []))
            self._blob_shas = dict(cached.get("blob_shas", {}))
            self.tree_truncated = bool(cached.get("truncated", False))
        else:
            raw = self._run_gh(["api", f"repos/{self.owner}/{self.repo}/git/trees/{commit}?recursive=1"])
            try:
                payload = json.loads(raw)
            except ValueError as exc:
                raise DataGraphError(f"invalid JSON from gh tree API: {exc}") from exc
            self.tree_truncated = bool(payload.get("truncated", False))
            raw_paths = []
            blob_shas: dict[str, str] = {}
            for entry in payload.get("tree", []):
                if entry.get("type") != "blob":
                    continue
                p = str(entry.get("path", ""))
                if not p:
                    continue
                raw_paths.append(p)
                if entry.get("sha"):
                    blob_shas[p] = str(entry["sha"])
            self._blob_shas = blob_shas
            self.cache.put_tree(
                self.owner,
                self.repo,
                commit,
                {"paths": raw_paths, "blob_shas": blob_shas, "truncated": self.tree_truncated},
            )
        filtered = [
            p
            for p in raw_paths
            if _is_indexed_relpath(p) and not _should_skip_rel_path(PurePosixPath(p).parts)
        ]
        self._paths = filtered
        self._path_set = set(raw_paths)

    def list_files(self) -> list[str]:
        self._ensure_tree()
        return list(self._paths or ())

    def file_exists(self, rel_path: str) -> bool:
        self._ensure_tree()
        return rel_path in (self._path_set or ())

    def _blob_cache_key(self, commit: str, rel_path: str) -> str:
        sha = self._blob_shas.get(rel_path)
        if sha:
            return f"git:{sha}"
        return f"gh:{self.owner}/{self.repo}/{commit}/{rel_path}"

    def read_files_batch(self, rel_paths: list[str]) -> dict[str, bytes]:
        commit = self.resolve_ref()
        out: dict[str, bytes] = {}
        missing: list[str] = []
        for rel_p in dict.fromkeys(rel_paths):
            if rel_p in self._mem_blobs:
                out[rel_p] = self._mem_blobs[rel_p]
                continue
            cache_key = self._blob_cache_key(commit, rel_p)
            cached = None if self.refresh_cache else self.cache.get_blob(cache_key)
            if cached is not None:
                expected_sha = self._blob_shas.get(rel_p)
                if expected_sha and _SHA40_RE.fullmatch(expected_sha):
                    actual_sha = hashlib.sha1(
                        f"blob {len(cached)}\0".encode("ascii") + cached
                    ).hexdigest()
                    if actual_sha != expected_sha:
                        self.cache.delete_blob(cache_key)
                        cached = None
            if cached is not None:
                self.cache_hits += 1
                self._mem_blobs[rel_p] = cached
                out[rel_p] = cached
            else:
                missing.append(rel_p)

        for idx in range(0, len(missing), GRAPHQL_BATCH_SIZE):
            chunk = missing[idx : idx + GRAPHQL_BATCH_SIZE]
            aliases = [
                f"f{i}: object(expression: {json.dumps(f'{commit}:{p}')}) {{ ... on Blob {{ text byteSize isBinary }} }}"
                for i, p in enumerate(chunk)
            ]
            query = (
                f"query($owner:String!,$name:String!){{ repository(owner:$owner,name:$name){{ {' '.join(aliases)} }} }}"
            )
            raw = self._run_gh(
                [
                    "api",
                    "graphql",
                    "-f",
                    f"owner={self.owner}",
                    "-f",
                    f"name={self.repo}",
                    "-f",
                    f"query={query}",
                ]
            )
            try:
                parsed = json.loads(raw)
            except ValueError as exc:
                raise DataGraphError(f"invalid JSON from gh graphql API: {exc}") from exc
            errors = parsed.get("errors")
            if isinstance(errors, list) and errors:
                msgs = [str(e.get("message", e)) if isinstance(e, dict) else str(e) for e in errors]
                raise DataGraphError(f"gh graphql returned errors: {_redact('; '.join(msgs))}")
            data = (parsed.get("data") or {}).get("repository") or {}
            for i, rel_p in enumerate(chunk):
                blob = data.get(f"f{i}")
                if not isinstance(blob, dict) or blob.get("isBinary") or blob.get("text") is None:
                    continue
                content = str(blob["text"]).encode("utf-8")
                expected_size = blob.get("byteSize")
                if expected_size is not None and len(content) != int(expected_size):
                    raise DataGraphError(
                        f"gh graphql byteSize mismatch for {rel_p}: expected {expected_size}, got {len(content)}"
                    )
                expected_sha = self._blob_shas.get(rel_p)
                if expected_sha and _SHA40_RE.fullmatch(expected_sha):
                    actual_sha = hashlib.sha1(
                        f"blob {len(content)}\0".encode("ascii") + content
                    ).hexdigest()
                    if actual_sha != expected_sha:
                        raise DataGraphError(
                            f"blob SHA-1 mismatch for {rel_p}: expected {expected_sha}, got {actual_sha}"
                        )
                self.cache.put_blob(self._blob_cache_key(commit, rel_p), content)
                self._mem_blobs[rel_p] = content
                out[rel_p] = content
        return out

    def grep(self, needle: str, limit: int = 15) -> list[str]:
        if not needle or len(needle) < 2:
            return []
        needle_bytes = needle.encode("utf-8")
        out: list[str] = []
        for rel_p, raw in self._mem_blobs.items():
            if _is_indexed_relpath(rel_p) and needle_bytes in raw:
                out.append(rel_p)
                if len(out) >= limit:
                    return out
        if self._pinned_sha:
            self.grep_note = "gh search code skipped on pinned commit SHA (GitHub indexes default branch only)"
            return out
        if self.ref != "HEAD":
            commit = self.resolve_ref()
            default_head = self._resolve_default_head()
            if commit != default_head:
                self.grep_note = (
                    f"gh search code skipped for non-default ref {self.ref!r} "
                    "(GitHub indexes default branch only)"
                )
                return out
        raw_out = self._run_gh(
            [
                "search",
                "code",
                "--repo",
                f"{self.owner}/{self.repo}",
                needle,
                "--json",
                "path",
                "--limit",
                str(limit),
            ]
        )
        try:
            hits = json.loads(raw_out)
        except ValueError:
            return out
        for hit in hits:
            p = str(hit.get("path", ""))
            if (
                p
                and p not in out
                and _is_indexed_relpath(p)
                and not _should_skip_rel_path(PurePosixPath(p).parts)
            ):
                out.append(p)
                if len(out) >= limit:
                    break
        return out

    def coverage_metadata(self) -> dict:
        meta: dict = {
            "provider": self.provider_name,
            "repo": f"{self.owner}/{self.repo}",
            "commit": self._commit or "",
            "api_calls": self.api_calls,
            "cache_hits": self.cache_hits,
            "tree_truncated": self.tree_truncated,
        }
        if self.grep_note:
            meta["grep_note"] = self.grep_note
        return meta


def build_source_provider(
    *,
    root: str | Path | None = None,
    repo: str | None = None,
    ref: str | None = None,
    source_mode: str = "auto",
    cache_dir: str | Path | None = None,
    no_cache: bool = False,
    refresh_cache: bool = False,
) -> SourceProvider:
    if source_mode not in {"auto", "local", "remote"}:
        raise DataGraphError(f"invalid source_mode: {source_mode!r}")
    if source_mode == "local":
        if root is None:
            raise DataGraphError("--source-mode local requires --root")
        return LocalGitProvider(root, ref=ref)
    if source_mode == "remote":
        if not repo:
            raise DataGraphError("--source-mode remote requires --repo")
        cache: BlobCache | NoOpCache = NoOpCache() if no_cache else BlobCache(Path(cache_dir) if cache_dir else None)
        return GitHubCliProvider(repo, ref=ref or "HEAD", cache=cache, refresh_cache=refresh_cache)

    # source_mode == "auto"
    if root is not None and repo is not None:
        local = LocalGitProvider(root, ref=ref)
        origin = local.origin_github_repo()
        target = parse_github_repo(repo)
        if origin is not None and origin != target:
            raise DataGraphError(
                f"local origin {origin[0]}/{origin[1]} mismatches --repo {target[0]}/{target[1]}; "
                "pass --source-mode remote to query GitHub anyway"
            )
        return local
    if root is not None:
        return LocalGitProvider(root, ref=ref)
    if repo is not None:
        cache = NoOpCache() if no_cache else BlobCache(Path(cache_dir) if cache_dir else None)
        return GitHubCliProvider(repo, ref=ref or "HEAD", cache=cache, refresh_cache=refresh_cache)
    raise DataGraphError("lazy slice requires --root or --repo")
