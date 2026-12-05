#!/usr/bin/env python3
"""Discovery benchmark on real dbt fix commits.

Replays remediated issues. For each commit with a fix-like subject that changes both test evidence
and model SQL: check out the commit BEFORE the fix, apply only the fix's test-side changes, index
that tree, slice from the tested model(s), and score whether the slice surfaces the pre-fix models
(and columns) the real fix went on to change.

Test evidence in dbt is a changed generic test in a schema yml (``tests:`` / ``data_tests:`` on a
model or column), a ``unit_tests:`` entry, or a singular data test under ``tests/``. The fix is the
changed model SQL. Anchors are the models whose tests changed (singular tests are indexed as models
and anchored directly). "Hinted" counts a target that is in the slice or named anywhere in the
slice's ``coverage`` block (frontier, unresolved candidates, incomplete, next).

    python benchmarks/run_fix_replay_bench.py --repo PATH [--project-dir warehouse] [--commits 10] [--scan 600]
                               [--max-tokens 4000] [--name label] [--out benchmarks/results/fix_replay]

Needs only git and this package. Works on blobless (``--filter=blob:none``) clones: it checks out
the pre-fix tree once in a sparse worktree limited to ``--project-dir`` so blobs are fetched in
batches. Every git call has a timeout.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

FIX_RE = re.compile(r"\b(fix|fixes|fixed|bug|regression|correct|handle|dedup\w*|de-dup\w*|duplicates?|null)\b", re.I)
TEST_KEYS = ("tests", "data_tests")
GENERIC_TEST_RE = re.compile(r"\{%-?\s*test\s+\w+\s*\(")
GIT_TIMEOUT = 300


def git(repo: Path, *args: str, timeout: float = GIT_TIMEOUT, check: bool = True) -> str:
    out = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, timeout=timeout)
    if check and out.returncode != 0:
        raise RuntimeError(f"git {' '.join(args[:3])}: {out.stderr.strip()[-300:]}")
    return out.stdout


def rel_to_project(path: str, project_dir: str) -> str | None:
    if project_dir in ("", "."):
        return path
    prefix = project_dir.rstrip("/") + "/"
    return path[len(prefix):] if path.startswith(prefix) else None


def is_singular_test(rel: str) -> bool:
    return rel.startswith("tests/") and rel.endswith(".sql")


def is_model_sql(rel: str) -> bool:
    return rel.endswith(".sql") and not rel.startswith(("tests/", "macros/", "analyses/", "analysis/", "snapshots/", "seeds/"))


def candidate_commits(repo: Path, project_dir: str, limit: int, scan: int) -> tuple[list[dict], dict[str, int]]:
    pathspec = [project_dir] if project_dir not in ("", ".") else []
    log = git(repo, "log", "--no-merges", f"-n{scan}", "--format=@@%H %s", "--name-only", "--", *pathspec)
    picked: list[dict] = []
    rejected: dict[str, int] = {}
    for block in log.split("@@")[1:]:
        head, *files = [line for line in block.splitlines() if line.strip()]
        sha, _, subject = head.partition(" ")
        if not FIX_RE.search(subject):
            rejected["subject not fix-like"] = rejected.get("subject not fix-like", 0) + 1
            continue
        rels = [(f, rel_to_project(f, project_dir)) for f in files]
        rels = [(f, r) for f, r in rels if r]
        sql = [(f, r) for f, r in rels if is_model_sql(r)]
        singular = [(f, r) for f, r in rels if is_singular_test(r)]
        ymls = [(f, r) for f, r in rels if r.endswith((".yml", ".yaml")) and r.startswith("models/")]
        if not sql:
            rejected["no model SQL changed"] = rejected.get("no model SQL changed", 0) + 1
            continue
        if len(files) > 15:
            rejected["more than 15 files"] = rejected.get("more than 15 files", 0) + 1
            continue
        test_ymls = [(f, r) for f, r in ymls if changed_test_targets(repo, sha, f)]
        if not test_ymls and not singular:
            rejected["no test-side change"] = rejected.get("no test-side change", 0) + 1
            continue
        picked.append({"sha": sha, "subject": subject, "sql": sql, "test_ymls": test_ymls, "singular": singular})
        if len(picked) >= limit:
            break
    return picked, rejected


def _load_yaml(text: str) -> dict:
    try:
        doc = yaml.safe_load(text)
    except yaml.YAMLError:
        return {}
    return doc if isinstance(doc, dict) else {}


def _tests_of(entry: dict) -> list[Any]:
    return [t for k in TEST_KEYS for t in (entry.get(k) or [])]


def _tests_by_target(doc: dict) -> dict[str, str]:
    """Serialized test definitions per anchor ('model' or 'source:src.tbl').

    Only test-bearing entries count, keyed by column name, so documenting an untested column or
    reordering columns does not register as test evidence.
    """
    out: dict[str, dict[str, Any]] = {}

    def add(key: str, entry: dict) -> None:
        sig: dict[str, Any] = {}
        if _tests_of(entry):
            sig["_model"] = _tests_of(entry)
        for col in entry.get("columns") or []:
            if isinstance(col, dict) and _tests_of(col):
                sig[str(col.get("name"))] = _tests_of(col)
        if sig:
            out.setdefault(key, {}).update(sig)

    for model in doc.get("models") or []:
        if isinstance(model, dict) and model.get("name"):
            add(str(model["name"]), model)
    for unit in doc.get("unit_tests") or []:
        if isinstance(unit, dict) and unit.get("model"):
            out.setdefault(str(unit["model"]), {})[f"unit:{unit.get('name')}"] = [unit.get("given"), unit.get("expect")]
    for src in doc.get("sources") or []:
        if not isinstance(src, dict):
            continue
        for tbl in src.get("tables") or []:
            if isinstance(tbl, dict) and tbl.get("name"):
                add(f"source:{src.get('name')}.{tbl['name']}", tbl)
    return {k: json.dumps(v, sort_keys=True, default=str) for k, v in out.items()}


def changed_test_targets(repo: Path, sha: str, full: str) -> list[str]:
    """Anchors whose test definitions in schema file ``full`` were added or changed by ``sha``."""
    before = _tests_by_target(_load_yaml(git(repo, "show", f"{sha}^:{full}", check=False)))
    after = _tests_by_target(_load_yaml(git(repo, "show", f"{sha}:{full}", check=False)))
    return [key for key in sorted(after) if before.get(key) != after[key]]


def tested_anchors(repo: Path, sha: str, test_ymls: list[tuple[str, str]], singular: list[tuple[str, str]]) -> list[str]:
    anchors: list[str] = []
    for full, _rel in test_ymls:
        anchors.extend(changed_test_targets(repo, sha, full))
    for full, rel in singular:
        text = git(repo, "show", f"{sha}:{full}", check=False)
        if GENERIC_TEST_RE.search(text):
            continue  # a generic test definition is a macro, not evidence about one model
        anchors.append(PurePosixPath(rel).stem)
    return list(dict.fromkeys(anchors))


def run_cli(*args: str, timeout: float = 600) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "datagraph_slicer", *args], capture_output=True, text=True, timeout=timeout
    )


def lineage_relation(db: Path, anchors: list[str], target: str, max_hops: int = 12) -> str:
    """How ``target`` relates to the anchors in the pre-fix DEPENDS_ON graph (for miss analysis)."""
    import sqlite3

    con = sqlite3.connect(str(db))
    ups: dict[str, set[str]] = {}
    downs: dict[str, set[str]] = {}
    for src, tgt in con.execute("SELECT source_id, target_id FROM edges WHERE kind = 'DEPENDS_ON'"):
        ups.setdefault(tgt, set()).add(src)
        downs.setdefault(src, set()).add(tgt)
    ids = {str(n).lower(): str(i) for i, n in con.execute("SELECT node_id, name FROM nodes WHERE kind IN ('model', 'source')")}
    con.close()
    starts = {ids[a.lower()] for a in anchors if a.lower() in ids} | {a for a in anchors if a.startswith("source:")}
    goal = ids.get(target.lower())
    if not goal or not starts:
        return "unknown"

    def hops(adj: dict[str, set[str]]) -> int | None:
        seen, layer = set(starts), set(starts)
        for hop in range(1, max_hops + 1):
            layer = {n for cur in layer for n in adj.get(cur, ()) if n not in seen}
            if goal in layer:
                return hop
            seen |= layer
            if not layer:
                return None
        return None

    up, down = hops(ups), hops(downs)
    if up is not None:
        return f"upstream {up} hops"
    if down is not None:
        return f"downstream {down} hops"
    shared = None
    for a in starts:
        a_ups, b_ups = ups.get(a, set()), ups.get(goal, set())
        if a_ups & b_ups:
            shared = sorted(a_ups & b_ups)[0]
    return f"sibling (shares upstream {shared.split(':', 1)[-1]})" if shared else "not lineage-connected"


def model_index(db: Path) -> dict[str, dict]:
    """file path -> {name, columns{name: formula}} for every indexed model."""
    import sqlite3

    con = sqlite3.connect(str(db))
    con.row_factory = sqlite3.Row
    out: dict[str, dict] = {}
    for r in con.execute("SELECT node_id, name, file_path FROM nodes WHERE kind = 'model'"):
        out[str(r["file_path"])] = {"name": str(r["name"]), "node_id": str(r["node_id"]), "columns": {}}
    by_file = {v["node_id"]: v for v in out.values()}
    for r in con.execute(
        "SELECT name, formula, metadata_json FROM nodes WHERE kind = 'column'"
    ):
        parent = json.loads(r["metadata_json"] or "{}").get("parent_model", "")
        if parent in by_file:
            by_file[parent]["columns"][str(r["name"]).lower()] = str(r["formula"] or "")
    con.close()
    return out


def slice_names(doc: dict) -> tuple[set[str], dict[str, set[str]]]:
    """(relation names present in the slice, columns shown per relation)."""
    names: set[str] = set()
    cols: dict[str, set[str]] = {}
    for s in doc.get("slices") or [doc]:
        metric = str(s.get("metric", "")).lower()
        if metric:
            names.add(metric)
            cols.setdefault(metric, set()).update(str(c.get("name", "")).lower() for c in s.get("columns") or [])
        deps = s.get("upstream_dependencies") or {}
        for t in [*(deps.get("tables") or []), *(deps.get("views") or [])]:
            nm = str(t.get("name", "")).lower()
            names.add(nm)
            col_str = re.sub(r"\(\+\d+ more\)", "", str(t.get("columns", "")))
            cols.setdefault(nm, set()).update(c.strip().lower() for c in col_str.split(",") if c.strip())
    return names, cols


def coverage_names(doc: dict) -> tuple[set[str], set[str]]:
    """(relation names, 'model.column' names) mentioned anywhere in the coverage block."""
    cov = doc.get("coverage") or {}
    rels: set[str] = set()
    cols: set[str] = set()

    def add(token: str) -> None:
        token = token.strip().lower()
        if not token:
            return
        kind, _, rest = token.partition(":") if re.match(r"^[a-z_]+:", token) else ("", "", token)
        if kind == "col":
            model, _, col = rest.rpartition(".")
            rels.add(model)
            cols.add(f"{model}.{col}")
            return
        rels.add(rest)
        rels.add(rest.split(".")[-1])

    for f in (cov.get("depth") or {}).get("frontier") or []:
        add(f.get("node", ""))
        for n in f.get("unexpanded") or []:
            add(n)
    for u in cov.get("unresolved") or []:
        for c in u.get("candidates") or []:
            if not c.endswith(".sql"):
                add(c)
        if u.get("kind") == "column":
            names = re.sub(r"\s*\(\+\d+\)\s*$", "", str(u.get("name", "")))
            for col in names.split(","):
                if col.strip():
                    cols.add(f"{str(u.get('from', '')).lower()}.{col.strip().lower()}")
        elif u.get("kind") in {"ref", "relation", "source"}:
            add(u.get("name", ""))
    for i in cov.get("incomplete") or []:
        add(i.get("node", ""))
    for n in cov.get("next") or []:
        add(n)
    return rels, cols


def checkout(worktree: Path, rev: str) -> None:
    git(worktree, "checkout", "-q", "-f", "--detach", rev)
    git(worktree, "clean", "-q", "-fdx")


def apply_test_side(repo: Path, worktree: Path, sha: str, paths: list[str]) -> None:
    """Bring ``paths`` to their state in ``sha`` through git (handles symlinks and deletions)."""
    present = [p for p in paths if subprocess.run(["git", "-C", str(repo), "cat-file", "-e", f"{sha}:{p}"], capture_output=True, timeout=GIT_TIMEOUT).returncode == 0]
    deleted = [p for p in paths if p not in present]
    if present:
        git(worktree, "checkout", sha, "--", *present)
    if deleted:
        git(worktree, "rm", "-q", "--ignore-unmatch", "--", *deleted)


def evaluate(repo: Path, worktree: Path, project_dir: str, cand: dict, max_tokens: int, workdir: Path) -> dict:
    sha = cand["sha"]
    row: dict[str, Any] = {"sha": sha[:12], "subject": cand["subject"][:90]}
    anchors = tested_anchors(repo, sha, cand["test_ymls"], cand["singular"])
    if not anchors:
        return {**row, "skipped": "no tested model identified in the test-side diff"}
    proj = worktree / project_dir if project_dir not in ("", ".") else worktree

    # Post-fix index: only to learn which columns the fix changed.
    checkout(worktree, sha)
    post_db = workdir / f"{sha[:12]}-post.sqlite"
    r = run_cli("sync", str(proj), "--db", str(post_db), "--format", "json")
    if r.returncode != 0:
        return {**row, "skipped": f"post-fix sync failed: {r.stderr.strip()[-160:]}"}
    post = model_index(post_db)

    checkout(worktree, f"{sha}^")
    apply_test_side(repo, worktree, sha, [full for full, _rel in [*cand["test_ymls"], *cand["singular"]]])
    pre_db = workdir / f"{sha[:12]}-pre.sqlite"
    r = run_cli("sync", str(proj), "--db", str(pre_db), "--format", "json")
    if r.returncode != 0:
        return {**row, "skipped": f"pre-fix sync failed: {r.stderr.strip()[-160:]}"}
    pre = model_index(pre_db)

    targets: list[dict] = []
    new_files = 0
    for _full, rel in cand["sql"]:
        if rel not in pre:
            new_files += 1
            continue
        before = pre[rel]
        after = post.get(rel, {"columns": {}})
        changed_cols = sorted(
            c for c, formula in before["columns"].items() if after["columns"].get(c, None) != formula
        )
        targets.append({"model": before["name"].lower(), "columns": changed_cols})
    if not targets:
        return {**row, "skipped": "fix only adds new model files (no pre-fix target)"}

    known = {v["name"].lower() for v in pre.values()}
    slice_anchors: list[str] = []
    for a in anchors:
        if a.startswith("source:") or a.lower() in known:
            slice_anchors.append(a)
    if not slice_anchors:
        return {**row, "skipped": "tested model not in the pre-fix tree (added by the fix)"}
    r = run_cli("slice", "--db", str(pre_db), "--snapshot", "--format", "json", "--max-tokens", str(max_tokens), *slice_anchors)
    if r.returncode != 0:
        return {**row, "anchors": slice_anchors, "skipped": f"slice failed: {r.stderr.strip()[-160:]}"}
    doc = json.loads(r.stdout)
    tokens = math.ceil(len(r.stdout.rstrip("\n")) / 4)
    # Same slice without the coverage block: the "before" numbers.
    r0 = run_cli("slice", "--db", str(pre_db), "--snapshot", "--no-coverage", "--format", "json", "--max-tokens", str(max_tokens), *slice_anchors)
    doc0 = json.loads(r0.stdout) if r0.returncode == 0 else {}
    names0, _cols0 = slice_names(doc0)
    in_names, in_cols = slice_names(doc)
    cov_rels, cov_cols = coverage_names(doc)

    anchor_names = {a.lower() for a in slice_anchors}
    found, hinted, cols_total, cols_found, cols_hinted = [], [], 0, 0, 0
    for t in targets:
        m = t["model"]
        got = m in in_names
        found.append(got)
        hinted.append(got or m in cov_rels)
        for c in t["columns"]:
            cols_total += 1
            c_in = c in in_cols.get(m, set())
            cols_found += c_in
            cols_hinted += c_in or f"{m}.{c}" in cov_cols
    return {
        **row,
        "anchors": slice_anchors,
        "targets": [t["model"] for t in targets],
        "targets_are_anchor": sum(t["model"] in anchor_names for t in targets),
        "new_model_files": new_files,
        "recall": sum(found) / len(targets),
        "recall_no_coverage": sum(t["model"] in names0 for t in targets) / len(targets),
        "tokens_no_coverage": math.ceil(len(r0.stdout.rstrip("\n")) / 4) if r0.returncode == 0 else None,
        "hinted": sum(hinted) / len(targets),
        "missed": [t["model"] for t, f, h in zip(targets, found, hinted) if not h],
        "miss_relation": {
            t["model"]: lineage_relation(pre_db, slice_anchors, t["model"])
            for t, f in zip(targets, found)
            if not f
        },
        "hinted_only": [t["model"] for t, f, h in zip(targets, found, hinted) if h and not f],
        "non_anchor_targets": sum(t["model"] not in anchor_names for t in targets),
        "non_anchor_found": sum(f for t, f in zip(targets, found) if t["model"] not in anchor_names),
        "non_anchor_hinted": sum(h for t, h in zip(targets, hinted) if t["model"] not in anchor_names),
        "columns_total": cols_total,
        "columns_found": cols_found,
        "columns_hinted": cols_hinted,
        "tokens": tokens,
        "coverage_tokens": math.ceil(len(json.dumps(doc.get("coverage") or {}, indent=2)) / 4) if doc.get("coverage") else 0,
        "slice_relations": len(in_names),
        "coverage_relations": len(cov_rels - in_names),
        "coverage_keys": sorted((doc.get("coverage") or {}).keys()),
    }


def summarize(name: str, rows: list[dict], rejected: dict[str, int]) -> str:
    scored = [r for r in rows if "recall" in r]
    skipped: dict[str, int] = {}
    for r in rows:
        if "skipped" in r:
            reason = re.sub(r":.*", "", r["skipped"])
            skipped[reason] = skipped.get(reason, 0) + 1
    def mean(key: str) -> str:
        return f"{statistics.mean(r[key] for r in scored):.2f}" if scored else "n/a"
    na_t = sum(r["non_anchor_targets"] for r in scored)
    na_f = sum(r["non_anchor_found"] for r in scored)
    na_h = sum(r["non_anchor_hinted"] for r in scored)
    c_t = sum(r["columns_total"] for r in scored)
    c_f = sum(r["columns_found"] for r in scored)
    c_h = sum(r["columns_hinted"] for r in scored)
    med = f"{int(statistics.median(r['tokens'] for r in scored)):,}" if scored else "n/a"
    before = (
        f"without coverage: recall {statistics.mean(r.get('recall_no_coverage', 0) for r in scored):.2f}, "
        f"median tokens {int(statistics.median(r.get('tokens_no_coverage') or 0 for r in scored)):,}"
        if scored
        else ""
    )
    breadth = (
        f"median relations named: slice {statistics.median(r.get('slice_relations', 0) for r in scored)}, "
        f"coverage-only {statistics.median(r.get('coverage_relations', 0) for r in scored)}; "
        f"median coverage tokens {statistics.median(r.get('coverage_tokens', 0) for r in scored)}"
        if scored
        else ""
    )
    lines = [
        f"| {name} | {len(scored)} ({len(rows) - len(scored)} skipped) | {mean('recall')} | {mean('hinted')} | "
        f"{na_f}/{na_t} | {na_h}/{na_t} | {c_f}/{c_t} | {c_h}/{c_t} | {med} |",
        "",
        f"skipped: {json.dumps(skipped)}; commits rejected before replay: {json.dumps(rejected)}",
        breadth,
        before,
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--repo", required=True, type=Path)
    ap.add_argument("--project-dir", default=".", help="dbt project directory inside the repo")
    ap.add_argument("--commits", type=int, default=10)
    ap.add_argument("--scan", type=int, default=600)
    ap.add_argument("--max-tokens", type=int, default=4000)
    ap.add_argument("--name", default=None)
    ap.add_argument("--out", type=Path, default=Path(__file__).resolve().parent / "results" / "fix_replay")
    args = ap.parse_args(argv)
    repo = args.repo.resolve()
    name = args.name or repo.name

    cands, rejected = candidate_commits(repo, args.project_dir, args.commits, args.scan)
    print(f"{name}: {len(cands)} candidate commits", file=sys.stderr)
    rows: list[dict] = []
    with tempfile.TemporaryDirectory(prefix="dg-replay-") as tmp:
        workdir = Path(tmp)
        worktree = workdir / "wt"
        git(repo, "worktree", "add", "-q", "--no-checkout", "--detach", str(worktree), "HEAD")
        try:
            if args.project_dir not in ("", "."):
                git(worktree, "sparse-checkout", "set", args.project_dir)
            for cand in cands:
                try:
                    row = evaluate(repo, worktree, args.project_dir, cand, args.max_tokens, workdir)
                except (RuntimeError, subprocess.TimeoutExpired, json.JSONDecodeError) as exc:
                    row = {"sha": cand["sha"][:12], "subject": cand["subject"][:90], "skipped": f"error: {exc}"[:200]}
                rows.append(row)
                print(json.dumps(row), file=sys.stderr)
        finally:
            git(repo, "worktree", "remove", "--force", str(worktree), check=False)
            shutil.rmtree(worktree, ignore_errors=True)
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / f"{name}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    print("| repo | scored | recall (in slice) | hinted (slice or coverage) | non-anchor in slice | non-anchor hinted | columns in slice | columns hinted | median tokens |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    print(summarize(name, rows, rejected))
    return 0


if __name__ == "__main__":
    sys.exit(main())
