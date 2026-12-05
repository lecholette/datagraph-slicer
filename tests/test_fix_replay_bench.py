"""Regression tests for the fix-replay benchmark harness (benchmarks/run_fix_replay_bench.py)."""

import importlib.util
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

_PATH = Path(__file__).resolve().parent.parent / "benchmarks" / "run_fix_replay_bench.py"
_spec = importlib.util.spec_from_file_location("run_fix_replay_bench", _PATH)
assert _spec and _spec.loader
bench = importlib.util.module_from_spec(_spec)
sys.modules["run_fix_replay_bench"] = bench
_spec.loader.exec_module(bench)


def _git(repo: Path, *args: str) -> str:
    env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@x", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@x"}
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True, env=env).stdout


def _commit(repo: Path, files: dict[str, str | None], msg: str) -> None:
    for rel, text in files.items():
        p = repo / rel
        if text is None:
            if p.exists() or p.is_symlink():
                p.unlink()
            continue
        p.parent.mkdir(parents=True, exist_ok=True)
        if p.is_symlink():
            p.unlink()
        p.write_text(text, encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", msg)


class FixReplayHarness(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.repo = self.tmp / "repo"
        self.repo.mkdir()
        _git(self.repo, "init", "-q")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    # [P1] replay must not write through a pre-fix symlink
    def test_replay_does_not_write_through_symlinks(self):
        outside = self.tmp / "outside.txt"
        outside.write_text("precious\n", encoding="utf-8")
        _commit(self.repo, {"models/m.sql": "select 1 as id\n"}, "init")
        (self.repo / "tests").mkdir()
        os.symlink(outside, self.repo / "tests" / "t.sql")
        _git(self.repo, "add", "-A")
        _git(self.repo, "commit", "-q", "-m", "add linked test")
        _commit(
            self.repo,
            {"models/m.sql": "select 2 as id\n", "tests/t.sql": "select * from {{ ref('m') }} where id < 0\n"},
            "fix: m returns wrong id",
        )
        rc = bench.main(["--repo", str(self.repo), "--commits", "3", "--out", str(self.tmp / "out")])
        self.assertEqual(rc, 0)
        self.assertEqual(outside.read_text(encoding="utf-8"), "precious\n")
        rows = (self.tmp / "out" / "repo.jsonl").read_text(encoding="utf-8")
        self.assertIn('"anchors": ["t"]', rows)

    # [P2] a change to an existing test's arguments is test evidence
    def test_accepted_values_change_selects_commit(self):
        yml = (
            "version: 2\nmodels:\n  - name: m\n    columns:\n      - name: status\n        data_tests:\n"
            "          - accepted_values:\n              values: [{values}]\n"
        )
        _commit(self.repo, {"models/m.sql": "select 'a' as status\n", "models/schema.yml": yml.format(values="'a', 'b'")}, "init")
        _commit(
            self.repo,
            {"models/m.sql": "select 'c' as status\n", "models/schema.yml": yml.format(values="'a', 'b', 'c'")},
            "fix: allow status c",
        )
        picked, rejected = bench.candidate_commits(self.repo, ".", 5, 10)
        self.assertEqual(len(picked), 1, rejected)
        self.assertEqual(bench.tested_anchors(self.repo, picked[0]["sha"], picked[0]["test_ymls"], []), ["m"])

    # [P2] documenting an untested column, or reordering columns, is not test evidence
    def test_untested_column_changes_are_not_anchors(self):
        before = (
            "version: 2\nmodels:\n  - name: a\n    columns:\n      - name: id\n        data_tests: [unique]\n"
            "      - name: x\n        data_tests: [not_null]\n"
            "  - name: b\n    columns:\n      - name: id\n        data_tests: [not_null]\n"
        )
        after = (
            "version: 2\nmodels:\n  - name: a\n    columns:\n      - name: x\n        data_tests: [not_null]\n"
            "      - name: id\n        data_tests: [unique, not_null]\n"
            "  - name: b\n    columns:\n      - name: id\n        data_tests: [not_null]\n"
            "      - name: note\n        description: new doc-only column\n"
        )
        _commit(self.repo, {"models/a.sql": "select 1 as id\n", "models/b.sql": "select 1 as id\n", "models/s.yml": before}, "init")
        _commit(self.repo, {"models/a.sql": "select 2 as id\n", "models/b.sql": "select 2 as id, 'n' as note\n", "models/s.yml": after}, "fix: ids")
        sha = _git(self.repo, "rev-parse", "HEAD").strip()
        self.assertEqual(bench.tested_anchors(self.repo, sha, [("models/s.yml", "models/s.yml")], []), ["a"])

    # [P3] digits in hinted column names survive scoring
    def test_hinted_column_names_keep_digits(self):
        doc = {"coverage": {"unresolved": [{"from": "m", "kind": "column", "name": "amount_2024, x2 (+3)", "candidates": []}]}}
        _rels, cols = bench.coverage_names(doc)
        self.assertEqual(cols, {"m.amount_2024", "m.x2"})


if __name__ == "__main__":
    unittest.main()
