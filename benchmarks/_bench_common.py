# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""Shared CLI runner and isolated DuckDB multiset grader utilities for datagraph-slicer benchmarks."""

from __future__ import annotations

import json
import subprocess
import tempfile
import time
from typing import Any, Callable

import duckdb
import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError


def call_model_cli(model: str, prompt: str) -> tuple[str, float]:
    """Invoke Claude CLI or Codex CLI in an isolated temp directory and return (response_text, elapsed_seconds)."""
    t0 = time.perf_counter()
    if model.startswith("codex"):
        cmd = [
            "/Users/chrischolette/.npm-global/bin/codex",
            "exec",
            "--skip-git-repo-check",
            "--ignore-user-config",
            "--ephemeral",
            "-s",
            "read-only",
            "--json",
            prompt,
        ]
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
            cwd=tempfile.gettempdir(),
        )
        elapsed = time.perf_counter() - t0
        text = ""
        for line in proc.stdout.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if ev.get("type") == "item.completed" and ev.get("item", {}).get("type") == "agent_message":
                text = str(ev["item"].get("text", ""))
        return text.strip(), elapsed

    cmd = [
        "/Users/chrischolette/.local/bin/claude",
        "-p",
        prompt,
        "--model",
        model,
        "--tools",
        "",
        "--output-format",
        "json",
    ]
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
        cwd=tempfile.gettempdir(),
    )
    elapsed = time.perf_counter() - t0
    try:
        data = json.loads(proc.stdout)
        return str(data.get("result", "")).strip(), elapsed
    except json.JSONDecodeError:
        return proc.stdout.strip(), elapsed


def _normalize_cell_value(val: Any, col_type: str) -> Any:
    if val is None:
        return None
    ctype_u = col_type.upper()
    if any(t in ctype_u for t in ("DOUBLE", "FLOAT", "DECIMAL", "NUMERIC", "REAL")):
        return round(float(val), 4)
    if any(t in ctype_u for t in ("INT", "BIGINT", "HUGEINT")):
        return int(val)
    return str(val)


def compare_isolated_duckdb_bags(
    seed_fn: Callable[[duckdb.DuckDBPyConnection], None],
    candidate_sql_norm: str,
    gold_sql_norm: str,
    *,
    check_column_names: bool = False,
) -> tuple[bool, str]:
    """Execute gold_sql and candidate_sql in TWO SEPARATE :memory: DuckDB connections
    so candidate SQL can never read or reference a temp view holding gold results.
    """
    try:
        parsed = sqlglot.parse(candidate_sql_norm, read="duckdb")
        if len(parsed) != 1 or parsed[0] is None or not isinstance(parsed[0], (exp.Select, exp.Union)):
            return False, "Candidate SQL must be a single SELECT or UNION query."
    except SqlglotError as exc:
        return False, f"SQL syntax parse error: {exc}"

    con_gold = duckdb.connect(":memory:")
    con_cand = duckdb.connect(":memory:")
    try:
        try:
            seed_fn(con_gold)
            con_gold.execute("SET enable_external_access = false;")
            con_gold.execute("SET lock_configuration = true;")
            seed_fn(con_cand)
            con_cand.execute("SET enable_external_access = false;")
            con_cand.execute("SET lock_configuration = true;")
            con_gold.execute(f"CREATE OR REPLACE TEMP VIEW __eval_v AS {gold_sql_norm}")
            con_cand.execute(f"CREATE OR REPLACE TEMP VIEW __cand_v AS {candidate_sql_norm}")
            gold_desc = con_gold.execute("DESCRIBE __eval_v").fetchall()
            cand_desc = con_cand.execute("DESCRIBE __cand_v").fetchall()
            gold_raw = con_gold.execute("SELECT * FROM __eval_v").fetchall()
            cand_raw = con_cand.execute("SELECT * FROM __cand_v").fetchall()
        except duckdb.Error as exc:
            return False, f"DuckDB execution error: {exc}"

        if len(gold_desc) != len(cand_desc):
            return (
                False,
                f"Column count mismatch: expected {len(gold_desc)} columns ({[r[0] for r in gold_desc]}), got {len(cand_desc)} ({[r[0] for r in cand_desc]})",
            )
        if check_column_names:
            g_names = [str(r[0]).lower() for r in gold_desc]
            c_names = [str(r[0]).lower() for r in cand_desc]
            if g_names != c_names:
                return False, f"Column name mismatch: expected {g_names}, got {c_names}"

        g_types = [str(r[1]) for r in gold_desc]
        c_types = [str(r[1]) for r in cand_desc]
        try:
            g_bag = [
                tuple(_normalize_cell_value(cell, g_types[i]) for i, cell in enumerate(row))
                for row in gold_raw
            ]
            c_bag = [
                tuple(_normalize_cell_value(cell, c_types[i]) for i, cell in enumerate(row))
                for row in cand_raw
            ]
        except (ValueError, TypeError) as exc:
            return False, f"Result value conversion error: {exc}"

        g_sorted = sorted(g_bag, key=lambda r: tuple("" if x is None else str(x) for x in r))
        c_sorted = sorted(c_bag, key=lambda r: tuple("" if x is None else str(x) for x in r))
        if g_sorted != c_sorted:
            diff_cnt = abs(len(g_sorted) - len(c_sorted)) + sum(
                1 for a, b in zip(g_sorted, c_sorted) if a != b
            )
            return (
                False,
                f"EXCEPT ALL bag mismatch ({max(1, diff_cnt)} differing rows): expected {g_sorted[:4]}, got {c_sorted[:4]}",
            )
        return True, "OK"
    finally:
        con_gold.close()
        con_cand.close()
