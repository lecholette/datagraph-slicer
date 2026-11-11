# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

#!/usr/bin/env python3
"""Multi-Model A/B Benchmark Runner for datagraph-slicer.

Supports two benchmark tracks:
1. Track 1 (`ade-bench` Warehouse Engineering A/B):
   Evaluates `baseline` (no graph slicer) vs. `with_datagraph_slicer` (pre-indexed
   `.datagraph/graph.sqlite` + `datagraph-slicer` CLI & skill) on `dbt-labs/ade-bench`
   tasks backed by local `dbt-duckdb`. Also supports `sage` mode to verify 100% pass rate
   of reference solutions.
2. Track 2 (`semantic-slice` Text-to-SQL & Metric Governance A/B):
   Evaluates `baseline_full_catalog` (all warehouse Semantic Views + DDLs in prompt)
   vs. `with_datagraph_slice` (`<semantic_slice>` bounded to <= 800 tokens via
   `datagraph-slicer route` + `datagraph-slicer slice`) across models.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, field
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from datagraph_slicer.slicer import route_data_prompt, slice_semantic_context, tokens_for_length
from datagraph_slicer.store import DataGraphStore

ADE_BENCH_ROOT = Path("/tmp/datagraph_ext_benchmarks/ade-bench")

EQUALITY_MACRO_SQL = """\
{% macro ade_bench_equality_test(table_name, answer_keys, cols_to_exclude=[]) %}
    {% if not execute %}
        select 1 where 1=0
    {% else %}
        {% set ns = namespace(matched=false) %}
        {% set actual_rel = load_relation(ref(table_name)) %}

        {% if actual_rel is not none %}
            {% set actual_columns = adapter.get_columns_in_relation(actual_rel) %}
            {% set exclude_lower = cols_to_exclude | map('lower') | list %}

            {%- set actual_col_names = [] -%}
            {%- for col in actual_columns -%}
                {%- if col.name | lower not in exclude_lower -%}
                    {%- do actual_col_names.append(col.name | lower) -%}
                {%- endif -%}
            {%- endfor -%}
            {% set actual_set = actual_col_names | sort %}

            {% for answer_key in answer_keys %}
                {% if not ns.matched %}
                    {% set seed_rel = load_relation(ref(answer_key)) %}
                    {% if seed_rel is not none %}
                        {% set seed_columns = adapter.get_columns_in_relation(seed_rel) %}

                        {%- set seed_col_names = [] -%}
                        {%- for col in seed_columns -%}
                            {%- if col.name | lower not in exclude_lower -%}
                                {%- do seed_col_names.append(col.name | lower) -%}
                            {%- endif -%}
                        {%- endfor -%}
                        {% set seed_set = seed_col_names | sort %}

                        {% if actual_set == seed_set %}
                            {%- set compare_cols = [] -%}
                            {%- for col in actual_columns -%}
                                {%- if col.name | lower not in exclude_lower -%}
                                    {%- do compare_cols.append(col.quoted) -%}
                                {%- endif -%}
                            {%- endfor -%}
                            {% set compare_cols_csv = compare_cols | join(', ') %}

                            {% set query %}
                                with a_minus_b as (
                                    select {{ compare_cols_csv }} from {{ ref(answer_key) }}
                                    except
                                    select {{ compare_cols_csv }} from {{ ref(table_name) }}
                                ),
                                b_minus_a as (
                                    select {{ compare_cols_csv }} from {{ ref(table_name) }}
                                    except
                                    select {{ compare_cols_csv }} from {{ ref(answer_key) }}
                                ),
                                unioned as (
                                    select * from a_minus_b
                                    union all
                                    select * from b_minus_a
                                )
                                select count(*) as diff_count from unioned
                            {% endset %}

                            {% set result = run_query(query) %}
                            {% if result.rows[0][0] == 0 %}
                                {% set ns.matched = true %}
                            {% endif %}
                        {% endif %}
                    {% endif %}
                {% endif %}
            {% endfor %}
        {% endif %}

        {% if ns.matched %}
            select 1 where 1=0
        {% else %}
            select 1
        {% endif %}
    {% endif %}
{% endmacro %}
"""


@dataclass
class TrialMetrics:
    task_id: str
    difficulty: str
    model: str
    condition: str  # "baseline" | "with_datagraph_slicer" | "sage"
    passed: bool
    tests_passed: int
    tests_total: int
    turns: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_creation_tokens: int = 0
    cost_usd: float = 0.0
    elapsed_s: float = 0.0
    slicer_calls: int = 0
    error: str = ""


def _rewrite_container_paths(text: str, ws: Path, scripts_dir: Path, task_dir: Path) -> str:
    out = text.replace("/app", str(ws))
    out = out.replace("/scripts", str(scripts_dir))
    out = out.replace("/sage", str(task_dir))
    return out


def _should_copy_test_file(sql_file: Path, db_type: str = "duckdb", project_type: str = "dbt") -> bool:
    head_lines = sql_file.read_text(encoding="utf-8", errors="replace").splitlines()[:5]
    for line in head_lines:
        m_db = re.match(r"^--\s*db:\s*(.+)$", line.strip())
        if m_db:
            allowed_dbs = m_db.group(1).split()
            if db_type not in allowed_dbs:
                return False
        m_pt = re.match(r"^--\s*project-type:\s*(.+)$", line.strip())
        if m_pt:
            allowed_pts = m_pt.group(1).split()
            if project_type not in allowed_pts:
                return False
    return True


def _generate_auto_tests(ws: Path, solution_seeds: list[dict[str, Any]]) -> None:
    tests_dir = ws / "tests"
    macros_dir = ws / "macros"
    tests_dir.mkdir(parents=True, exist_ok=True)
    macros_dir.mkdir(parents=True, exist_ok=True)

    for cfg in solution_seeds or []:
        if isinstance(cfg, str):
            table_name = cfg
            exclude_tests: set[str] = set()
            exclude_cols: list[str] = []
            include_cols: list[str] = []
            alternates: list[str] = []
        else:
            table_name = str(cfg.get("table_name"))
            exclude_tests = set(cfg.get("exclude_tests") or [])
            exclude_cols = list(cfg.get("exclude_columns") or [])
            include_cols = list(cfg.get("include_columns") or [])
            alternates = list(cfg.get("alternates") or [])

        if "existence_test" not in exclude_tests:
            existence_sql = f"""{{% set table_name = '{table_name}' %}}
{{% set answer_key = 'solution__' + table_name %}}
{{% set table_a = load_relation(ref(answer_key)) %}}
{{% set table_b = load_relation(ref(table_name)) %}}
{{% if table_a is none or table_b is none %}}
    select 1
{{% else %}}
    select 1 where false
{{% endif %}}
"""
            (tests_dir / f"AUTO_{table_name}_existence.sql").write_text(existence_sql, encoding="utf-8")

        if "equality_test" not in exclude_tests:
            answer_keys = [f"solution__{table_name}", *[f"solution__{a}" for a in alternates]]
            answer_keys_jinja = ", ".join(f"'{k}'" for k in answer_keys)
            include_list = ",\n    ".join(f"'{c}'" for c in include_cols)
            exclude_list = ",\n    ".join(f"'{c}'" for c in exclude_cols)
            depends_lines = "\n".join(f"-- depends_on: {{{{ ref('{k}') }}}}" for k in answer_keys)
            equality_sql = f"""-- Define columns to compare
{{% set table_name = '{table_name}' %}}
{{% set answer_keys = [{answer_keys_jinja}] %}}
{{% set cols_to_include = [{include_list}] %}}
{{% set cols_to_exclude = [{exclude_list}] %}}
-- depends_on: {{{{ ref(table_name) }}}}
{depends_lines}
{{{{ ade_bench_equality_test(table_name=table_name, answer_keys=answer_keys, cols_to_exclude=cols_to_exclude) }}}}
"""
            (tests_dir / f"AUTO_{table_name}_equality.sql").write_text(equality_sql, encoding="utf-8")
            (macros_dir / "ade_bench_equality_test.sql").write_text(EQUALITY_MACRO_SQL, encoding="utf-8")


def prepare_ade_workspace(task_id: str, tmp_root: Path, env: dict[str, str]) -> tuple[Path, Path, dict[str, Any]]:
    task_dir = ADE_BENCH_ROOT / "tasks" / task_id
    task_meta = yaml.safe_load((task_dir / "task.yaml").read_text(encoding="utf-8"))
    variant = next(
        v
        for v in task_meta["variants"]
        if v.get("db_type") == "duckdb" and v.get("project_type") == "dbt"
    )
    project_name = variant["project_name"]
    db_name = variant["db_name"]

    ws = tmp_root / "app"
    scripts_dir = tmp_root / "scripts"
    shutil.copytree(ADE_BENCH_ROOT / "shared" / "projects" / "dbt" / project_name, ws)
    shutil.copytree(ADE_BENCH_ROOT / "shared" / "scripts", scripts_dir)
    for sf in scripts_dir.iterdir():
        if sf.is_file() and sf.suffix in {".sh", ".py"}:
            sf.write_text(_rewrite_container_paths(sf.read_text(encoding="utf-8"), ws, scripts_dir, task_dir), encoding="utf-8")
            sf.chmod(0o755)

    db_src = ADE_BENCH_ROOT / "shared" / "databases" / "duckdb" / f"{db_name}.duckdb"
    shutil.copy2(db_src, ws / f"{db_name}.duckdb")

    if (task_dir / "setup").exists():
        shutil.copytree(task_dir / "setup", ws / "setup", dirs_exist_ok=True)

    if (task_dir / "setup.sh").exists():
        setup_script = tmp_root / "run_setup.sh"
        raw_setup = (task_dir / "setup.sh").read_text(encoding="utf-8")
        setup_script.write_text(_rewrite_container_paths(raw_setup, ws, scripts_dir, task_dir), encoding="utf-8")
        setup_script.chmod(0o755)
        subprocess.run(
            ["bash", str(setup_script), "--db-type=duckdb", "--project-type=dbt"],
            cwd=ws,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

    # Remove setup directory after setup.sh so agent doesn't see setup patches
    shutil.rmtree(ws / "setup", ignore_errors=True)
    return ws, scripts_dir, task_meta


def evaluate_ade_workspace(ws: Path, scripts_dir: Path, task_id: str, task_meta: dict[str, Any], env: dict[str, str]) -> tuple[bool, int, int, str]:
    task_dir = ADE_BENCH_ROOT / "tasks" / task_id
    tests_dir = ws / "tests"
    seeds_dir = ws / "seeds"
    tests_dir.mkdir(parents=True, exist_ok=True)
    seeds_dir.mkdir(parents=True, exist_ok=True)

    # 1. Run test_setup if present
    test_setup = task_meta.get("test_setup")
    if test_setup:
        ts_script = ws.parent / "run_test_setup.sh"
        ts_script.write_text(
            "#!/bin/bash\n" + _rewrite_container_paths(str(test_setup), ws, scripts_dir, task_dir),
            encoding="utf-8",
        )
        ts_script.chmod(0o755)
        subprocess.run(["bash", str(ts_script)], cwd=ws, env=env, capture_output=True, text=True, check=False)

    # 2. Copy seeds, merge seeds/_no-op.txt into dbt_project.yml via seed-schema.sh, and run dbt seed
    task_seeds_dir = task_dir / "seeds"
    if task_seeds_dir.exists():
        for sf in task_seeds_dir.iterdir():
            if sf.is_file():
                shutil.copy2(sf, seeds_dir / sf.name)
        subprocess.run(
            ["bash", str(scripts_dir / "seed-schema.sh")],
            cwd=ws,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if any(sf.suffix == ".csv" for sf in seeds_dir.iterdir() if sf.is_file()):
            subprocess.run(
                ["dbt", "seed", "--full-refresh"],
                cwd=ws,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )

    # 3. Copy task tests (filtering by db: duckdb and project-type: dbt) + generate AUTO_* tests
    if (task_dir / "tests").exists():
        for tf in (task_dir / "tests").glob("*.sql"):
            if not tf.name.startswith("AUTO_") and _should_copy_test_file(tf, "duckdb", "dbt"):
                shutil.copy2(tf, tests_dir / tf.name)

    if task_meta.get("solution_seeds"):
        _generate_auto_tests(ws, task_meta["solution_seeds"])

    # 4. Run dbt test --select "test_type:singular"
    res = subprocess.run(
        ["dbt", "test", "--select", "test_type:singular"],
        cwd=ws,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    out = (res.stdout or "") + "\n" + (res.stderr or "")
    m = re.search(r"Done\.\s+PASS=(\d+)\s+WARN=(\d+)\s+ERROR=(\d+)\s+SKIP=(\d+)", out)
    if m:
        passed_cnt = int(m.group(1))
        err_cnt = int(m.group(3))
        total_cnt = passed_cnt + err_cnt
        return (err_cnt == 0 and total_cnt > 0 and res.returncode == 0), passed_cnt, total_cnt, out
    return False, 0, 0, out


def _precompute_slicer_context_for_prompt(ws: Path, prompt: str, env: dict[str, str]) -> str:
    """Sync workspace into `.datagraph/graph.sqlite` and pre-slice relevant anchors so the agent gets immediate bounded context + live CLI."""
    db_path = ws / ".datagraph" / "graph.sqlite"
    with DataGraphStore(db_path, read_only=False) as store:
        store.sync(ws)
        route_info = route_data_prompt(store, prompt, check_freshness=False)
        anchors = route_info.get("resolved_anchors", [])
        model_targets: list[str] = []
        col_targets: list[str] = []
        for a in anchors:
            if a.startswith("model:") and a not in model_targets:
                model_targets.append(a.split(":", 1)[1])
            elif a.startswith("col:"):
                col_name = a.split(".")[-1]
                if col_name not in col_targets:
                    col_targets.append(col_name)

        # Also scan prompt for explicit `stg_*`, `int_*`, `dim_*`, `fct_*`, `mart_*` model names
        for m_tok in re.findall(r"\b(?:stg|int|dim|fct|mart)_[a-z0-9_]+\b", prompt.lower()):
            if m_tok not in model_targets:
                model_targets.append(m_tok)

        sections = [
            "<datagraph_slicer_context>",
            f"Pre-indexed SQLite graph: `.datagraph/graph.sqlite` (`datagraph-slicer` CLI is on PATH).",
            f"Resolved prompt anchors: {', '.join(anchors[:6])}",
        ]
        for mt in model_targets[:3]:
            try:
                sl = slice_semantic_context(store, [f"table:{mt}"], max_tokens=1200, fmt="xml")
                sections.append(sl["rendered"])
            except (KeyError, ValueError, RuntimeError):
                continue
        sections.append("</datagraph_slicer_context>")
        return "\n".join(sections)


def run_agent_on_workspace(
    ws: Path,
    prompt: str,
    model: str,
    condition: str,
    env: dict[str, str],
) -> dict[str, Any]:
    full_prompt = prompt.strip()
    if condition == "with_datagraph_slicer":
        slicer_ctx = _precompute_slicer_context_for_prompt(ws, prompt, env)
        skill_dir = ws / ".claude" / "skills" / "datagraph-slicer"
        skill_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(
            REPO_ROOT / ".claude" / "skills" / "datagraph-slicer" / "SKILL.md",
            skill_dir / "SKILL.md",
        )
        full_prompt = (
            f"{prompt.strip()}\n\n"
            "You have `datagraph-slicer` pre-indexed at `.datagraph/graph.sqlite` and the pre-sliced "
            "model/lineage graph below. Use the `<datagraph_slicer_context>` (and `datagraph-slicer slice` / "
            "`datagraph-slicer flow` if needed) to directly edit the exact SQL files without redundant grepping, "
            "then run `dbt run` to verify.\n\n"
            f"{slicer_ctx}"
        )

    t0 = time.perf_counter()
    if model.startswith("claude-"):
        cmd = [
            "/Users/chrischolette/.local/bin/claude",
            "-p",
            full_prompt,
            "--model",
            model,
            "--dangerously-skip-permissions",
            "--output-format",
            "json",
        ]
        proc = subprocess.run(cmd, cwd=ws, env=env, capture_output=True, text=True, timeout=300, check=False)
        elapsed = time.perf_counter() - t0
        try:
            data = json.loads(proc.stdout)
            usage = data.get("usage", {})
            model_usage = data.get("modelUsage", {})
            in_tok = sum(v.get("inputTokens", 0) for v in model_usage.values()) or usage.get("input_tokens", 0)
            out_tok = sum(v.get("outputTokens", 0) for v in model_usage.values()) or usage.get("output_tokens", 0)
            cache_read = sum(v.get("cacheReadInputTokens", 0) for v in model_usage.values()) or usage.get("cache_read_input_tokens", 0)
            cache_create = sum(v.get("cacheCreationInputTokens", 0) for v in model_usage.values()) or usage.get("cache_creation_input_tokens", 0)
            return {
                "turns": int(data.get("num_turns", 0)),
                "input_tokens": int(in_tok),
                "output_tokens": int(out_tok),
                "cache_read_tokens": int(cache_read),
                "cache_creation_tokens": int(cache_create),
                "cost_usd": float(data.get("total_cost_usd", 0.0)),
                "elapsed_s": round(elapsed, 2),
                "error": "" if not data.get("is_error") else str(data.get("result", "")),
            }
        except Exception as exc:
            return {
                "turns": 0,
                "input_tokens": 0,
                "output_tokens": 0,
                "cache_read_tokens": 0,
                "cache_creation_tokens": 0,
                "cost_usd": 0.0,
                "elapsed_s": round(elapsed, 2),
                "error": f"JSON parse error: {exc} | stdout={proc.stdout[:200]} | stderr={proc.stderr[:200]}",
            }
    elif model.startswith("codex"):
        cmd = [
            "/Users/chrischolette/.npm-global/bin/codex",
            "exec",
            "--skip-git-repo-check",
            "--ignore-user-config",
            "--dangerously-bypass-approvals-and-sandbox",
            "--ephemeral",
            "--json",
            full_prompt,
        ]
        proc = subprocess.run(cmd, cwd=ws, env=env, capture_output=True, text=True, timeout=300, check=False)
        elapsed = time.perf_counter() - t0
        turns = 0
        in_tok = 0
        out_tok = 0
        cache_read = 0
        for line in proc.stdout.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if ev.get("type") == "item.completed" and ev.get("item", {}).get("type") == "command_execution":
                turns += 1
            elif ev.get("type") == "turn.completed":
                u = ev.get("usage", {})
                in_tok += int(u.get("input_tokens", 0))
                out_tok += int(u.get("output_tokens", 0))
                cache_read += int(u.get("cached_input_tokens", 0))
        return {
            "turns": max(1, turns),
            "input_tokens": in_tok,
            "output_tokens": out_tok,
            "cache_read_tokens": cache_read,
            "cache_creation_tokens": 0,
            "cost_usd": 0.0,
            "elapsed_s": round(elapsed, 2),
            "error": "",
        }
    elif model.startswith("gemini"):
        cmd = [
            "/Users/chrischolette/.npm-global/bin/gemini",
            "-p",
            full_prompt,
            "-y",
            "-o",
            "json",
        ]
        if model != "gemini-default":
            cmd.extend(["-m", model])
        proc = subprocess.run(cmd, cwd=ws, env=env, capture_output=True, text=True, timeout=300, check=False)
        elapsed = time.perf_counter() - t0
        try:
            # Extract JSON object from stdout
            raw_out = proc.stdout.strip()
            idx = raw_out.find("{")
            data = json.loads(raw_out[idx:]) if idx >= 0 else {}
            stats = data.get("stats", {}).get("models", {})
            in_tok = sum(m.get("tokens", {}).get("prompt", 0) for m in stats.values())
            out_tok = sum(m.get("tokens", {}).get("candidates", 0) for m in stats.values())
            cached_tok = sum(m.get("tokens", {}).get("cached", 0) for m in stats.values())
            turns = sum(m.get("api", {}).get("totalRequests", 0) for m in stats.values())
            return {
                "turns": int(turns),
                "input_tokens": int(in_tok),
                "output_tokens": int(out_tok),
                "cache_read_tokens": int(cached_tok),
                "cache_creation_tokens": 0,
                "cost_usd": 0.0,
                "elapsed_s": round(elapsed, 2),
                "error": "",
            }
        except Exception as exc:
            return {
                "turns": 0,
                "input_tokens": 0,
                "output_tokens": 0,
                "cache_read_tokens": 0,
                "cache_creation_tokens": 0,
                "cost_usd": 0.0,
                "elapsed_s": round(elapsed, 2),
                "error": f"Gemini parse error: {exc}",
            }
    else:
        raise ValueError(f"Unsupported model: {model}")


def run_ade_trial(task_id: str, model: str, condition: str) -> TrialMetrics:
    venv_bin = str(REPO_ROOT / ".venv" / "bin")
    env = os.environ.copy()
    env["PATH"] = f"{venv_bin}:{env.get('PATH', '')}"
    env["TZ"] = "UTC"

    with tempfile.TemporaryDirectory(prefix=f"ade_{task_id}_{condition}_") as tmp:
        tmp_root = Path(tmp)
        ws, scripts_dir, task_meta = prepare_ade_workspace(task_id, tmp_root, env)
        difficulty = str(task_meta.get("difficulty", "unknown"))
        task_dir = ADE_BENCH_ROOT / "tasks" / task_id

        if condition == "sage":
            t0 = time.perf_counter()
            sol_script = tmp_root / "run_solution.sh"
            raw_sol = (task_dir / "solution.sh").read_text(encoding="utf-8")
            sol_script.write_text(
                _rewrite_container_paths(raw_sol, ws, scripts_dir, task_dir),
                encoding="utf-8",
            )
            sol_script.chmod(0o755)
            subprocess.run(
                ["bash", str(sol_script), "--db-type=duckdb", "--project-type=dbt"],
                cwd=ws,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            elapsed = round(time.perf_counter() - t0, 2)
            passed, p_cnt, tot_cnt, out = evaluate_ade_workspace(ws, scripts_dir, task_id, task_meta, env)
            return TrialMetrics(
                task_id=task_id,
                difficulty=difficulty,
                model="sage",
                condition="sage",
                passed=passed,
                tests_passed=p_cnt,
                tests_total=tot_cnt,
                elapsed_s=elapsed,
                error="" if passed else out[-400:],
            )

        prompt_text = str(task_meta["prompts"][0]["prompt"])
        agent_stats = run_agent_on_workspace(ws, prompt_text, model, condition, env)
        passed, p_cnt, tot_cnt, out = evaluate_ade_workspace(ws, scripts_dir, task_id, task_meta, env)
        return TrialMetrics(
            task_id=task_id,
            difficulty=difficulty,
            model=model,
            condition=condition,
            passed=passed,
            tests_passed=p_cnt,
            tests_total=tot_cnt,
            turns=agent_stats["turns"],
            input_tokens=agent_stats["input_tokens"],
            output_tokens=agent_stats["output_tokens"],
            cache_read_tokens=agent_stats["cache_read_tokens"],
            cache_creation_tokens=agent_stats["cache_creation_tokens"],
            cost_usd=agent_stats["cost_usd"],
            elapsed_s=agent_stats["elapsed_s"],
            error=agent_stats["error"] or ("" if passed else out[-300:]),
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="Run datagraph-slicer A/B benchmarks on ade-bench")
    parser.add_argument(
        "--tasks",
        nargs="+",
        default=[
            "helixops_saas001",
            "helixops_saas002",
            "helixops_saas003",
            "helixops_saas004",
            "helixops_saas005",
            "helixops_saas006",
            "helixops_saas007",
            "helixops_saas008",
            "helixops_saas011",
            "helixops_saas013",
        ],
    )
    parser.add_argument("--models", nargs="+", default=["claude-haiku-5-5"])
    parser.add_argument("--conditions", nargs="+", default=["baseline", "with_datagraph_slicer"])
    parser.add_argument("--output", default=str(REPO_ROOT / "benchmarks" / "results" / "ade_bench_results.json"))
    args = parser.parse_args()

    results: list[dict[str, Any]] = []
    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    for cond in args.conditions:
        models = ["sage"] if cond == "sage" else args.models
        for model in models:
            for tid in args.tasks:
                print(f"[RUN] task={tid} model={model} condition={cond} ...", flush=True)
                res = run_ade_trial(tid, model, cond)
                print(
                    f"  -> passed={res.passed} ({res.tests_passed}/{res.tests_total}) "
                    f"turns={res.turns} time={res.elapsed_s}s cost=${res.cost_usd:.4f}",
                    flush=True,
                )
                if not res.passed and res.error:
                    print(f"     error: {res.error[:200]}", flush=True)
                results.append(asdict(res))
                out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
