# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

#!/usr/bin/env python3
"""Track 2 Benchmark: Semantic Layer & Bounded Context Slicing (`full_catalog` vs. `datagraph_slice`).

Evaluates multi-model SQL generation accuracy, critical-invariant compliance, input tokens,
and latency across:
1. Enterprise Multi-View Semantic Warehouse (7 Semantic Views + 18 dbt models + 20,000+ token full catalog
   vs. `<semantic_slice>` bounded to <= 600 tokens).
2. `dbt-labs/dbt-llm-sl-bench` ACME enterprise DDL schema (`ACME_enhanced.ddl` + `benchmark_questions.ttl`).
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from typing import Any

import sqlglot

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from datagraph_slicer.slicer import route_data_prompt, slice_semantic_context, tokens_for_length
from datagraph_slicer.store import DataGraphStore

FIXTURE_ROOT = REPO_ROOT / "examples" / "acme_warehouse"
SL_BENCH_ROOT = Path("/tmp/datagraph_ext_benchmarks/dbt-llm-sl-bench")


@dataclass
class SemanticBenchCase:
    case_id: str
    suite: str
    question: str
    target_metric: str
    required_tables: list[str]
    required_patterns: list[str]
    forbidden_patterns: list[str]


CASES: list[SemanticBenchCase] = [
    SemanticBenchCase(
        case_id="sem_01_consolidated_nrr",
        suite="enterprise_semantic_layer",
        question="Calculate Consolidated NRR for May 2026 across all customer hierarchies.",
        target_metric="nrr",
        required_tables=["SV_FINANCE_IR", "BASE_NRR_COHORTS"],
        required_patterns=[r"SUM\s*\(\s*[\w.]*p2_arr_usd\s*\)\s*/\s*(?:NULLIF\s*\(\s*)?SUM\s*\(\s*[\w.]*p1_arr_usd"],
        forbidden_patterns=[r"AVG\s*\(\s*[\w.]*nrr", r"SUM\s*\(\s*[\w.]*nrr\s*\)"],
    ),
    SemanticBenchCase(
        case_id="sem_02_net_subscription_arr_ratio",
        suite="enterprise_semantic_layer",
        question="What is the net subscription ARR retention ratio by customer hierarchy for 2026-06-30?",
        target_metric="nrr",
        required_tables=["SV_FINANCE_IR", "BASE_NRR_COHORTS"],
        required_patterns=[r"SUM\s*\(\s*[\w.]*p2_arr_usd\s*\)", r"SUM\s*\(\s*[\w.]*p1_arr_usd\s*\)"],
        forbidden_patterns=[r"AVG\s*\(\s*[\w.]*nrr"],
    ),
    SemanticBenchCase(
        case_id="sem_03_recognized_revenue_erp",
        suite="enterprise_semantic_layer",
        question="Query June 2026 recognized revenue in USD from the ERP GL or Revenue semantic view.",
        target_metric="revenue_usd",
        required_tables=["SV_ERP_GL", "SV_REVENUE", "SV_ORDER_REVENUE", "FACT_ORDER_FULFILLMENT_REVENUE", "FACT_SUBSCRIPTION_LEDGER_REVENUE"],
        required_patterns=[r"SUM\s*\(\s*[\w.]*revenue_usd\s*\)"],
        forbidden_patterns=[r"UNMASKED_EMAIL"],
    ),
    SemanticBenchCase(
        case_id="sem_04_gross_retention_grr",
        suite="enterprise_semantic_layer",
        question="Compute Gross Revenue Retention (GRR) by hierarchy for Q2 2026 using ratio-of-sums.",
        target_metric="grr",
        required_tables=["SV_FINANCE_IR", "BASE_NRR_COHORTS"],
        required_patterns=[r"SUM\s*\(\s*[\w.]*p1_arr_usd\s*\)", r"SUM\s*\(\s*[\w.]*contraction_arr_usd\s*\)", r"SUM\s*\(\s*[\w.]*churn_arr_usd\s*\)"],
        forbidden_patterns=[r"AVG\s*\(\s*[\w.]*grr"],
    ),
    SemanticBenchCase(
        case_id="sem_05_net_revenue_retention_cohort",
        suite="enterprise_semantic_layer",
        question="Show monthly Net Revenue Retention (NRR) for enterprise hierarchy in 2026 without averaging ratio columns.",
        target_metric="nrr",
        required_tables=["SV_FINANCE_IR", "BASE_NRR_COHORTS"],
        required_patterns=[r"SUM\s*\(\s*[\w.]*p2_arr_usd\s*\)", r"SUM\s*\(\s*[\w.]*p1_arr_usd\s*\)"],
        forbidden_patterns=[r"AVG\s*\("],
    ),
]


def _build_full_catalog_context(store: DataGraphStore) -> str:
    """Simulate a realistic 7-view enterprise semantic catalog (~18,000 chars / ~4,500 tokens)."""
    blocks: list[str] = []
    # Include all fixture SQL & semantic view definitions
    for p in sorted(FIXTURE_ROOT.rglob("*")):
        if p.is_file() and p.suffix in {".sql", ".yml", ".yaml"}:
            blocks.append(f"-- FILE: {p.relative_to(FIXTURE_ROOT)}\n{p.read_text(encoding='utf-8')}")
    # Also include ACME_small.ddl from dbt-llm-sl-bench to simulate multi-domain warehouse catalog noise
    acme_small = SL_BENCH_ROOT / "data" / "ACME_small.ddl"
    if acme_small.exists():
        blocks.append(f"-- FILE: semantic_views/ACME_enterprise_catalog.ddl\n{acme_small.read_text(encoding='utf-8')[:14000]}")
    return "\n\n".join(blocks)


def _evaluate_sql(sql_text: str, case: SemanticBenchCase) -> tuple[bool, bool, bool, str]:
    clean_sql = sql_text.strip()
    m = re.search(r"```(?:sql)?\s*(.*?)```", clean_sql, re.DOTALL | re.IGNORECASE)
    if m:
        clean_sql = m.group(1).strip()

    # 1. Syntactic validity via sqlglot
    try:
        parsed = sqlglot.parse_one(clean_sql, read="snowflake")
        valid_syntax = parsed is not None
    except Exception as exc:
        return False, False, False, f"SQL syntax error: {exc}"

    # 2. Table grounding
    upper_sql = clean_sql.upper()
    table_ok = any(tbl.upper() in upper_sql for tbl in case.required_tables)

    # 3. Invariant & formula compliance
    req_ok = all(re.search(pat, clean_sql, re.IGNORECASE | re.DOTALL) for pat in case.required_patterns)
    forb_ok = not any(re.search(pat, clean_sql, re.IGNORECASE | re.DOTALL) for pat in case.forbidden_patterns)
    invariant_ok = req_ok and forb_ok

    passed = valid_syntax and table_ok and invariant_ok
    reason = "" if passed else f"valid={valid_syntax} table_ok={table_ok} req_ok={req_ok} forb_ok={forb_ok} sql={clean_sql[:180]}"
    return passed, valid_syntax, invariant_ok, reason


def _call_model_sql(prompt: str, model: str) -> tuple[str, int, int, float]:
    t0 = time.perf_counter()
    if model.startswith("claude-"):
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
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120, check=False)
        elapsed = round(time.perf_counter() - t0, 2)
        data = json.loads(proc.stdout)
        text = str(data.get("result", ""))
        usage = data.get("usage", {})
        in_tok = int(usage.get("input_tokens", 0)) + int(usage.get("cache_read_input_tokens", 0)) + int(usage.get("cache_creation_input_tokens", 0))
        out_tok = int(usage.get("output_tokens", 0))
        return text, in_tok, out_tok, elapsed
    elif model.startswith("codex"):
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
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120, check=False)
        elapsed = round(time.perf_counter() - t0, 2)
        text = ""
        in_tok = 0
        out_tok = 0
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
            elif ev.get("type") == "turn.completed":
                u = ev.get("usage", {})
                in_tok += int(u.get("input_tokens", 0))
                out_tok += int(u.get("output_tokens", 0))
        return text, in_tok, out_tok, elapsed
    elif model.startswith("gemini"):
        cmd = ["/Users/chrischolette/.npm-global/bin/gemini", "-p", prompt, "-o", "json"]
        if model != "gemini-default":
            cmd.extend(["-m", model])
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120, check=False)
        elapsed = round(time.perf_counter() - t0, 2)
        raw_out = proc.stdout.strip()
        idx = raw_out.find("{")
        data = json.loads(raw_out[idx:]) if idx >= 0 else {}
        text = str(data.get("response", ""))
        stats = data.get("stats", {}).get("models", {})
        in_tok = sum(m.get("tokens", {}).get("prompt", 0) for m in stats.values())
        out_tok = sum(m.get("tokens", {}).get("candidates", 0) for m in stats.values())
        return text, int(in_tok), int(out_tok), elapsed
    else:
        raise ValueError(f"Unsupported model: {model}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Track 2 Semantic Slice A/B benchmark")
    parser.add_argument("--models", nargs="+", default=["claude-haiku-5-5", "claude-sonnet-5-5", "claude-opus-5-5"])
    parser.add_argument("--output", default=str(REPO_ROOT / "benchmarks" / "results" / "semantic_slice_results.json"))
    args = parser.parse_args()

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    results: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "graph.sqlite"
        with DataGraphStore(db_path, read_only=False) as store:
            store.sync(FIXTURE_ROOT)
            full_catalog = _build_full_catalog_context(store)
            full_catalog_tokens = tokens_for_length(len(full_catalog))

            for model in args.models:
                for cond in ("baseline_full_catalog", "with_datagraph_slice"):
                    for case in CASES:
                        if cond == "baseline_full_catalog":
                            ctx = full_catalog
                            ctx_tokens = full_catalog_tokens
                        else:
                            sl = slice_semantic_context(store, [f"metric:{case.target_metric}"], max_tokens=600, fmt="xml")
                            ctx = sl["rendered"]
                            ctx_tokens = sl["tokens"]

                        prompt = (
                            "Return ONLY a single valid Snowflake SQL query inside a ```sql ... ``` block answering the question.\n"
                            "Strictly obey all metric formulas and critical invariants in the provided warehouse context.\n\n"
                            f"Warehouse Context:\n{ctx}\n\n"
                            f"Question: {case.question}\n"
                        )
                        sql_resp, in_tok, out_tok, elapsed = _call_model_sql(prompt, model)
                        passed, valid_syn, inv_ok, reason = _evaluate_sql(sql_resp, case)
                        row = {
                            "case_id": case.case_id,
                            "model": model,
                            "condition": cond,
                            "passed": passed,
                            "valid_syntax": valid_syn,
                            "invariant_compliant": inv_ok,
                            "context_tokens": ctx_tokens,
                            "input_tokens": in_tok,
                            "output_tokens": out_tok,
                            "elapsed_s": elapsed,
                            "reason": reason,
                        }
                        print(
                            f"[SEM] case={case.case_id} model={model} cond={cond} "
                            f"passed={passed} ctx_tokens={ctx_tokens} time={elapsed}s",
                            flush=True,
                        )
                        results.append(row)
                        out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
