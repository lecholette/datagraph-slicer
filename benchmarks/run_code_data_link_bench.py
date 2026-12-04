# Copyright 2026 Chris Cholette
# SPDX-License-Identifier: Apache-2.0

"""Deterministic benchmark: codegraph-slicer + datagraph-slicer paired on a repo where
Python application code queries dbt models.  No LLM calls: measures context size
(tiktoken cl100k_base tokens) and recall against a hand-written ground truth.

Task A changes the column revenue_usd (equivalently gross_revenue_usd) on the ledger mart.  The
ground-truth sets are column-specific: transaction_date, currency_code and fx_rate_to_usd are not
read downstream, so a change to them would have a smaller blast radius.

Notes on arm fairness: every arm's cost is the raw CLI stdout (and grep output / full file reads
for grep arms); no re-serialisation.  Datagraph output uses --format markdown (cheapest form).
Task B derives the warehouse table and column from codegraph slice output (no hardcoded link).
Any non-zero CLI exit, or an empty codegraph/datagraph output, aborts the run.

Run:  uv run --with tiktoken python benchmarks/run_code_data_link_bench.py
"""

from __future__ import annotations

import ast
import html
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import tiktoken

ROOT = Path(__file__).resolve().parent.parent
FIXTURE = ROOT / "examples" / "acme_app"
RESULTS = ROOT / "benchmarks" / "results" / "code_data_link.json"
TIMEOUT = 60
ENC = tiktoken.get_encoding("cl100k_base")

TARGET = "fact_subscription_ledger_revenue"

# --------------------------------------------------------------------------
# Ground truth (hand-written from reading models/exposures.yml, semantic_views/
# and app/; NOT produced by either tool).
# --------------------------------------------------------------------------
# Task A: column on the ledger mart changes (revenue_usd flows into the two
# downstream marts, three of four semantic views, the agent, and 14 liveboards).
GT_WAREHOUSE = [
    "fact_order_fulfillment_revenue", "fact_erp_revenue_reconciliation",
    "SV_ORDER_REVENUE", "SV_LEDGER_REVENUE", "SV_ERP_GL",
    "FINANCE_ANALYST_AGENT",
    "ts_exec_revenue_liveboard", "ts_booking_margin_liveboard", "ts_commerce_ledger_audit",
    "ts_card_interchange_yield", "ts_regional_booking_pacing", "ts_enterprise_cohort_revenue",
    "ts_fx_exposure_attribution", "ts_void_cancellation_leakage", "ts_supplier_commission_take_rate",
    "ts_monthly_close_flash", "st_cfo_daily_pulse", "st_revops_booking_inspector",
    "st_treasury_fx_reconciler", "st_fpna_arr_vs_usage_bridge",
]
# Not affected: SV_FINANCE_IR / base_nrr_cohorts (ARR path), staging models (upstream).
NOISE_WAREHOUSE = ["SV_FINANCE_IR", "base_nrr_cohorts", "stg_stripe_charges",
                   "stg_usage_settlements", "stg_fx_rates", "stg_arr_snapshots", "stg_erp_gl_entries"]
# App functions: SQL on ledger mart or on the downstream fulfillment mart (4 direct,
# one of them via a dynamically built table name), then service and handler callers.
GT_CODE = [
    "fetch_revenue_by_stream", "fetch_customer_entries",      # ledger mart, literal SQL
    "fetch_fulfillment_by_month",                              # downstream mart
    "fetch_rollup",                                            # f"... {schema}.{table}" (grep-invisible)
    "stream_revenue_report", "customer_statement", "booking_revenue_trend", "close_rollup",
    "get_stream_revenue", "get_customer_statement", "get_booking_trend",
    "get_executive_dashboard", "get_close_rollup",
]
NOISE_CODE = ["fetch_nrr_cohort", "nrr_summary", "get_nrr", "get_health", "require_user",
              "format_usd", "can_view_customer", "send_close_email", "run_query"]
DYNAMIC_SITE = "fetch_rollup"  # reported separately

# Task B: handler get_booking_trend -> fact_order_fulfillment_revenue.revenue_usd.
# Answer-bearing facts (whitespace/case-insensitive, alternates allowed).
B_HANDLER = "app/api/handlers.py:get_booking_trend"
GT_FACTS = {
    "grain booking_id, recognition_month": ["booking_id,recognition_month"],
    "filter booking_status != 'VOIDED'": ["booking_status!='voided'", "booking_status<>'voided'"],
    "filter recognition_date IS NOT NULL": ["recognition_dateisnotnull", "notrecognition_dateisnull"],
    "DAO filter recognition_month = %s": ["recognition_month=%s"],
    "upstream filter charge_Captured = TRUE": ["charge_captured=true"],
    "upstream filter is_deleted = FALSE": ["is_deleted=false"],
    "upstream filter settlement_type = 'CLEARED'": ["settlement_type='cleared'"],
    "upstream filter to_currency = 'USD'": ["to_currency='usd'"],
}
B_READ_FILES = [
    "app/api/handlers.py", "app/services/revenue_service.py", "app/repositories/fulfillment_repo.py",
    "models/marts/fact_order_fulfillment_revenue.sql", "models/marts/fact_subscription_ledger_revenue.sql",
    "models/staging/stg_stripe_charges.sql", "models/staging/stg_usage_settlements.sql",
    "models/staging/stg_fx_rates.sql", "models/schema.yml",
]


def tok(text: str) -> int:
    return len(ENC.encode(text, disallowed_special=()))


def run(cmd: list[str], cwd: Path, ok_codes=(0,)) -> str:
    p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=TIMEOUT, check=False)
    if p.returncode not in ok_codes:
        # grep returns 1 on no match, which is a legitimate result
        raise RuntimeError(f"{cmd} -> {p.returncode}\n{p.stderr[-500:]}")
    return p.stdout


class Env:
    def __init__(self, work: Path, cg_db: Path, dg_db: Path):
        self.work, self.cg_db, self.dg_db = work, cg_db, dg_db

    def clean(self, s: str) -> str:
        """Strip run-specific temp paths so tokens are reproducible."""
        s = s.replace(str(self.work.resolve()), "<REPO>").replace(str(self.work), "<REPO>")
        s = s.replace(str(self.cg_db), "<CG_DB>").replace(str(self.dg_db), "<DG_DB>")
        s = re.sub(r'"latency_ms":\s*[\d.]+', '"latency_ms":0', s)
        s = re.sub(r'"elapsed_ms":\s*[\d.]+', '"elapsed_ms":0', s)
        return s

    def _tool(self, exe: str, args: tuple[str, ...]) -> str:
        out = run([exe, *args], self.work)
        if not out.strip() and args[0] != "sync":
            raise RuntimeError(f"{exe} {args} produced empty output")
        if re.search(r"^(error|warning: no |no (symbol|match))", out, re.I | re.M):
            raise RuntimeError(f"{exe} {args} reported a problem:\n{out[:500]}")
        return self.clean(out)

    def cg(self, *args: str) -> str:
        return self._tool("codegraph-slicer", args)

    def dg(self, *args: str) -> str:
        return self._tool("datagraph-slicer", args)

    def read(self, rel: str) -> str:
        return f"=== {rel} ===\n" + (self.work / rel).read_text()


def norm(s: str) -> str:
    return re.sub(r"\s+", "", html.unescape(s).lower().replace('"', "'"))


def has_word(text: str, name: str) -> bool:
    return re.search(rf"(?<![A-Za-z0-9_]){re.escape(name)}(?![A-Za-z0-9_])", text, re.I) is not None


def score_a(ctx: str) -> dict:
    wh = [n for n in GT_WAREHOUSE if has_word(ctx, n)]
    code = [n for n in GT_CODE if has_word(ctx, n)]
    return {
        "tokens": tok(ctx),
        "warehouse_recall": f"{len(wh)}/{len(GT_WAREHOUSE)}",
        "code_recall": f"{len(code)}/{len(GT_CODE)}",
        "warehouse_found": len(wh), "code_found": len(code),
        "code_missed": [n for n in GT_CODE if n not in code],
        "warehouse_missed": [n for n in GT_WAREHOUSE if n not in wh],
        "unaffected_warehouse_named": [n for n in NOISE_WAREHOUSE if has_word(ctx, n)],
        "unaffected_code_named": [n for n in NOISE_CODE if has_word(ctx, n)],
        "dynamic_site_found": has_word(ctx, DYNAMIC_SITE),
    }


def score_b(ctx: str) -> dict:
    n = norm(ctx)
    present = {k: any(alt in n for alt in alts) for k, alts in GT_FACTS.items()}
    return {"tokens": tok(ctx), "facts": f"{sum(present.values())}/{len(GT_FACTS)}",
            "facts_found": sum(present.values()), "facts_missing": [k for k, v in present.items() if not v]}


def enclosing_functions(env: Env, lines: list[str]) -> list[str]:
    """Map grep hits (path:line:text) in app/*.py to `path:qualname` anchors via ast."""
    anchors: list[str] = []
    for ln in lines:
        path, lineno, _ = ln.split(":", 2)
        tree = ast.parse((env.work / path).read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef) and node.lineno <= int(lineno) <= (node.end_lineno or node.lineno):
                a = f"{path}:{node.name}"
                if a not in anchors:
                    anchors.append(a)
    return sorted(anchors)


# No fuzzy/substring greps: any pattern we pick here is chosen knowing the fixture, so every arm
# greps whole words only. The runtime-built table name (fetch_rollup chain) is an honest miss for all arms.
FUZZY: list[str] = []


def grep_lines(env: Env, args: list[str], target: str, scope: list[str]) -> list[str]:
    out = run(["grep", "-rnI", *args, "--exclude-dir=.git", "--exclude-dir=target", target, *scope],
              env.work, ok_codes=(0, 1))
    return sorted(ln[2:] if ln.startswith("./") else ln for ln in out.splitlines() if ln)


def grep_app(env: Env, terms: list[str]) -> list[str]:
    """What the paired/code arms run: grep -nw per term plus the fuzzy substring greps, over app/*.py."""
    hits: set[str] = set()
    for t in terms:
        hits.update(grep_lines(env, ["--include=*.py", "-w"], t, ["app"]))
    for f in FUZZY:
        hits.update(grep_lines(env, ["--include=*.py"], f, ["app"]))
    return sorted(hits)


def grep_read_iterative(env: Env) -> tuple[str, list[str], list[str]]:
    """(a2) grep -nw the target, read every matching file in full, then grep each new table/view name
    seen in those files (.sql stems) and each enclosing/caller function name (.py hits) until no new terms.
    Also the fuzzy substring greps once."""
    seen: set[str] = set()
    frontier = [TARGET]
    files: set[str] = set()
    grep_out: list[str] = []
    first = True
    while frontier:
        term = frontier.pop(0)
        if term in seen:
            continue
        seen.add(term)
        lines = grep_lines(env, ["-w"], term, ["."])
        if first:
            for f in FUZZY:
                lines += grep_lines(env, [], f, ["."])
            first = False
        grep_out += lines
        for ln in lines:
            path = ln.split(":", 1)[0]
            files.add(path)
            if path.endswith(".sql"):
                frontier.append(Path(path).stem)
        py = [ln for ln in lines if ln.split(":", 1)[0].endswith(".py")]
        frontier += [a.split(":")[1] for a in enclosing_functions(env, py)]
    ctx = "\n".join(sorted(set(grep_out))) + "\n" + "\n".join(env.read(f) for f in sorted(files))
    return ctx, sorted(files), sorted(seen)


def task_a(env: Env) -> dict:
    arms: dict[str, dict] = {}
    cgdb = str(env.cg_db)

    # (a) grep + read, single hop: only the target literal
    lines_a = grep_lines(env, ["-w"], TARGET, ["."])
    files = sorted({ln.split(":", 1)[0] for ln in lines_a})
    ctx_a = "\n".join(lines_a) + "\n" + "\n".join(env.read(f) for f in files)
    arms["a_grep_read_single_hop"] = {**score_a(ctx_a), "files_read": files}

    # (a2) grep + read, iterated on downstream names and callers
    ctx_a2, files2, terms2 = grep_read_iterative(env)
    arms["a2_grep_read_iterative"] = {**score_a(ctx_a2), "files_read": files2, "grep_terms": terms2}

    # (b) datagraph only (markdown stdout, same text an agent reads)
    impact = env.dg("impact", TARGET, "--db", str(env.dg_db), "--format", "markdown")
    arms["b_datagraph_only"] = score_a(impact)

    # (c) codegraph only: grep the table name (+ fuzzy), slice and impact the enclosing functions
    hits = grep_app(env, [TARGET])
    fn_c = enclosing_functions(env, hits)
    outline_c = env.cg("slice", "--db", cgdb, "--outline", "--format", "hybrid", *fn_c)
    imps_c = [env.cg("impact", a, "--db", cgdb, "--format", "markdown") for a in fn_c]
    ctx_c = "\n".join(["\n".join(hits), outline_c, *imps_c])
    arms["c_grep_plus_codegraph"] = {**score_a(ctx_c), "grep_hits": len(hits), "anchors": fn_c}

    # (d) paired: datagraph impact -> downstream marts -> grep those names -> outline slice
    m = re.search(r"downstream dbt marts\*\* \(([^)]*)\)", impact)
    if not m:
        raise RuntimeError("datagraph impact markdown has no 'downstream dbt marts (...)' line")
    downstream = [s.strip() for s in m.group(1).split(",")]
    terms = [TARGET, *downstream]
    hits_d = grep_app(env, terms)
    fn_d = enclosing_functions(env, hits_d)
    outline = env.cg("slice", "--db", cgdb, "--outline", "--format", "hybrid", *fn_d)
    ctx_d = "\n".join([impact, "\n".join(hits_d), outline])
    arms["d_paired"] = {**score_a(ctx_d), "grep_terms": terms, "grep_hits": len(hits_d), "anchors": fn_d}

    # (e) (d) + codegraph impact (transitive callers) on each enclosing function
    imps = [env.cg("impact", a, "--db", cgdb, "--format", "markdown") for a in fn_d]
    arms["e_paired_plus_impact"] = {**score_a(ctx_d + "\n" + "\n".join(imps)), "anchors": fn_d}
    return arms


def follow_chain(env: Env, callee_bodies: bool) -> tuple[list[str], str, list[str]]:
    """Slice the handler, then follow the app-layer callee (services/repositories) with one more slice
    per hop until a `marts.<table>` reference shows up in the output. Returns (slice outputs, table, anchors)."""
    outs: list[str] = []
    anchors: list[str] = []
    queue = [B_HANDLER]
    while queue and len(anchors) < 6:
        a = queue.pop(0)
        if a in anchors:
            continue
        anchors.append(a)
        extra = ["--include-callee-bodies"] if callee_bodies and a != B_HANDLER else []
        out = env.cg("slice", "--db", str(env.cg_db), "--format", "xml", *extra, a)
        outs.append(out)
        tables = sorted(set(re.findall(r"\bmarts\.(\w+)", out)))
        if tables:
            if len(tables) != 1:
                raise RuntimeError(f"ambiguous table references in slice of {a}: {tables}")
            return outs, tables[0], anchors
        dd = re.search(r"<downstream_dependencies>(.*?)</downstream_dependencies>", out, re.S)
        for sym, f in re.findall(r'<code_slice symbol="[^:"]+:([^"]+)" file="([^"]+)"', dd.group(1) if dd else ""):
            if f.startswith(("app/services/", "app/repositories/")):
                queue.append(f"{f}:{sym}")
    raise RuntimeError(f"no marts.<table> reference reached from {B_HANDLER}; visited {anchors}")


def derive_column(outs: list[str], table_sql_ctx: str) -> str:
    """Column the handler path reads: SELECTed in the DAO SQL and read as r["col"] in code."""
    sel = re.search(r"SELECT\s+(.*?)\s+FROM\s+marts\.", table_sql_ctx, re.S | re.I)
    if not sel:
        raise RuntimeError("no SELECT list found in DAO slice")
    cols = {c.strip().split()[-1] for c in sel.group(1).split(",")}
    read = set(re.findall(r'\[(?:&quot;|")(\w+)(?:&quot;|")\]', "\n".join(outs)))
    both = sorted(cols & read)
    if len(both) != 1:
        raise RuntimeError(f"cannot derive a unique column: selected={sorted(cols)} read={sorted(read)}")
    return both[0]


def task_b(env: Env) -> dict:
    arms: dict[str, dict] = {}
    ctx_a = "\n".join(env.read(f) for f in B_READ_FILES)
    arms["a_read_files"] = {**score_b(ctx_a), "files_read": B_READ_FILES}

    parts: dict[str, int] = {}
    for key, bodies in (("b_paired_chain", False), ("c_paired_chain_callee_bodies", True)):
        outs, table, anchors = follow_chain(env, bodies)
        column = derive_column(outs, outs[-1])
        dg = env.dg("slice", table, "--db", str(env.dg_db), "--format", "xml")
        flow = env.dg("flow", f"{table}.{column}", "--direction", "backward", "--db", str(env.dg_db))
        arms[key] = {**score_b("\n".join([*outs, dg, flow])), "anchors": anchors,
                     "derived_table": table, "derived_column": column}
        parts[key] = {"codegraph_slices": sum(tok(o) for o in outs), "datagraph_slice": tok(dg),
                      "datagraph_flow": tok(flow)}
    arms["x_parts_tokens"] = parts
    return arms


def grep_miss_report(env: Env) -> dict:
    """Honest grep miss: which GT code functions never mention any affected table by literal name."""
    names = [TARGET, "fact_order_fulfillment_revenue", "fact_erp_revenue_reconciliation"]
    out = run(["grep", "-rnE", "--include=*.py", "|".join(names), "app"], env.work, ok_codes=(0, 1))
    return {"literal_hits": len(out.splitlines()),
            "dynamic_site": "app/repositories/rollup_repo.py:fetch_rollup builds f'{schema}.{table}' with table = "
                            "f'fact_{kind}_ledger_revenue' in revenue_service.close_rollup; the literal "
                            f"'{TARGET}' never appears, so grep -w on the table name cannot find it; "
                            "no arm runs substring greps, so only arms that read whole files (a2) see that chain."}


def md_table(headers: list[str], rows: list[list]) -> str:
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="cdl_bench_"))
    try:
        work = tmp / "repo"
        shutil.copytree(FIXTURE, work, ignore=shutil.ignore_patterns("__pycache__", ".git"))
        genv = {**os.environ, "GIT_AUTHOR_NAME": "b", "GIT_AUTHOR_EMAIL": "b@b", "GIT_COMMITTER_NAME": "b",
                "GIT_COMMITTER_EMAIL": "b@b", "GIT_AUTHOR_DATE": "2026-01-01T00:00:00", "GIT_COMMITTER_DATE": "2026-01-01T00:00:00"}
        for c in (["git", "init", "-q"], ["git", "add", "-A"], ["git", "commit", "-qm", "fixture"]):
            subprocess.run(c, cwd=work, env=genv, check=True, capture_output=True, timeout=TIMEOUT)
        env = Env(work, tmp / "code.db", tmp / "data.db")
        env.cg("sync", ".", "--db", str(env.cg_db))
        env.dg("sync", ".", "--db", str(env.dg_db))

        a, b, miss = task_a(env), task_b(env), grep_miss_report(env)
        result = {"tokenizer": "tiktoken cl100k_base", "fixture": "examples/acme_app",
                  "ground_truth": {"warehouse_objects": len(GT_WAREHOUSE), "app_functions": len(GT_CODE),
                                   "answer_facts": len(GT_FACTS)},
                  "task_a": a, "task_b": b, "grep_miss": miss}
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    RESULTS.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")

    labels_a = {"a_grep_read_single_hop": "(a) grep -w target + read files (single hop)",
                "a2_grep_read_iterative": "(a2) grep + read, iterated on downstream names and callers",
                "b_datagraph_only": "(b) datagraph impact only",
                "c_grep_plus_codegraph": "(c) grep target, codegraph outline slice + impact (no datagraph)",
                "d_paired": "(d) paired (impact + grep -nw + outline slice)",
                "e_paired_plus_impact": "(e) extra: (d) + codegraph impact"}
    print("Tokenizer: tiktoken cl100k_base (run via `uv run --with tiktoken python benchmarks/run_code_data_link_bench.py`)\n")
    print(f"### Task A: data -> code blast radius of a revenue_usd change on {TARGET}\n")
    print(md_table(["Arm", "Context tokens", "Warehouse recall", "Code recall", "Unaffected objs named (wh/code)"],
                   [[labels_a[k], v["tokens"], v["warehouse_recall"], v["code_recall"],
                     f'{len(v["unaffected_warehouse_named"])}/{len(v["unaffected_code_named"])}'] for k, v in a.items()]))
    print(f"\n### Task B: code -> data, handler get_booking_trend ({len(GT_FACTS)} answer-bearing facts)\n")
    labels_b = {"a_read_files": "(a) read handler+service+DAO+model+upstream .sql+schema.yml",
                "b_paired_chain": "(b) paired: slice handler -> callee -> DAO, table/column derived, datagraph slice + flow",
                "c_paired_chain_callee_bodies": "(c) (b) with --include-callee-bodies on the callee hop"}
    print(md_table(["Arm", "Context tokens", "Facts present", "Missing"],
                   [[labels_b[k], b[k]["tokens"], b[k]["facts"], "; ".join(b[k]["facts_missing"]) or "-"] for k in labels_b]))
    print(f"\nGrep miss: {miss['dynamic_site']}")
    print(f"Results written to {RESULTS.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
