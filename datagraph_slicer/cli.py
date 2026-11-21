# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""CLI entrypoint for datagraph-slicer: sync, slice, flow, impact, delta, map, and route."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile

from . import __version__
from .catalog import load_schema_catalog, validate_target_identifier
from .delta import compute_data_delta
from .flow import trace_flow
from .impact import compute_impact
from .ingestor import DataGraphError
from .slicer import build_data_map, route_data_prompt, slice_semantic_context
from .store import DataGraphStore
from .validator import build_migration_slice, validate_cortex_yaml, validate_semantic_view_ddl

DEFAULT_DB_PATH = ".datagraph/graph.sqlite"


def _resolve_db_path(explicit_db: str | None) -> Path:
    if explicit_db:
        return Path(explicit_db)
    env_db = os.environ.get("DATAGRAPH_DB")
    if env_db:
        return Path(env_db)
    return Path(DEFAULT_DB_PATH)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="datagraph-slicer",
        description="Static data warehouse, dbt, and Snowflake Semantic View graph slicer.",
    )
    parser.add_argument("--version", action="version", version=f"datagraph-slicer {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    # 1. sync
    p_sync = sub.add_parser("sync", help="Index dbt project, SQL models, and Snowflake Semantic Views into SQLite")
    p_sync.add_argument("workspace", nargs="?", default=".", help="Path to dbt/warehouse workspace root (default: .)")
    p_sync.add_argument("--db", "--database", dest="db", default=None, help="SQLite database path")
    p_sync.add_argument("--revision", default=None, help="Optional git revision to index")
    p_sync.add_argument("--format", choices=("json", "markdown"), default="markdown")

    # 2. slice
    p_slice = sub.add_parser("slice", help="Emit bounded <semantic_slice> context for a metric, view, or table")
    p_slice.add_argument("anchors", nargs="*", help="Positional metric, view, or table anchors")
    p_slice.add_argument("--metric", action="append", default=[], help="Target semantic metric name (e.g. nrr)")
    p_slice.add_argument("--view", "--target-view", dest="view", action="append", default=[], help="Target Semantic View name")
    p_slice.add_argument("--table", action="append", default=[], help="Target dbt model or table name")
    p_slice.add_argument("--db", "--database", dest="db", default=None, help="SQLite database path")
    p_slice.add_argument("--max-tokens", type=int, default=800, help="Token budget for slice output (default: 800)")
    p_slice.add_argument("--purpose", choices=("default", "migration"), default="default", help="Emit a migration slice when --purpose migration is set")
    p_slice.add_argument("--format", choices=("xml", "json", "markdown"), default="xml")
    p_slice.add_argument("--include-dimensions", action="store_true", help="Include dimension definitions")
    p_slice.add_argument("--strict-anchors", action="store_true", help="Raise AmbiguousAnchorError when unqualified anchor matches multiple views/models")
    p_slice.add_argument("--snapshot", action="store_true", help="Read indexed snapshot without freshness check")

    # 3. flow
    p_flow = sub.add_parser("flow", help="Trace column-level CTE lineage or run comparative RCA between two marts/views")
    p_flow.add_argument("anchor", nargs="?", default=None, help="Optional positional metric/column anchor")
    p_flow.add_argument("--metric", default=None, help="Metric or column name to trace (e.g. revenue_usd)")
    p_flow.add_argument("--from", dest="from_target", default=None, help="Source mart or view (e.g. fact_order_fulfillment_revenue)")
    p_flow.add_argument("--to", dest="to_target", default=None, help="Target mart or view (e.g. SV_ERP_GL)")
    p_flow.add_argument("--direction", choices=("backward", "forward"), default="backward", help="Single-target lineage direction")
    p_flow.add_argument("--data-only", action="store_true", help="Exclude filter/join control gates in single-target flow")
    p_flow.add_argument("--db", "--database", dest="db", default=None, help="SQLite database path")
    p_flow.add_argument("--format", choices=("markdown", "json"), default="markdown")
    p_flow.add_argument("--snapshot", action="store_true", help="Read indexed snapshot without freshness check")

    # 4. impact
    p_impact = sub.add_parser("impact", help="Compute upstream dependencies and downstream blast radius")
    p_impact.add_argument("anchor", nargs="?", default=None, help="Positional table, view, or metric anchor")
    p_impact.add_argument("--table", default=None, help="Target table/model name (e.g. dbt_warehouse.fact_subscription_ledger_revenue)")
    p_impact.add_argument("--view", default=None, help="Target Semantic View name")
    p_impact.add_argument("--metric", default=None, help="Target metric name")
    p_impact.add_argument("--db", "--database", dest="db", default=None, help="SQLite database path")
    p_impact.add_argument("--max-depth", type=int, default=5)
    p_impact.add_argument("--max-nodes", type=int, default=200)
    p_impact.add_argument("--format", choices=("markdown", "json"), default="markdown")
    p_impact.add_argument("--snapshot", action="store_true", help="Read indexed snapshot without freshness check")

    # 5. delta
    p_delta = sub.add_parser("delta", help="Audit metric formula drift, grain changes, dropped filters, cycles, and PII exposure")
    p_delta.add_argument("--base-db", default=None, help="Base SQLite snapshot path")
    p_delta.add_argument("--head-db", default=None, help="Head SQLite snapshot path")
    p_delta.add_argument("--base", default=None, help="Base git revision (e.g. origin/master or origin/main)")
    p_delta.add_argument("--head", default=None, help="Head git revision (e.g. HEAD)")
    p_delta.add_argument("--workspace", default=".", help="Workspace root when using --base and --head git revisions")
    p_delta.add_argument(
        "--forbid-layer",
        nargs=2,
        action="append",
        metavar=("CONSUMER_LAYER", "PRODUCER_LAYER"),
        default=[],
        help="Forbid dependency from CONSUMER_LAYER to PRODUCER_LAYER (default: staging marts)",
    )
    p_delta.add_argument(
        "--fail-on",
        choices=("none", "breaking", "review"),
        default="none",
        help="Exit with code 1 when findings reach or exceed severity",
    )
    p_delta.add_argument("--format", choices=("markdown", "json"), default="markdown")

    # 6. map
    p_map = sub.add_parser("map", help="Compute PageRank centrality map over semantic views, marts, and measures")
    p_map.add_argument("--db", "--database", dest="db", default=None, help="SQLite database path")
    p_map.add_argument("--max-tokens", type=int, default=2000)
    p_map.add_argument("--format", choices=("markdown", "json"), default="markdown")
    p_map.add_argument("--snapshot", action="store_true")

    # 7. route
    p_route = sub.add_parser("route", help="Localize natural-language analytical prompt to semantic anchors in <25ms")
    p_route.add_argument("--db", "--database", dest="db", default=None, help="SQLite database path")
    p_route.add_argument("--prompt", required=True, help="Analytical or engineering task prompt")
    p_route.add_argument("--format", choices=("json", "markdown"), default="json")
    p_route.add_argument("--snapshot", action="store_true")

    # 8. validate
    p_val = sub.add_parser("validate", help="Offline Snowflake Semantic View compiler-rule & Cortex YAML validator")
    p_val.add_argument("files", nargs="*", help="Semantic View .sql or Cortex .yaml files to validate")
    p_val.add_argument("--semantic-view", action="append", default=[], help="Semantic View .sql file to validate")
    p_val.add_argument("--cortex-yaml", action="append", default=[], help="Cortex Analyst .yaml file to validate")
    p_val.add_argument("--db", "--database", dest="db", default=None, help="SQLite database path")
    p_val.add_argument("--require-predicate", action="append", default=[], help="Required row-eligibility predicate")
    p_val.add_argument("--schema-catalog", default=None, help="Explicit point-in-time physical column catalog (JSON)")
    p_val.add_argument("--target-database", default=None, help="Database for symbolic dbt AI asset target")
    p_val.add_argument("--target-schema", default=None, help="Schema for symbolic dbt AI asset target")
    p_val.add_argument("--allow-stale-catalog", action="store_true", help="Explicitly use a catalog over 24 hours old")
    p_val.add_argument("--format", choices=("json", "markdown"), default="markdown")

    # 9. scaffold
    p_scaf = sub.add_parser("scaffold", help="Emit <migration_slice> for migrating tables & legacy views to a Snowflake Semantic View")
    p_scaf.add_argument("--db", "--database", dest="db", default=None, help="SQLite database path")
    p_scaf.add_argument("--view", "--target-view", dest="view", default="SV_MIGRATED_ANALYTICS", help="Target Semantic View name")
    p_scaf.add_argument("--table", action="append", default=[], help="Optional physical table filter")
    p_scaf.add_argument("--format", choices=("xml", "json"), default="xml")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "sync":
            db_path = _resolve_db_path(args.db)
            with DataGraphStore(db_path, read_only=False) as store:
                summary = store.sync(args.workspace, revision=args.revision)
            if args.format == "json":
                print(json.dumps(summary, indent=2))
            else:
                counts = summary["node_counts_by_kind"]
                print(
                    f"Synced `{summary['project']}` into `{db_path}` in {summary['elapsed_ms']} ms "
                    f"({summary['files_indexed']} files, {summary['nodes_indexed']} nodes, "
                    f"{summary['edges_indexed']} edges, {summary['verified_queries_indexed']} verified queries: "
                    f"{counts.get('model', 0)} models, {counts.get('semantic_view', 0)} semantic views, "
                    f"{counts.get('measure', 0)} measures, {counts.get('exposure', 0)} exposures)."
                )
            return 0

        if args.command == "slice":
            db_path = _resolve_db_path(args.db)
            if args.purpose == "migration":
                with DataGraphStore(db_path, read_only=True) as store:
                    target_view = args.view[0] if args.view else "SV_MIGRATED_ANALYTICS"
                    res = build_migration_slice(
                        store,
                        target_view=target_view,
                        target_tables=args.table or None,
                        fmt="json" if args.format == "json" else "xml",
                    )
                print(res["rendered"])
                return 0
            targets = [
                *[f"metric:{m}" for m in args.metric],
                *[f"view:{v}" for v in args.view],
                *[f"table:{t}" for t in args.table],
                *args.anchors,
            ]
            if not targets:
                raise DataGraphError("slice requires at least one --metric, --view, --table, or positional anchor")
            with DataGraphStore(db_path, read_only=True) as store:
                res = slice_semantic_context(
                    store,
                    targets,
                    max_tokens=args.max_tokens,
                    fmt=args.format,
                    include_dimensions=args.include_dimensions,
                    strict_anchors=args.strict_anchors,
                    check_freshness=not args.snapshot,
                )
            print(res["rendered"])
            return 0

        if args.command == "flow":
            db_path = _resolve_db_path(args.db)
            metric = args.metric or args.anchor
            if not metric:
                raise DataGraphError("flow requires --metric <name> or a positional anchor")
            with DataGraphStore(db_path, read_only=True) as store:
                res = trace_flow(
                    store,
                    metric=metric,
                    from_target=args.from_target,
                    to_target=args.to_target,
                    direction=args.direction,
                    data_only=args.data_only,
                    fmt=args.format,
                    check_freshness=not args.snapshot,
                )
            print(res["rendered"])
            return 0

        if args.command == "impact":
            db_path = _resolve_db_path(args.db)
            target = args.table or args.view or args.metric or args.anchor
            if not target:
                raise DataGraphError("impact requires --table, --view, --metric, or a positional anchor")
            with DataGraphStore(db_path, read_only=True) as store:
                res = compute_impact(
                    store,
                    target,
                    max_depth=args.max_depth,
                    max_nodes=args.max_nodes,
                    fmt=args.format,
                    check_freshness=not args.snapshot,
                )
            print(res["rendered"])
            return 0

        if args.command == "delta":
            rules = tuple((r[0], r[1]) for r in args.forbid_layer) or (("staging", "marts"),)
            if args.base_db and args.head_db:
                with (
                    DataGraphStore(args.base_db, read_only=True) as base_store,
                    DataGraphStore(args.head_db, read_only=True) as head_store,
                ):
                    res = compute_data_delta(base_store, head_store, forbid_layer_rules=rules, fmt=args.format)
            elif args.base and args.head:
                with tempfile.TemporaryDirectory() as tmpdir:
                    base_db = Path(tmpdir) / "base.sqlite"
                    head_db = Path(tmpdir) / "head.sqlite"
                    with (
                        DataGraphStore(base_db, read_only=False) as base_store,
                        DataGraphStore(head_db, read_only=False) as head_store,
                    ):
                        base_store.sync(args.workspace, revision=args.base)
                        head_root_rev = None if args.head == "WORKING_TREE" else args.head
                        head_store.sync(args.workspace, revision=head_root_rev)
                        res = compute_data_delta(base_store, head_store, forbid_layer_rules=rules, fmt=args.format)
            else:
                raise DataGraphError("delta requires either (--base-db and --head-db) or (--base and --head)")

            print(res["rendered"])
            if args.fail_on == "breaking" and res["max_severity"] == "breaking":
                return 1
            if args.fail_on == "review" and res["max_severity"] in {"breaking", "review"}:
                return 1
            return 0

        if args.command == "map":
            db_path = _resolve_db_path(args.db)
            with DataGraphStore(db_path, read_only=True) as store:
                res = build_data_map(
                    store,
                    max_tokens=args.max_tokens,
                    fmt=args.format,
                    check_freshness=not args.snapshot,
                )
            if args.format == "json":
                print(json.dumps(res, indent=2))
            else:
                lines = [f"# DataGraph Warehouse Map (tokens: ~{res['tokens']})"]
                for item in res["items"]:
                    lines.append(
                        f"- `{item['node_id']}` ({item['kind']}, domain=`{item['domain']}`, "
                        f"grain=`{item['grain']}`, rank={item['score']})"
                    )
                print("\n".join(lines))
            return 0

        if args.command == "route":
            db_path = _resolve_db_path(args.db)
            with DataGraphStore(db_path, read_only=True) as store:
                res = route_data_prompt(store, args.prompt, check_freshness=not args.snapshot)
            if args.format == "json":
                print(json.dumps(res, indent=2))
            else:
                print(
                    f"Resolved anchors: {', '.join(res['resolved_anchors'])}\n"
                    f"Recommended command: `{res['recommended_command']}`"
                )
            return 0

        if args.command == "scaffold":
            db_path = _resolve_db_path(args.db)
            with DataGraphStore(db_path, read_only=True) as store:
                res = build_migration_slice(
                    store,
                    target_view=args.view,
                    target_tables=args.table or None,
                    fmt=args.format,
                )
            print(res["rendered"])
            return 0

        if args.command == "validate":
            db_path = _resolve_db_path(args.db)
            if bool(args.target_database) != bool(args.target_schema):
                raise DataGraphError("--target-database and --target-schema must be provided together")
            if args.allow_stale_catalog and not args.schema_catalog:
                raise DataGraphError("--allow-stale-catalog requires --schema-catalog")
            catalog = load_schema_catalog(args.schema_catalog, allow_stale=args.allow_stale_catalog) if args.schema_catalog else None
            target_db = validate_target_identifier(args.target_database) if args.target_database else None
            target_schema = validate_target_identifier(args.target_schema) if args.target_schema else None
            target_files = [*args.files, *args.semantic_view, *args.cortex_yaml]
            if not target_files:
                raise DataGraphError("validate requires at least one Semantic View .sql or Cortex .yaml file")
            all_diags: list[dict[str, str]] = []
            all_valid = True
            with DataGraphStore(db_path, read_only=True) as store:
                for fpath in target_files:
                    p = Path(fpath)
                    if not p.is_file():
                        raise DataGraphError(f"file not found: {fpath}")
                    raw_text = p.read_text(encoding="utf-8")
                    if p.suffix.lower() in {".yml", ".yaml"}:
                        r = validate_cortex_yaml(store, raw_text, file_path=fpath)
                    else:
                        r = validate_semantic_view_ddl(
                            store,
                            raw_text,
                            file_path=fpath,
                            required_predicates=args.require_predicate or None,
                            schema_catalog=catalog,
                            target_database=target_db,
                            target_schema=target_schema,
                        )
                    if not r["valid"]:
                        all_valid = False
                    all_diags.extend(r["diagnostics"])
            if args.format == "json":
                print(json.dumps({"valid": all_valid, "diagnostics": all_diags}, indent=2))
            else:
                if all_valid and not all_diags:
                    print("Validation PASSED (0 diagnostics).")
                else:
                    for d in all_diags:
                        print(f"[{d['severity'].upper()}] {d['code']} ({d['file_path']}): {d['message']}")
            return 0 if all_valid else 1

    except DataGraphError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0
