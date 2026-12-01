import json
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from datagraph_slicer.catalog import load_schema_catalog
from datagraph_slicer.ingestor import DataGraphError, StaleSnapshotError, parse_semantic_view_sql, semantic_view_statements
from datagraph_slicer.store import DataGraphStore
from datagraph_slicer.validator import validate_semantic_view_ddl


class Regressions(unittest.TestCase):
    def test_catalog_exact_match_wildcard_and_static_target(self):
        sql = """{% set loc = ai_assets_location('GDWH', 'AI_ASSETS') %}
        {% set helper = loc[0] ~ '.' ~ loc[1] ~ '.VW_INPUT' %}
        create view {{ helper }} as select * from raw;
        create semantic view {{ loc[0] }}.{{ loc[1] }}.SV_TEST
        tables (t as {{ helper }} primary key (id))
        facts (t.good as amount, t.bad as definitely_missing)
        metrics (t.total as sum(t.good));"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "test.sql").write_text(sql)
            catalog_path = root / "catalog.json"
            catalog_path.write_text(json.dumps({"schema_version": 1, "complete": True, "source": "fixture", "captured_at": datetime.now(timezone.utc).isoformat(), "relations": {"GDWH.AI_ASSETS.VW_INPUT": ["ID", "AMOUNT"]}}))
            catalog = load_schema_catalog(catalog_path)
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                result = validate_semantic_view_ddl(store, sql, schema_catalog=catalog, target_database="GDWH", target_schema="AI_ASSETS")
                self.assertIn("SV_CATALOG_SNAPSHOT", [d["code"] for d in result["diagnostics"]])
                self.assertNotIn("SV_INCOMPLETE_COLUMNS", [d["code"] for d in result["diagnostics"]])
                errors = [d["message"] for d in result["diagnostics"] if d["code"] == "SV_UNKNOWN_COLUMN"]
                self.assertTrue(any("definitely_missing" in m for m in errors))
                wrong = validate_semantic_view_ddl(store, sql, schema_catalog=catalog, target_database="OTHER", target_schema="AI_ASSETS")
                self.assertIn("SV_CATALOG_MISSING", [d["code"] for d in wrong["diagnostics"]])
                self.assertNotIn("SV_UNKNOWN_COLUMN", [d["code"] for d in wrong["diagnostics"]])
            finally:
                store.close()

    def test_catalog_rejects_bad_or_stale_snapshots(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "catalog.json"
            data = {"schema_version": 1, "complete": True, "source": "fixture", "captured_at": (datetime.now(timezone.utc) - timedelta(days=2)).isoformat(), "relations": {"DB.SC.TABLE": ["ID"]}}
            path.write_text(json.dumps(data))
            with self.assertRaises(DataGraphError):
                load_schema_catalog(path)
            self.assertTrue(load_schema_catalog(path, allow_stale=True)["stale"])
            data["captured_at"] = datetime.now(timezone.utc).isoformat()
            data["relations"] = {"TABLE": ["ID"]}
            path.write_text(json.dumps(data))
            with self.assertRaises(DataGraphError):
                load_schema_catalog(path)
            path.write_text('{"schema_version": 1, "schema_version": 1}')
            with self.assertRaises(DataGraphError):
                load_schema_catalog(path)

    def test_templated_semantic_view_in_multi_statement_file(self):
        sql = """{{ config(materialized='raw_sql') }}
        {% set loc = ai_assets_location('GDWH', 'AI_ASSETS') %}
        {% set target_db = loc[0] %}{% set target_schema = loc[1] %}
        {% set helper = target_db ~ '.' ~ target_schema ~ '.VW_INPUT' %}
        create or replace view {{ helper }} as select * from actual where status = 'ok';
        ;;; grant select on view {{ helper }} to role READER;
        -- create semantic view NOT_REAL tables (x as bogus);
        create or replace semantic view {{ target_db }}.{{ target_schema }}.SV_TEST
        tables (t as {{ helper }} primary key (id))
        facts (t.amount as amount)
        metrics (t.total as sum(t.amount) comment='a ; WHERE is harmless');
        ;;; grant usage on semantic view {{ target_db }}.{{ target_schema }}.SV_TEST to role READER;
        """
        statements, mode = semantic_view_statements(sql)
        self.assertEqual(mode, "rendered")
        self.assertEqual(len(statements), 1)
        view, children, _, _ = parse_semantic_view_sql("sv.sql", sql)
        self.assertEqual(view.name, "SV_TEST")
        self.assertEqual(view.metadata["table_aliases"]["t"]["table"], "VW_INPUT")
        self.assertTrue(any(n.name.lower() == "total" for n in children))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "sv.sql").write_text(sql)
            (root / "VW_INPUT.sql").write_text("select 1 as id, 10 as amount")
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                self.assertEqual(len(store.rows("SELECT * FROM nodes WHERE node_id = 'semantic_view:SV_TEST'")), 1)
                result = validate_semantic_view_ddl(store, sql)
                codes = [d["code"] for d in result["diagnostics"]]
                self.assertIn("SV_STATIC_TEMPLATE", codes)
                self.assertNotIn("SV_INVALID_TOP_LEVEL_WHERE", codes)
                self.assertNotIn("SV_SYNTAX_ERROR", codes)
            finally:
                store.close()

    def test_multiple_and_opaque_semantic_views(self):
        multi = "create semantic view A tables (x as t); create semantic view B tables (y as u);"
        self.assertEqual(len(semantic_view_statements(multi)[0]), 2)
        opaque = "{% set x = unknown_macro() %} create semantic view {{ x }}.V tables (x as t);"
        self.assertEqual(semantic_view_statements(opaque), ([], "opaque"))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "views.sql").write_text(multi)
            (root / "opaque.sql").write_text(opaque)
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                self.assertEqual(len(store.rows("SELECT * FROM nodes WHERE kind = 'semantic_view'")), 2)
                for sql, code in ((multi, "SV_MULTIPLE_STATEMENTS"), (opaque, "SV_OPAQUE_TEMPLATE")):
                    result = validate_semantic_view_ddl(store, sql)
                    self.assertFalse(result["valid"])
                    self.assertIn(code, [d["code"] for d in result["diagnostics"]])
            finally:
                store.close()

    def test_multi_table_grain_and_extractor_upgrade(self):
        sql = "create semantic view V tables (a as A primary key (a_id), b as B primary key (b_id)) metrics (b.total as sum(b.amount));"
        view, children, _, _ = parse_semantic_view_sql("v.sql", sql)
        self.assertEqual(view.grain, "")
        self.assertEqual(next(n.grain for n in children if n.name == "total"), "")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "v.sql").write_text(sql)
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                store.db.execute("DELETE FROM meta WHERE key = 'extraction_version'")
                store.db.commit()
                with self.assertRaises(StaleSnapshotError):
                    store.verify_freshness()
                self.assertFalse(store.sync(root)["incremental_noop"])
            finally:
                store.close()

    def test_helper_views_lineage_and_incomplete_wildcards(self):
        sql = """{% set loc = ai_assets_location('GDWH', 'AI_ASSETS') %}
        {% set helper = loc[0] ~ '.' ~ loc[1] ~ '.VW_HELPER' %}
        {% set direct = loc[0] ~ '.' ~ loc[1] ~ '.VW_DIRECT' %}
        create or replace view {{ helper }} as select 1 as id, raw.* from {{ ref('raw') }} raw;
        ;;; create or replace view {{ direct }} as select id, amount from {{ ref('raw') }};
        ;;; create or replace semantic view {{ loc[0] }}.{{ loc[1] }}.SV_TEST
        tables (h as {{ helper }} primary key (id), d as {{ direct }} primary key (id))
        facts (h.a as source_amount, h.m as maybe_from_star, d.good as amount, d.bad as missing)
        metrics (h.total as sum(h.a));
        """
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "raw.sql").write_text("select 1 as source_amount, 2 as amount, 3 as id")
            (root / "semantic.sql").write_text(sql)
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                helper = store.get_node("model:VW_HELPER")
                direct = store.get_node("model:VW_DIRECT")
                self.assertTrue(helper.metadata["helper_view"])
                self.assertFalse(helper.metadata["schema_complete"])
                self.assertTrue(direct.metadata["schema_complete"])
                dependencies = {(r["source_id"], r["target_id"]) for r in store.rows("SELECT source_id, target_id FROM edges WHERE kind = 'DEPENDS_ON'")}
                self.assertIn(("model:raw", "model:VW_HELPER"), dependencies)
                self.assertIn(("model:VW_HELPER", "semantic_view:SV_TEST"), dependencies)
                result = validate_semantic_view_ddl(store, sql)
                diagnostics = result["diagnostics"]
                self.assertTrue(any(d["code"] == "SV_INCOMPLETE_COLUMNS" for d in diagnostics))
                errors = [d["message"] for d in diagnostics if d["code"] == "SV_UNKNOWN_COLUMN"]
                self.assertTrue(any("missing" in msg for msg in errors))
                self.assertFalse(any("maybe_from_star" in msg for msg in errors))
                self.assertFalse(any("source_amount" in msg for msg in errors))
                self.assertFalse(any(d["code"] == "SV_UNKNOWN_TABLE" for d in diagnostics))
            finally:
                store.close()

    def test_helper_name_collision_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "vw_same.sql").write_text("select 1 as existing")
            (root / "semantic.sql").write_text("create view db.s.vw_same as select 2 as other; create semantic view V tables (t as db.s.vw_same);")
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                self.assertFalse(store.get_node("model:vw_same").metadata.get("helper_view", False))
                self.assertTrue(any(r["code"] == "SV_HELPER_NAME_COLLISION" for r in store.rows("SELECT code FROM diagnostics")))
            finally:
                store.close()

    def test_opaque_model_declared_schema_does_not_prove_absence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "input.sql").write_text("select 1 as one {{ unknown_macro() }}")
            (root / "schema.yml").write_text("version: 2\nmodels:\n  - name: input\n    columns:\n      - name: declared_id\n")
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                result = validate_semantic_view_ddl(store, "create semantic view V tables (i as input primary key (declared_id)) facts (i.f as perhaps_present);")
                self.assertIn("SV_INCOMPLETE_COLUMNS", [d["code"] for d in result["diagnostics"]])
                self.assertNotIn("SV_UNKNOWN_COLUMN", [d["code"] for d in result["diagnostics"]])
            finally:
                store.close()

    def test_skip_dir_pruning_fuzzy_hints_outline_and_recommend_workflow(self):
        import contextlib
        import io
        from datagraph_slicer.cli import main as cli_main
        from datagraph_slicer.ingestor import AnchorNotFoundError
        from datagraph_slicer.slicer import build_data_map, slice_semantic_context
        from datagraph_slicer.store import _scan_workspace_blobs

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "node_modules" / "pkg").mkdir(parents=True)
            (root / "node_modules" / "pkg" / "ignored.sql").write_text("select 999")
            (root / "dbt_packages" / "dep").mkdir(parents=True)
            (root / "dbt_packages" / "dep" / "ignored2.sql").write_text("select 888")
            (root / "models").mkdir()
            (root / "models" / "fact_revenue.sql").write_text("select 1 as revenue_usd")

            blobs = _scan_workspace_blobs(root)
            self.assertEqual(list(blobs.keys()), ["models/fact_revenue.sql"])

            db_path = root / "graph.sqlite"
            store = DataGraphStore(db_path)
            try:
                store.sync(root)
                with self.assertRaises(AnchorNotFoundError) as ctx:
                    store.resolve_anchor("fact_revene")
                self.assertTrue(any("fact_revenue" in h for h in ctx.exception.hints))

                outline_res = slice_semantic_context(store, ["fact_revenue"], outline=True, fmt="xml")
                self.assertNotIn("<sql_definition>", outline_res["rendered"])

                map_res = build_data_map(store, recommend_workflow=True)
                self.assertIn("workflow_recommendation", map_res)
                self.assertEqual(map_res["workflow_recommendation"]["mode"], "map_then_read")
                self.assertTrue(map_res["workflow_recommendation"]["bypass_slicer"])
            finally:
                store.close()

            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = cli_main(["slice", "--db", str(db_path), "--max-tokens", "5", "fact_revenue"])
            self.assertEqual(rc, 2)
            self.assertIn("rerun: datagraph-slicer slice", err.getvalue())
            self.assertIn("--max-tokens", err.getvalue())

    def test_route_confidence_sqlglot_capture_scope_and_incremental_cache(self):
        import contextlib
        import io
        from unittest.mock import patch
        from datagraph_slicer import ingestor
        from datagraph_slicer.slicer import route_data_prompt

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "proj_a" / "models").mkdir(parents=True)
            (root / "proj_b" / "models").mkdir(parents=True)
            (root / "proj_a" / "dbt_project.yml").write_text("name: proj_a\n")
            (root / "proj_b" / "dbt_project.yml").write_text("name: proj_b\n")
            (root / "proj_a" / "models" / "alpha_orders.sql").write_text("select 1 as n, 10 as order_total")
            (root / "proj_a" / "models" / "grant_stmt.sql").write_text("GRANT SELECT ON TABLE x TO ROLE y")
            (root / "proj_b" / "models" / "beta_events.sql").write_text("select 2 as event_id")

            db_path = root / "graph.sqlite"
            store = DataGraphStore(db_path)
            stderr_buf = io.StringIO()
            try:
                with contextlib.redirect_stderr(stderr_buf):
                    summary = store.sync(root, scope=["proj_a"])
                self.assertEqual(summary["project"], "proj_a")
                self.assertIsNotNone(store.get_node("model:alpha_orders"))
                self.assertIsNone(store.get_node("model:beta_events"))
                self.assertNotIn("Falling back to parsing as a 'Command'", stderr_buf.getvalue())

                # Unrelated prompt containing 'n' must not route to 1-char column 'n'
                r_miss = route_data_prompt(store, "something completely unrelated")
                self.assertEqual(r_miss["mode"], "view_fallback")
                self.assertEqual(r_miss["resolved_anchors"], [])

                # Edit one file and verify unchanged file uses file_cache (not re-parsed)
                (root / "proj_a" / "models" / "gamma_new.sql").write_text("select 3 as gamma_id")
                orig_parse = ingestor.parse_sql_model_ast
                parsed_models: list[str] = []

                def _spy_parse(*args, **kwargs):
                    parsed_models.append(kwargs.get("model_name") or args[1])
                    return orig_parse(*args, **kwargs)

                with patch.object(ingestor, "parse_sql_model_ast", side_effect=_spy_parse):
                    store.sync(root, scope=["proj_a"])
                self.assertIn("gamma_new", parsed_models)
                self.assertNotIn("alpha_orders", parsed_models)
            finally:
                store.close()

    def test_lazy_local_and_github_cli_provider_slicing(self):
        import hashlib
        import json
        from unittest.mock import patch
        from datagraph_slicer.lazy_slicer import lazy_slice_data_graph
        from datagraph_slicer.source_provider import GitHubCliProvider, NoOpCache, parse_github_repo

        self.assertEqual(parse_github_repo("https://github.com/org/repo.git"), ("org", "repo"))

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "models").mkdir()
            (root / "models" / "stg_orders.sql").write_text("select 1 as order_id, 10 as amount")
            (root / "models" / "fct_orders.sql").write_text("select order_id, amount from {{ ref('stg_orders') }}")
            res = lazy_slice_data_graph(["fct_orders"], root=root, no_callers=True, fmt="xml")
            self.assertEqual(res["coverage"]["provider"], "local")
            self.assertEqual(res["coverage"]["explored_files"], 2)
            self.assertIn("stg_orders", res["rendered"])

        # Mocked GitHubCliProvider test (tree + batched graphql blob + gh search code)
        sql_bytes = b"select 1 as order_id, 25 as revenue_usd"
        git_sha = hashlib.sha1(f"blob {len(sql_bytes)}\0".encode("ascii") + sql_bytes).hexdigest()
        head_sha = "a" * 40

        def _fake_run_gh(self, args):
            if args[:2] == ["api", f"repos/acme/warehouse/commits/HEAD"]:
                return head_sha
            if args[:2] == ["api", f"repos/acme/warehouse/git/trees/{head_sha}?recursive=1"]:
                return json.dumps({
                    "truncated": False,
                    "tree": [{"type": "blob", "path": "models/fct_rev.sql", "sha": git_sha}],
                })
            if args[:2] == ["api", "graphql"]:
                return json.dumps({
                    "data": {
                        "repository": {
                            "f0": {"text": sql_bytes.decode("utf-8"), "byteSize": len(sql_bytes), "isBinary": False}
                        }
                    }
                })
            if args[:2] == ["search", "code"]:
                return json.dumps([{"path": "models/fct_rev.sql"}])
            raise AssertionError(f"unexpected gh args: {args}")

        with patch.object(GitHubCliProvider, "_run_gh", _fake_run_gh):
            gh_res = lazy_slice_data_graph(
                ["fct_rev"],
                repo="acme/warehouse",
                ref="HEAD",
                no_cache=True,
                fmt="json",
            )
            self.assertEqual(gh_res["coverage"]["provider"], "github_cli")
            self.assertEqual(gh_res["coverage"]["repo"], "acme/warehouse")
            self.assertEqual(gh_res["coverage"]["commit"], head_sha)
            self.assertIn("revenue_usd", gh_res["rendered"])

    def test_mysql_dialect_indexes_alter_replay_and_unindexed_fk(self):
        from datagraph_slicer.slicer import slice_semantic_context

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "001_init.sql").write_text(
                """
                CREATE TABLE `users` (
                  `id` bigint NOT NULL AUTO_INCREMENT,
                  `email` varchar(255) NOT NULL,
                  PRIMARY KEY (`id`),
                  UNIQUE KEY `uq_users_email` (`email`)
                ) ENGINE=InnoDB;

                CREATE TABLE `orders` (
                  `id` bigint NOT NULL AUTO_INCREMENT,
                  `user_id` bigint NOT NULL,
                  `legacy_col` varchar(32),
                  PRIMARY KEY (`id`),
                  CONSTRAINT `fk_orders_user` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) ON DELETE CASCADE
                ) ENGINE=InnoDB;
                """
            )
            (root / "002_alter.sql").write_text(
                """
                ALTER TABLE `orders`
                  ADD COLUMN `status` varchar(32) NOT NULL,
                  DROP COLUMN `legacy_col`;
                """
            )

            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root, dialect="mysql")
                orders = store.get_node("model:orders")
                self.assertIsNotNone(orders)
                self.assertEqual(orders.metadata["dialect"], "mysql")
                self.assertIsNone(store.get_node("col:orders.legacy_col"))
                self.assertIsNotNone(store.get_node("col:orders.status"))
                self.assertEqual(orders.metadata["foreign_keys"][0]["on_delete"], "CASCADE")

                diags = [d["code"] for d in store.list_diagnostics()]
                self.assertIn("MYSQL_UNINDEXED_FK", diags)

                sl_users = slice_semantic_context(store, ["users"], max_tokens=2000, fmt="xml")
                self.assertIn('<index name="uq_users_email" columns="email" unique="true" />', sl_users["rendered"])

                sl_orders = slice_semantic_context(store, ["orders"], max_tokens=2000, fmt="xml")
                self.assertIn("<unindexed_foreign_keys>", sl_orders["rendered"])
                self.assertIn("MySQL OLTP table", sl_orders["rendered"])
                self.assertNotIn("<verified_queries>", sl_orders["rendered"])
                self.assertNotIn("dbt_warehouse.", sl_orders["rendered"])
            finally:
                store.close()

    def test_wide_upstream_columns_capped_and_empty_verified_queries_omitted(self):
        from datagraph_slicer.slicer import slice_semantic_context

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cols_sql = ", ".join(f"col_{i}" for i in range(1, 21))
            (root / "wide_base.sql").write_text(
                f"select 1 as id, {cols_sql} from raw_src"
            )
            (root / "downstream_mart.sql").write_text(
                "select id, col_1 from {{ ref('wide_base') }}"
            )
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                sl = slice_semantic_context(store, ["downstream_mart"], max_tokens=2000, fmt="xml")
                rendered = sl["rendered"]
                self.assertIn("(+9 more)", rendered)
                self.assertNotIn("<verified_queries>", rendered)
            finally:
                store.close()

    def test_lazy_root_resolves_cross_directory_sources_yml(self):
        from datagraph_slicer.lazy_slicer import lazy_slice_data_graph

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "dbt_project.yml").write_text("name: warehouse\n")
            (root / "models" / "sources").mkdir(parents=True)
            (root / "models" / "sources" / "sources.yml").write_text(
                """
version: 2
sources:
  - name: raw_audit
    tables:
      - name: login_history
        columns:
          - name: event_id
          - name: user_name
"""
            )
            (root / "models" / "marts").mkdir(parents=True)
            (root / "models" / "marts" / "unrelated_history.sql").write_text(
                "select 1 as query_id, 'x' as query_text"
            )
            (root / "models" / "marts" / "audit_logins.sql").write_text(
                "select event_id, user_name from {{ source('raw_audit', 'login_history') }}"
            )

            res = lazy_slice_data_graph(["audit_logins"], root=root, no_callers=True, max_tokens=2000, fmt="xml")
            self.assertIn("models/sources/sources.yml", res["rendered"])

    def test_upstream_dependency_flags_fanout_risk_when_grain_differs(self):
        from datagraph_slicer.slicer import slice_semantic_context

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "schema.yml").write_text(
                """
version: 2
models:
  - name: orders
    columns:
      - name: order_id
        tests: [unique, not_null]
      - name: customer_id
  - name: customer_summary
    columns:
      - name: customer_id
        tests: [unique, not_null]
  - name: customer_joined
    columns:
      - name: customer_id
        tests: [unique, not_null]
"""
            )
            (root / "orders.sql").write_text("select 1 as order_id, 10 as customer_id")
            (root / "customer_summary.sql").write_text(
                "select o.customer_id, count(*) as order_cnt from {{ ref('orders') }} o group by 1"
            )
            (root / "customer_joined.sql").write_text(
                "select c.customer_id, o.order_id from {{ ref('customer_summary') }} c left join {{ ref('orders') }} o on c.customer_id = o.customer_id"
            )
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                sl_agg = slice_semantic_context(store, ["customer_summary"], max_tokens=2000, fmt="xml")
                self.assertIn('grain_change="aggregated"', sl_agg["rendered"])
                self.assertNotIn('fan_out_risk="true"', sl_agg["rendered"])

                sl_join = slice_semantic_context(store, ["customer_joined"], max_tokens=2000, fmt="xml")
                self.assertIn('fan_out_risk="true"', sl_join["rendered"])
            finally:
                store.close()

    def test_cte_scope_decoupled_from_sql_filters_and_lossless_hybrid(self):
        from datagraph_slicer.slicer import render_slice_output, slice_semantic_context

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "m1.sql").write_text("with branch_a as (select id from raw_tbl where kind = 'A') select id from branch_a")
            (root / "m2.sql").write_text("with renamed_a as (select id from raw_tbl where kind = 'A') select id from renamed_a")
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                n1 = store.get_node("model:m1")
                n2 = store.get_node("model:m2")
                self.assertEqual(n1.filters, n2.filters)
                self.assertEqual(n1.filters, ("kind = 'A'",))
                sl = slice_semantic_context(store, ["m1"], max_tokens=2000, fmt="xml")
                self.assertIn("[branch_a] kind = 'A'", sl["rendered"])
            finally:
                store.close()

        # Lossless + XML-escaped hybrid column rendering when both type and expr exist
        payload = {
            "metric": "m",
            "domain": "marts",
            "target_measure": {"name": "m", "grain": "id", "formula": "TABLE m (1 columns)"},
            "columns": [{"name": "net", "type": "NUMBER", "expr": "CASE WHEN x < 0 THEN 0 ELSE gross - tax END"}],
            "upstream_dependencies": {"views": [], "tables": []},
        }
        hyb = render_slice_output(payload, fmt="hybrid", max_tokens=2000)
        self.assertIn("net: NUMBER = CASE WHEN x &lt; 0 THEN 0 ELSE gross - tax END", hyb)

    def test_wide_upstream_prioritizes_referenced_columns(self):
        from datagraph_slicer.slicer import slice_semantic_context

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cols_sql = ", ".join(f"col_{i}" for i in range(1, 26))
            (root / "wide_src.sql").write_text(f"select 1 as id, {cols_sql} from raw_tbl")
            (root / "consumer.sql").write_text("select id, col_22 from {{ ref('wide_src') }}")
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                sl = slice_semantic_context(store, ["consumer"], max_tokens=2000, fmt="xml")
                up_cols_str = sl["upstream_dependencies"]["tables"][0]["columns"]
                self.assertIn("col_22", up_cols_str)
            finally:
                store.close()

    def test_cte_filters_are_scoped_in_model_critical_invariant(self):
        from datagraph_slicer.slicer import slice_semantic_context

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "branched.sql").write_text(
                """
                with branch_a as (
                    select id from raw_tbl where kind = 'A'
                ),
                branch_b as (
                    select id from raw_tbl where NOT kind = 'A'
                )
                select id from branch_a
                union all
                select id from branch_b
                """
            )
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root)
                sl = slice_semantic_context(store, ["branched"], max_tokens=2000, fmt="xml")
                self.assertIn("[branch_a]", sl["rendered"])
                self.assertIn("[branch_b]", sl["rendered"])
            finally:
                store.close()

    def test_hybrid_format_compacts_columns_and_indexes(self):
        from datagraph_slicer.slicer import slice_semantic_context

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "schema.sql").write_text(
                """
                CREATE TABLE users (
                  id bigint NOT NULL,
                  email varchar(255) NOT NULL,
                  PRIMARY KEY (id),
                  UNIQUE KEY uq_email (email)
                ) ENGINE=InnoDB;
                """
            )
            store = DataGraphStore(root / "graph.sqlite")
            try:
                store.sync(root, dialect="mysql")
                sl = slice_semantic_context(store, ["users"], max_tokens=2000, fmt="hybrid")
                rendered = sl["rendered"]
                self.assertIn("<semantic_slice", rendered)
                self.assertIn("email: varchar(255)", rendered)
                self.assertIn("UNIQUE uq_email(email)", rendered)
                self.assertNotIn("<column name=", rendered)
                self.assertNotIn("<index name=", rendered)
            finally:
                store.close()

    def test_security_symlink_shell_quoting_yaml_shapes_mysql_pii_and_migration_xml(self):
        import xml.etree.ElementTree as ET
        from datagraph_slicer.ingestor import extract_workspace
        from datagraph_slicer.slicer import route_data_prompt
        from datagraph_slicer.store import _scan_workspace_blobs
        from datagraph_slicer.validator import build_migration_slice

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ws = root / "ws"
            ws.mkdir()
            outside = root / "outside.sql"
            outside.write_text("SELECT 1 AS secret_col")
            (ws / "linked.sql").symlink_to(outside)
            (ws / "good.sql").write_text("SELECT 1 AS id, 2 AS amt")
            blobs = _scan_workspace_blobs(ws)
            self.assertNotIn("linked.sql", blobs)
            self.assertIn("good.sql", blobs)

            bad = extract_workspace(
                ws,
                file_blobs={
                    "bad.yml": b"models: [",
                    "bad_shape.yml": b"models: [hello]",
                    "manifest.json": b"[]",
                },
            )
            codes = {d.code for d in bad.diagnostics}
            self.assertIn("YAML_PARSE_ERROR", codes)
            self.assertIn("MANIFEST_SCHEMA_ERROR", codes)

            mysql_ext = extract_workspace(
                ws,
                file_blobs={"s.sql": b"CREATE TABLE `users` (`id` INT PRIMARY KEY, `amount` INT);"},
                dialect="mysql",
            )
            cols = {n.name: n for n in mysql_ext.nodes.values() if n.kind == "column"}
            self.assertFalse(cols["id"].unmasked_pii)
            self.assertFalse(cols["amount"].unmasked_pii)

            (ws / "cortex.yml").write_text(
                "name: evil_view\ntables:\n  - name: t\n    base_table: {database: D, schema: S, table: T}\n"
                "    measures:\n      - name: 'sales; echo PWNED'\n        description: 'sales revenue'\n        synonyms: ['sales']\n        expr: amount\n        default_aggregation: sum\n        data_type: NUMBER\n"
            )
            with DataGraphStore(root / "g.sqlite") as store:
                store.sync(ws)
                routed = route_data_prompt(store, "sales revenue")
                self.assertIn("'sales; echo PWNED'", routed["recommended_command"])
                mig = build_migration_slice(store, target_tables=["good"])
                ET.fromstring(mig["rendered"])

    def test_semantic_view_with_extension_verified_queries_and_cortex_pii_expr_and_vqr_sql(self):
        from datagraph_slicer.validator import validate_cortex_yaml

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "fact_booking.sql").write_text("SELECT 1 AS booking_id, 100 AS total_price, 'a' AS customer_email")
            (root / "sv_factoid.sql").write_text(
                "CREATE OR REPLACE SEMANTIC VIEW SV_FACTOID\n"
                "TABLES (b AS fact_booking PRIMARY KEY (booking_id))\n"
                "METRICS (b.gbv AS SUM(b.total_price))\n"
                "WITH EXTENSION (CA = 'verified_queries:\n"
                "  - name: total_gbv\n"
                "    question: What is customer travel spend?\n"
                "    sql: SELECT SUM(total_price) FROM fact_booking\n"
                "');\n"
            )
            with DataGraphStore(root / "g.sqlite") as store:
                summary = store.sync(root)
                self.assertEqual(summary["verified_queries_indexed"], 1)
                bad_cortex = validate_cortex_yaml(
                    store,
                    "name: c\ntables:\n  - name: b\n    base_table: {database: D, schema: S, table: fact_booking}\n"
                    "    dimensions:\n"
                    "      - {name: display_id, expr: customer_email, data_type: TEXT}\n"
                    "      - {name: customer_email, expr: customer_email, data_type: TEXT}\n"
                    "      - {name: safe_lit, expr: \"'ssn'\", data_type: TEXT}\n"
                    "verified_queries:\n  - {name: bad, question: q, sql: 'SELECT FROM broken alice@example.com'}\n",
                )
                self.assertFalse(bad_cortex["valid"])
                codes = {d["code"] for d in bad_cortex["diagnostics"]}
                self.assertIn("SV_METADATA_PII_LEAK", codes)
                self.assertIn("SV_VERIFIED_QUERY_SYNTAX_ERROR", codes)
                rendered_diags = json.dumps(bad_cortex["diagnostics"])
                self.assertNotIn("alice@example.com", rendered_diags)
                self.assertEqual(sum(1 for d in bad_cortex["diagnostics"] if d["code"] == "SV_METADATA_PII_LEAK"), 3)
                self.assertFalse(
                    any("safe_lit" in d["message"] for d in bad_cortex["diagnostics"] if d["code"] == "SV_METADATA_PII_LEAK")
                )

            from datagraph_slicer.lazy_slicer import lazy_slice_data_graph

            lazy_res = lazy_slice_data_graph(["SV_FACTOID.gbv"], root=root, max_tokens=4000, no_callers=True)
            self.assertEqual(len(lazy_res["verified_queries"]), 1)


if __name__ == "__main__":
    unittest.main()
