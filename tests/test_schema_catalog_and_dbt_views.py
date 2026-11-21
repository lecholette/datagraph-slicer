import json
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

    def test_yaml_and_impact(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
