"""Regression tests for review findings on the coverage block (one test per finding)."""

import json
import math
import tempfile
import unittest
from pathlib import Path

from datagraph_slicer.lazy_slicer import lazy_slice_data_graph
from datagraph_slicer.slicer import slice_semantic_context
from datagraph_slicer.store import DataGraphStore

EXAMPLE_ROOT = Path(__file__).resolve().parent.parent / "examples" / "acme_warehouse"


def _sync(files: dict[str, str]):
    tmp = tempfile.TemporaryDirectory()
    root = Path(tmp.name) / "ws"
    for rel, text in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")
    store = DataGraphStore(Path(tmp.name) / "g.sqlite")
    store.sync(root)
    return tmp, root, store


class ReviewFindings(unittest.TestCase):
    def _run(self, files, anchor, **kw):
        tmp, _root, store = _sync(files)
        try:
            kw.setdefault("max_tokens", 3000)
            return slice_semantic_context(store, [anchor], **kw)
        finally:
            store.close()
            tmp.cleanup()

    # [P1] lazy JSON must fit the final serialized payload, provider keys included
    def test_lazy_json_fits_final_payload(self):
        tmp, root, store = _sync(
            {
                "models/up.sql": "select id, amount from {{ source('raw', 'orders') }}\n",
                "models/down.sql": "select id, sum(amount) as total from {{ ref('up') }} group by 1\n",
            }
        )
        store.close()
        try:
            ok = 0
            for budget in range(150, 700, 10):
                try:
                    res = lazy_slice_data_graph(["down"], root=str(root), no_callers=True, fmt="json", max_tokens=budget)
                except Exception as exc:
                    self.assertIn("requires at least", str(exc))
                    continue
                ok += 1
                measured = math.ceil(len(res["rendered"]) / 4)
                self.assertLessEqual(measured, budget, budget)
                self.assertEqual(res["tokens"], measured, budget)
                self.assertEqual(json.loads(res["rendered"])["coverage"]["provider"], "local")
            self.assertGreater(ok, 10)
        finally:
            tmp.cleanup()

    # [P2] physical tables in a model that also uses ref()
    def test_physical_table_next_to_ref_is_reported(self):
        res = self._run(
            {
                "models/up.sql": "select 1 as id\n",
                "models/m.sql": "select u.id from {{ ref('up') }} u join my.raw r on r.id = u.id\n",
            },
            "m",
        )
        rel = [u for u in res.get("coverage", {}).get("unresolved", []) if u["kind"] == "relation"]
        self.assertEqual([u["name"] for u in rel], ["my.raw"])

    # [P2] a star that does not reach the output is not an incomplete schema
    def test_star_not_reaching_output_is_not_incomplete(self):
        res = self._run(
            {
                "models/up.sql": "select 1 as id, 2 as other\n",
                "models/m.sql": "with t as (select * from {{ ref('up') }}) select id from t\n",
            },
            "m",
        )
        self.assertFalse([i for i in res.get("coverage", {}).get("incomplete", []) if i["node"] == "m"], res.get("coverage"))
        res2 = self._run(
            {
                "models/up.sql": "select 1 as id, 2 as other\n",
                "models/m.sql": "with t as (select * from {{ ref('up') }}) select t.*, 1 as x from t\n",
            },
            "m",
        )
        self.assertIn({"node": "m", "reason": "SELECT * from up: inherited columns not listed"}, res2["coverage"]["incomplete"])

    # [P2] a semantic-view anchor reports the view's own downstream consumers
    def test_semantic_view_anchor_lists_exposures(self):
        with tempfile.TemporaryDirectory() as tmp:
            with DataGraphStore(Path(tmp) / "g.sqlite") as store:
                store.sync(EXAMPLE_ROOT)
                res = slice_semantic_context(store, ["view:SV_LEDGER_REVENUE"], max_tokens=6000)
        down = [f for f in res["coverage"]["depth"].get("frontier", []) if f["direction"] == "downstream"]
        self.assertTrue(any(f["node"] == "SV_LEDGER_REVENUE" for f in down), down)

    # [P2] unresolved columns are scoped to the model, not to every view in its file
    def test_unresolved_columns_scoped_to_model(self):
        sql = (
            "create or replace view H1 as select 1 as c from raw_a;\n"
            "create or replace view H2 as select missing from raw_b;\n"
            "create or replace semantic view SV_X tables (t as H1 primary key (c)) facts (t.f as c) metrics (t.m as sum(t.f));\n"
        )
        res = self._run({"views.sql": sql}, "H1")
        cols = [u for u in res.get("coverage", {}).get("unresolved", []) if u["kind"] == "column"]
        self.assertFalse(cols, cols)

    # [P2] a genuine constant in an opaque model is not called a Jinja placeholder
    def test_real_constant_not_labeled_placeholder(self):
        res = self._run({"models/m.sql": "select {{ unknown_macro() }} as amount, 1 as flag from {{ ref('x') }}\n"}, "m")
        reasons = " ".join(i["reason"] for i in res["coverage"]["incomplete"] if i["node"] == "m")
        self.assertIn("amount", reasons)
        self.assertNotIn("flag", reasons)

    # [P2] every qualifier component must match
    def test_conflicting_database_qualifier_is_reported(self):
        res = self._run(
            {"ddl/orders.sql": "create table RIGHTDB.SCHEMA1.ORDERS (id int, amount number);\n"},
            "WRONGDB.SCHEMA1.ORDERS",
        )
        fb = res.get("coverage", {}).get("anchor_fallbacks", [])
        self.assertTrue(fb and "WRONGDB" in fb[0]["reason"], res.get("coverage"))

    # [P2] an explicit kind prefix that resolved to another kind is a fallback
    def test_explicit_kind_mismatch_is_reported(self):
        res = self._run({"models/orders.sql": "select 1 as id\n"}, "measure:orders")
        fb = res.get("coverage", {}).get("anchor_fallbacks", [])
        self.assertTrue(fb and "requested measure" in fb[0]["reason"], res.get("coverage"))

    # [P2] sources declared in manifest.json are declared
    def test_manifest_source_is_declared(self):
        manifest = {
            "metadata": {"project_name": "p"},
            "sources": {"source.p.raw.orders": {"source_name": "raw", "name": "orders"}},
            "nodes": {},
        }
        res = self._run(
            {
                "target/manifest.json": json.dumps(manifest),
                "models/m.sql": "select id from {{ source('raw', 'orders') }}\n",
            },
            "m",
        )
        srcs = [u for u in res.get("coverage", {}).get("unresolved", []) if u["kind"] == "source"]
        self.assertFalse(srcs, srcs)


if __name__ == "__main__":
    unittest.main()
