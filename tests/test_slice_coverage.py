"""Coverage block: every slice says where it stopped and why."""

import contextlib
import io
import json
import math
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

from datagraph_slicer.cli import main as cli_main
from datagraph_slicer.lazy_slicer import lazy_slice_data_graph
from datagraph_slicer.slicer import slice_semantic_context
from datagraph_slicer.store import DataGraphStore

FIXTURE = {
    "dbt_project.yml": "name: shop\nversion: '1.0'\n",
    "macros/cents_to_dollars.sql": (
        "{% macro cents_to_dollars(col) %}({{ col }} / 100)::numeric(16, 2){% endmacro %}\n"
    ),
    "models/staging/__sources.yml": (
        "version: 2\nsources:\n  - name: shop\n    tables:\n      - name: raw_orders\n      - name: raw_items\n"
    ),
    "models/staging/stg_orders.sql": (
        "with source as (select * from {{ source('shop', 'raw_orders') }}),\n"
        "renamed as (select id as order_id, customer_id, amount,\n"
        "  {{ cents_to_dollars('amount') }} as amount_usd from source)\n"
        "select * from renamed\n"
    ),
    "models/staging/stg_items.sql": (
        "select id as item_id, order_id, sku from {{ source('shop', 'raw_items') }}\n"
    ),
    "models/staging/stg_payments.sql": (
        "with source as (select * from {{ source('shop', 'raw_items') }}),\n"
        "renamed as (select id as payment_id, amount from source)\n"
        "select * from renamed\n"
    ),
    "models/intermediate/int_orders.sql": (
        "with o as (select * from {{ ref('stg_orders') }})\n"
        "select o.*, 1 as is_order from o\n"
    ),
    "models/intermediate/int_orders_enriched.sql": (
        "select i.order_id, i.customer_id, count(*) as n_items\n"
        "from {{ ref('int_orders') }} i join {{ ref('stg_items') }} s on s.order_id = i.order_id\n"
        "group by 1, 2\n"
    ),
    "models/marts/fct_orders.sql": (
        "select e.order_id, e.customer_id, e.n_items, sum(e.amount) as total_amount\n"
        "from {{ ref('int_orders_enriched') }} e\n"
        "left join {{ ref('dim_custmer') }} c on c.customer_id = e.customer_id\n"
        "left join {{ source('ghost', 'events') }} g on g.order_id = e.order_id\n"
        "group by 1, 2, 3\n"
    ),
    "models/marts/dim_customers.sql": "select customer_id from {{ ref('stg_orders') }} group by 1\n",
    "models/marts/rpt_orders.sql": (
        "with s as (select order_id, sum(total_amount) as amt from {{ ref('fct_orders') }} group by 1)\n"
        "select order_id, amt * 2 as amt2 from s\n"
    ),
    "legacy/legacy_report.sql": "select o.order_id from fct_orders o join warehouse.raw.audit_log a on a.id = o.order_id\n",
}


def _write_fixture(root: Path, extra: dict[str, str] | None = None) -> None:
    for rel, text in {**FIXTURE, **(extra or {})}.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")


class CoverageFixture(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name) / "ws"
        self.root.mkdir()
        _write_fixture(self.root)
        self.db = Path(self._tmp.name) / "graph.sqlite"
        self.store = DataGraphStore(self.db)
        self.store.sync(self.root)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def slice(self, *anchors: str, **kw):
        kw.setdefault("max_tokens", 4000)
        return slice_semantic_context(self.store, list(anchors), **kw)


class TestFrontierAndNext(CoverageFixture):
    def test_upstream_frontier_names_nodes_past_two_hops(self):
        cov = self.slice("fct_orders")["coverage"]
        frontier = {(f["node"], f["direction"]): f["unexpanded"] for f in cov["depth"]["frontier"]}
        # fct_orders -> int_orders_enriched (hop 1) -> int_orders, stg_items (hop 2) -> stg_orders (not shown)
        self.assertEqual(frontier[("int_orders", "upstream")], ["stg_orders"])
        self.assertIn("shop.raw_items", frontier[("stg_items", "upstream")])
        self.assertEqual(cov["depth"]["upstream_hops"], 2)
        self.assertIn("model:stg_orders", cov["next"])

    def test_downstream_frontier_lists_consumers_of_the_anchor(self):
        cov = self.slice("fct_orders")["coverage"]
        down = [f for f in cov["depth"]["frontier"] if f["direction"] == "downstream"]
        self.assertEqual(down, [{"node": "fct_orders", "direction": "downstream", "unexpanded": ["legacy_report", "rpt_orders"]}])

    def test_coverage_omitted_when_slice_reaches_everything(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "lonely.sql").write_text("select 1 as id, 2 as amount\n")
            with DataGraphStore(root / "g.sqlite") as store:
                store.sync(root)
                res = slice_semantic_context(store, ["lonely"], max_tokens=2000)
        self.assertNotIn("coverage", res)
        self.assertNotIn("<coverage", res["rendered"])


class TestUnresolved(CoverageFixture):
    def _unresolved(self, anchor: str) -> list[dict]:
        return self.slice(anchor)["coverage"].get("unresolved", [])

    def test_missing_ref_ranks_name_match_candidates(self):
        refs = [u for u in self._unresolved("fct_orders") if u["kind"] == "ref"]
        self.assertEqual(len(refs), 1)
        self.assertEqual(refs[0]["name"], "dim_custmer")
        self.assertEqual(refs[0]["candidates"][0], "model:dim_customers")

    def test_undeclared_source_is_reported(self):
        sources = [u for u in self._unresolved("fct_orders") if u["kind"] == "source"]
        self.assertEqual([s["name"] for s in sources], ["ghost.events"])
        self.assertIn("not declared", sources[0]["reason"])

    def test_unbound_column_points_at_upstream_definition(self):
        cols = {u["name"]: u for u in self._unresolved("fct_orders") if u["kind"] == "column"}
        self.assertIn("amount", cols)
        self.assertEqual(cols["amount"]["candidates"][0], "col:stg_orders.amount")

    def test_local_cte_alias_is_not_reported_unresolved(self):
        cols = [u["name"] for u in self._unresolved("rpt_orders") if u["kind"] == "column"]
        self.assertFalse([c for c in cols if "amt" in c], cols)

    def test_unknown_physical_table_is_recorded_at_ingest_and_reported(self):
        diags = [d for d in self.store.list_diagnostics() if d["code"] == "UNRESOLVED_RELATION"]
        self.assertEqual([(d["node_id"], d["message"]) for d in diags], [("model:legacy_report", "warehouse.raw.audit_log")])
        rel = [u for u in self._unresolved("legacy_report") if u["kind"] == "relation"]
        self.assertEqual([u["name"] for u in rel], ["warehouse.raw.audit_log"])

    def test_opaque_macro_and_placeholder_columns(self):
        cov = self.slice("stg_orders")["coverage"]
        macros = [u for u in cov["unresolved"] if u["kind"] == "macro"]
        self.assertEqual(macros[0]["name"], "cents_to_dollars")
        self.assertEqual(macros[0]["candidates"], ["macros/cents_to_dollars.sql"])
        reasons = [i["reason"] for i in cov["incomplete"] if i["node"] == "stg_orders"]
        self.assertTrue(any("contain unrendered Jinja (shown as 1): amount_usd" in r for r in reasons), reasons)

    def test_select_star_from_ref_marks_model_incomplete(self):
        cov = self.slice("int_orders")["coverage"]
        self.assertIn(
            {"node": "int_orders", "reason": "SELECT * from stg_orders: inherited columns not listed"},
            cov["incomplete"],
        )
        # A star CTE whose columns are re-projected explicitly downstream is not incomplete.
        cov2 = self.slice("stg_payments")["coverage"]
        self.assertFalse([i for i in cov2.get("incomplete", []) if i["node"] == "stg_payments"], cov2)


class TestAnchorFallbacks(CoverageFixture):
    def test_column_anchor_slices_parent_model_and_says_so(self):
        res = self.slice("fct_orders.total_amount")
        self.assertEqual(res["metric"], "fct_orders")
        self.assertIn("int_orders_enriched", [t["name"] for t in res["upstream_dependencies"]["tables"]])
        fb = res["coverage"]["anchor_fallbacks"]
        self.assertEqual(fb[0]["anchor"], "fct_orders.total_amount")
        self.assertIn("slice shows its whole model", fb[0]["reason"])

    def test_ignored_qualifier_is_reported(self):
        # int_orders has no indexed amount_usd column (SELECT *); the leaf match lands in stg_orders.
        res = self.slice("int_orders.amount_usd")
        self.assertEqual(res["metric"], "stg_orders")
        reason = res["coverage"]["anchor_fallbacks"][0]["reason"]
        self.assertIn("qualifier int_orders did not match", reason)

    def test_ambiguous_leaf_anchor_lists_the_other_matches(self):
        res = self.slice("customer_id")
        reason = res["coverage"]["anchor_fallbacks"][0]["reason"]
        self.assertRegex(reason, r"\d+ columns share this name; picked first, also ")

    def test_exact_model_anchor_has_no_fallback(self):
        self.assertNotIn("anchor_fallbacks", self.slice("fct_orders")["coverage"])


class TestBudgetAndFormats(CoverageFixture):
    def test_tokens_never_exceed_max_tokens_in_any_format(self):
        for fmt in ("xml", "hybrid", "json", "markdown"):
            for budget in range(150, 2600, 37):
                try:
                    res = self.slice("fct_orders", "stg_orders", max_tokens=budget, fmt=fmt)
                except Exception as exc:  # budget below the irreducible slice
                    self.assertIn("requires at least", str(exc))
                    continue
                measured = math.ceil(len(res["rendered"]) / 4)
                self.assertLessEqual(measured, budget, (fmt, budget))
                self.assertLessEqual(res["tokens"], budget, (fmt, budget))

    def test_budget_filling_slice_still_reports_coverage(self):
        missing = []
        for budget in range(800, 1800, 9):
            res = self.slice("fct_orders", "stg_orders", max_tokens=budget, fmt="xml")
            if "<coverage" not in res["rendered"]:
                missing.append(budget)
        self.assertEqual(missing, [])

    def test_budget_drops_are_listed(self):
        res = self.slice("fct_orders", max_tokens=300)
        cov = res["coverage"]
        dropped = cov.get("budget", {}).get("dropped", [])
        self.assertTrue(dropped or cov.get("more", {}).get("dropped"), cov)
        full = self.slice("fct_orders", max_tokens=300, no_coverage=True)
        self.assertNotIn("sql_definition", full)

    def test_xml_is_well_formed_with_hostile_names(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "m.sql").write_text("select a.x from {{ ref('we<i>rd&\x01name') }} a\n", encoding="utf-8")
            with DataGraphStore(root / "g.sqlite") as store:
                store.sync(root)
                for fmt in ("xml", "hybrid"):
                    rendered = slice_semantic_context(store, ["m"], max_tokens=2000, fmt=fmt)["rendered"]
                    self.assertIn("<coverage", rendered)
                    ET.fromstring(rendered)  # raises on invalid XML 1.0

    def test_json_and_markdown_carry_the_block(self):
        js = json.loads(self.slice("fct_orders", fmt="json")["rendered"])
        self.assertIn("frontier", js["coverage"]["depth"])
        md = self.slice("fct_orders", fmt="markdown")["rendered"]
        self.assertIn("## Coverage", md)
        self.assertIn("Frontier `int_orders` upstream: `stg_orders`", md)

    def test_cli_no_coverage_flag(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli_main(["slice", "--db", str(self.db), "--snapshot", "fct_orders", "--max-tokens", "3000"])
        self.assertEqual(rc, 0)
        self.assertIn("<coverage", out.getvalue())
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = cli_main(["slice", "--db", str(self.db), "--snapshot", "--no-coverage", "fct_orders", "--max-tokens", "3000"])
        self.assertEqual(rc, 0)
        self.assertNotIn("<coverage", out.getvalue())

    def test_lazy_slice_keeps_provider_keys_beside_coverage(self):
        res = lazy_slice_data_graph(["fct_orders"], root=str(self.root), no_callers=True, max_tokens=3000, max_hops=1)
        self.assertEqual(res["coverage"]["provider"], "local")
        self.assertIn("depth", res["coverage"])
        self.assertIn("<coverage", res["rendered"])


if __name__ == "__main__":
    unittest.main()
