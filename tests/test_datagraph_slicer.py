# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""Comprehensive test suite for datagraph-slicer (sync, slice, flow, impact, delta, map, route)."""

from __future__ import annotations

import json
from pathlib import Path
import shutil

import pytest

from datagraph_slicer.cli import main
from datagraph_slicer.delta import compute_data_delta
from datagraph_slicer.flow import trace_flow
from datagraph_slicer.impact import compute_impact
from datagraph_slicer.ingestor import (
    AmbiguousAnchorError,
    AnchorNotFoundError,
    InvalidBudgetError,
    StaleSnapshotError,
    classify_formula_additivity,
    parse_cortex_semantic_yaml,
)
from datagraph_slicer.slicer import (
    build_data_map,
    route_data_prompt,
    slice_semantic_context,
)
from datagraph_slicer.store import DataGraphStore

EXAMPLE_ROOT = Path(__file__).resolve().parent.parent / "examples" / "acme_warehouse"


def test_sync_and_store_counts(tmp_path: Path) -> None:
    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        summary = store.sync(EXAMPLE_ROOT)
        assert summary["project"] == "dbt_warehouse"
        assert summary["files_indexed"] >= 12
        assert summary["elapsed_ms"] < 2000.0
        counts = summary["node_counts_by_kind"]
        assert counts["model"] == 9
        assert counts["semantic_view"] == 4
        assert counts["measure"] >= 8
        assert counts["exposure"] == 15


def test_slice_nrr_xml_contract(tmp_path: Path) -> None:
    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(EXAMPLE_ROOT)
        res = slice_semantic_context(store, ["nrr"], max_tokens=800, fmt="xml")

    xml_out = res["rendered"]
    assert '<semantic_slice metric="nrr" domain="investor_relations">' in xml_out
    assert '<target_measure name="nrr" grain="report_month, hierarchy">' in xml_out
    assert "<formula>SUM(p2_arr_usd) / SUM(p1_arr_usd)</formula>" in xml_out
    assert (
        "<critical_invariant>Never sum Core Platform NRR + Add-On NRR for Consolidated; ratio of sums only.</critical_invariant>"
        in xml_out
    )
    assert '<view name="SV_FINANCE_IR" grain="month_end_date" />' in xml_out
    assert '<table name="BASE_NRR_COHORTS" key="dim_customer_id" />' in xml_out
    assert '<query question="May 2026 Consolidated NRR">' in xml_out
    assert res["tokens"] <= 400


def test_flow_comparative_rca_revenue_mart_vs_netsuite(tmp_path: Path) -> None:
    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(EXAMPLE_ROOT)
        res = trace_flow(
            store,
            metric="revenue_usd",
            from_target="mart",
            to_target="netsuite",
            fmt="markdown",
        )

    assert res["mode"] == "comparative_rca"
    assert "fact_subscription_ledger_revenue" in res["shared_upstream_models"]
    from_preds = [p["predicate"] for p in res["filter_divergences"]["only_in_from"]]
    assert any("VOIDED" in p for p in from_preds)
    assert any("recognition_date" in p for p in from_preds)
    assert "VOIDED" in res["rendered"]
    assert "SV_ERP_GL" in res["rendered"]


def test_impact_fact_subscription_ledger_revenue(tmp_path: Path) -> None:
    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(EXAMPLE_ROOT)
        res = compute_impact(store, "dbt_warehouse.fact_subscription_ledger_revenue")

    summary = res["summary"]
    assert summary["upstream_staging_models"] == 3
    assert set(res["upstream_staging_models"]) == {
        "stg_usage_settlements",
        "stg_fx_rates",
        "stg_stripe_charges",
    }
    assert "SV_ORDER_REVENUE" in res["downstream_semantic_views"]
    assert "SV_LEDGER_REVENUE" in res["downstream_semantic_views"]
    assert res["downstream_cortex_agents"] == ["FINANCE_ANALYST_AGENT"]
    assert summary["downstream_liveboards"] == 14


def test_delta_detects_denominator_drift_dropped_filter_cycle_and_pii(tmp_path: Path) -> None:
    ws_base = tmp_path / "ws_base"
    ws_head = tmp_path / "ws_head"
    shutil.copytree(EXAMPLE_ROOT, ws_base)
    shutil.copytree(EXAMPLE_ROOT, ws_head)

    # 1. Alter NRR denominator in SV_FINANCE_IR
    sv_ir_path = ws_head / "semantic_views" / "sv_finance_ir.sql"
    sv_ir_text = sv_ir_path.read_text(encoding="utf-8")
    sv_ir_path.write_text(
        sv_ir_text.replace(
            "SUM(p2_arr_usd) / SUM(p1_arr_usd)",
            "SUM(p2_arr_usd) / SUM(total_arr_usd)",
        ),
        encoding="utf-8",
    )

    # 2. Drop VOIDED filter and introduce unmasked PII column in fact_order_fulfillment_revenue.sql
    booking_path = ws_head / "models" / "marts" / "fact_order_fulfillment_revenue.sql"
    booking_text = booking_path.read_text(encoding="utf-8")
    modified_booking = booking_text.replace("booking_status != 'VOIDED'\n      AND ", "")
    modified_booking = modified_booking.replace(
        "gross_booking_revenue_usd,\n    revenue_usd",
        "gross_booking_revenue_usd,\n    revenue_usd,\n    '123-45-6789' AS customer_ssn",
    )
    booking_path.write_text(modified_booking, encoding="utf-8")

    # 3. Introduce a circular dbt ref and staging->mart layer violation in stg_fx_rates.sql
    fx_path = ws_head / "models" / "staging" / "stg_fx_rates.sql"
    fx_text = fx_path.read_text(encoding="utf-8")
    fx_path.write_text(
        fx_text + "\n-- {{ ref('fact_subscription_ledger_revenue') }}\n",
        encoding="utf-8",
    )

    base_db = tmp_path / "base.sqlite"
    head_db = tmp_path / "head.sqlite"
    with DataGraphStore(base_db) as b_store, DataGraphStore(head_db) as h_store:
        b_store.sync(ws_base)
        h_store.sync(ws_head)
        delta = compute_data_delta(b_store, h_store)

    assert delta["max_severity"] == "breaking"
    assert delta["totals"]["metric_drift"] >= 1
    assert any(
        d["metric"] == "SV_FINANCE_IR.nrr" and d["kind"] == "denominator_changed"
        for d in delta["metric_drift"]
    )
    assert delta["totals"]["dropped_filters"] >= 1
    assert any("VOIDED" in f["predicate"] for f in delta["dropped_filters"])
    assert delta["totals"]["pii_exposures"] == 1
    assert delta["pii_exposures"][0]["column"] == "fact_order_fulfillment_revenue.customer_ssn"
    assert delta["totals"]["new_cycles"] == 1
    assert delta["totals"]["boundary_violations"] == 1


def test_stale_snapshot_and_anchor_errors(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    shutil.copytree(EXAMPLE_ROOT, ws)
    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(ws)
        with pytest.raises(AnchorNotFoundError):
            store.resolve_anchor("nonexistent_metric_xyz")
        with pytest.raises(InvalidBudgetError):
            slice_semantic_context(store, ["nrr"], max_tokens=5)

    # Mutate file after sync and verify StaleSnapshotError
    (ws / "semantic_views" / "sv_finance_ir.sql").write_text(
        (ws / "semantic_views" / "sv_finance_ir.sql").read_text(encoding="utf-8") + "\n-- touched\n",
        encoding="utf-8",
    )
    with DataGraphStore(db_path, read_only=True) as store:
        with pytest.raises(StaleSnapshotError):
            slice_semantic_context(store, ["nrr"], check_freshness=True)
        # Snapshot flag bypasses freshness check
        res = slice_semantic_context(store, ["nrr"], check_freshness=False)
        assert res["metric"] == "nrr"


def test_cli_end_to_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db_path = tmp_path / "cli.sqlite"
    assert main(["sync", str(EXAMPLE_ROOT), "--db", str(db_path)]) == 0
    capsys.readouterr()

    assert main(["slice", "--db", str(db_path), "--metric", "nrr", "--format", "xml", "--max-tokens", "800"]) == 0
    out_slice = capsys.readouterr().out
    assert '<semantic_slice metric="nrr"' in out_slice

    assert main(["flow", "--db", str(db_path), "--metric", "revenue_usd", "--from", "mart", "--to", "netsuite"]) == 0
    out_flow = capsys.readouterr().out
    assert "DataFlow RCA" in out_flow

    assert main(["impact", "--db", str(db_path), "--table", "dbt_warehouse.fact_subscription_ledger_revenue", "--format", "json"]) == 0
    out_impact = json.loads(capsys.readouterr().out)
    assert out_impact["summary"]["downstream_liveboards"] == 14

    assert main(["map", "--db", str(db_path), "--format", "json"]) == 0
    out_map = json.loads(capsys.readouterr().out)
    assert len(out_map["items"]) > 0

    assert main(["route", "--db", str(db_path), "--prompt", "What is May 2026 Standalone NRR?"]) == 0
    out_route = json.loads(capsys.readouterr().out)
    assert "measure:SV_FINANCE_IR.nrr" in out_route["resolved_anchors"]


def test_incremental_sync_warm_cache(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    shutil.copytree(EXAMPLE_ROOT, ws)
    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        first = store.sync(ws)
        assert first["incremental_noop"] is False
        assert first["files_reparsed"] == first["files_indexed"]

        second = store.sync(ws)
        assert second["incremental_noop"] is True
        assert second["files_reparsed"] == 0

        # Touch exactly 1 file and verify files_reparsed == 1
        target_sql = ws / "models" / "staging" / "stg_fx_rates.sql"
        target_sql.write_text(
            target_sql.read_text(encoding="utf-8") + "\n-- comment\n",
            encoding="utf-8",
        )
        third = store.sync(ws)
        assert third["incremental_noop"] is False
        assert third["files_reparsed"] == 1


def test_ambiguous_anchor_strict_resolution_and_disambiguation(tmp_path: Path) -> None:
    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(EXAMPLE_ROOT)
        with pytest.raises(AmbiguousAnchorError) as exc_info:
            store.resolve_anchor("metric:revenue_usd", strict=True)
        assert "SV_ORDER_REVENUE.revenue_usd" in str(exc_info.value)
        assert "SV_ERP_GL.revenue_usd" in str(exc_info.value)

        resolved = store.resolve_anchor("metric:SV_ORDER_REVENUE.revenue_usd", strict=True)
        assert resolved.node_id == "measure:SV_ORDER_REVENUE.revenue_usd"


def test_formula_additivity_and_derived_invariants(tmp_path: Path) -> None:
    assert classify_formula_additivity("SUM(p2_arr_usd) / SUM(p1_arr_usd)")[0] == "non_additive"
    assert classify_formula_additivity("COUNT(DISTINCT dim_customer_id)")[0] == "non_additive"
    assert classify_formula_additivity("AVG(order_amount)")[0] == "non_additive"
    assert classify_formula_additivity("SUM(revenue_usd)")[0] == "additive"

    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(EXAMPLE_ROOT)
        res = slice_semantic_context(store, ["nrr"], max_tokens=800, fmt="json")
        target = res["target_measure"]
        assert target["additivity"] == "non_additive"
        assert any("derived:ratio_of_aggregates" in inv for inv in target["derived_invariants"])


def test_cortex_analyst_yaml_semantic_model_ingestion(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    shutil.copytree(EXAMPLE_ROOT, ws)
    cortex_yaml = ws / "semantic_views" / "cortex_subscriptions.yaml"
    cortex_yaml.write_text(
        """
name: CORTEX_SUBSCRIPTION_METRICS
domain: subscription_analytics
tables:
  - name: fact_subscriptions
    base_table:
      database: PROD
      schema: MARTS
      table: fact_subscription_ledger_revenue
    primary_key:
      columns:
        - charge_id
    time_dimensions:
      - name: recognition_date
        expr: recognition_date
    dimensions:
      - name: dim_customer_id
        expr: dim_customer_id
    measures:
      - name: net_recognized_arr
        expr: SUM(revenue_usd) / COUNT(DISTINCT dim_customer_id)
        description: Average recognized ARR per active customer.
verified_queries:
  - name: Q2 Recognized ARR per Customer
    sql: SELECT net_recognized_arr FROM CORTEX_SUBSCRIPTION_METRICS WHERE recognition_date >= '2026-04-01'
""",
        encoding="utf-8",
    )

    view_node, child_nodes, edges, vqs = parse_cortex_semantic_yaml(
        cortex_yaml, "semantic_views/cortex_subscriptions.yaml"
    )
    assert view_node is not None
    assert view_node.node_id == "semantic_view:CORTEX_SUBSCRIPTION_METRICS"
    measure_node = next(n for n in child_nodes if n.node_id == "measure:CORTEX_SUBSCRIPTION_METRICS.net_recognized_arr")
    assert measure_node.metadata["additivity"] == "non_additive"
    assert len(vqs) == 1

    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(ws)
        res = slice_semantic_context(store, ["net_recognized_arr"], fmt="xml")
        assert '<semantic_slice metric="net_recognized_arr"' in res["rendered"]
        assert "SUM(revenue_usd) / COUNT(DISTINCT dim_customer_id)" in res["rendered"]


def test_sandboxed_jinja_and_opaque_fallback_diagnostic(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    shutil.copytree(EXAMPLE_ROOT, ws)
    custom_model = ws / "models" / "marts" / "fact_custom_macro_model.sql"
    custom_model.write_text(
        """
{{ config(materialized='table') }}
SELECT
    charge_id,
    {{ unknown_custom_warehouse_macro('revenue_usd') }} AS custom_rev
FROM {{ ref('fact_subscription_ledger_revenue') }}
""",
        encoding="utf-8",
    )
    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        summary = store.sync(ws)
        assert summary["diagnostics_recorded"] >= 1
        diags = store.list_diagnostics()
        assert any(d["code"] == "jinja_opaque" and "fact_custom_macro_model" in d["file_path"] for d in diags)
        node = store.get_node("model:fact_custom_macro_model")
        assert node is not None
        assert node.metadata["ingest_mode"] == "opaque"


def test_delta_alias_rename_produces_zero_false_positives(tmp_path: Path) -> None:
    ws_base = tmp_path / "ws_base"
    ws_head = tmp_path / "ws_head"
    shutil.copytree(EXAMPLE_ROOT, ws_base)
    shutil.copytree(EXAMPLE_ROOT, ws_head)

    # Rename table alias r -> rec in fact_order_fulfillment_revenue.sql without changing semantics
    booking_path = ws_head / "models" / "marts" / "fact_order_fulfillment_revenue.sql"
    base_booking_sql = booking_path.read_text(encoding="utf-8")
    renamed_booking_sql = (
        base_booking_sql.replace("FROM recognized_ledger r", "FROM recognized_ledger AS rec")
        .replace("r.", "rec.")
    )
    booking_path.write_text(renamed_booking_sql, encoding="utf-8")

    base_db = tmp_path / "base.sqlite"
    head_db = tmp_path / "head.sqlite"
    with DataGraphStore(base_db) as b_store, DataGraphStore(head_db) as h_store:
        b_store.sync(ws_base)
        h_store.sync(ws_head)
        delta = compute_data_delta(b_store, h_store)

    assert delta["totals"]["dropped_filters"] == 0
    assert delta["totals"]["metric_drift"] == 0


def test_pii_downstream_taint_propagation_and_masking(tmp_path: Path) -> None:
    ws_base = tmp_path / "ws_base"
    ws_head = tmp_path / "ws_head"
    shutil.copytree(EXAMPLE_ROOT, ws_base)
    shutil.copytree(EXAMPLE_ROOT, ws_head)

    # Propagate customer_email into fact_subscription_ledger_revenue unmasked under an innocuous alias
    ledger_path = ws_head / "models" / "marts" / "fact_subscription_ledger_revenue.sql"
    ledger_text = ledger_path.read_text(encoding="utf-8")
    ledger_unmasked = ledger_text.replace(
        "u.currency_code,",
        "u.currency_code,\n        u.customer_email AS raw_buyer_contact,",
    ).replace(
        "currency_code,\n    fx_rate_to_usd",
        "currency_code,\n    raw_buyer_contact,\n    fx_rate_to_usd",
    )
    ledger_path.write_text(ledger_unmasked, encoding="utf-8")

    base_db = tmp_path / "base.sqlite"
    head_db = tmp_path / "head.sqlite"
    with DataGraphStore(base_db) as b_store, DataGraphStore(head_db) as h_store:
        b_store.sync(ws_base)
        h_store.sync(ws_head)
        delta = compute_data_delta(b_store, h_store)
        # Verify raw_buyer_contact (which has no PII keyword in its alias!) inherited PII taint from u.customer_email
        exposed_cols = {p["column"] for p in delta["pii_exposures"]}
        assert "fact_subscription_ledger_revenue.raw_buyer_contact" in exposed_cols

    # Now mask it with SHA2() and verify PII exposure disappears
    ledger_masked = ledger_text.replace(
        "u.currency_code,",
        "u.currency_code,\n        SHA2(u.customer_email, 256) AS raw_buyer_contact,",
    ).replace(
        "currency_code,\n    fx_rate_to_usd",
        "currency_code,\n    raw_buyer_contact,\n    fx_rate_to_usd",
    )
    ledger_path.write_text(ledger_masked, encoding="utf-8")
    masked_db = tmp_path / "masked.sqlite"
    with DataGraphStore(base_db) as b_store, DataGraphStore(masked_db) as m_store:
        m_store.sync(ws_head)
        delta_masked = compute_data_delta(b_store, m_store)
        exposed_cols_masked = {p["column"] for p in delta_masked["pii_exposures"]}
        assert "fact_subscription_ledger_revenue.raw_buyer_contact" not in exposed_cols_masked


def test_flow_topology_case_and_join_fan_out_risk(tmp_path: Path) -> None:
    db_path = tmp_path / "warehouse.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(EXAMPLE_ROOT)
        rca = trace_flow(
            store,
            metric="revenue_usd",
            from_target="fact_order_fulfillment_revenue",
            to_target="SV_ERP_GL",
        )
        assert rca["topology_case"] == "forked"
        assert "model:fact_subscription_ledger_revenue" in rca["lca_models"]

        single = trace_flow(store, metric="nrr", direction="backward", data_only=False)
        assert single["mode"] == "single_lineage"
        assert len(single["steps"]) >= 2

        single_data_only = trace_flow(store, metric="nrr", direction="backward", data_only=True)
        assert single_data_only["data_only"] is True
        assert all(s["filter_predicates"] == [] and s["joins"] == [] for s in single_data_only["steps"])


def test_mysql_ddl_ingestion_and_composite_keys(tmp_path: Path) -> None:
    mysql_ddl = """
    CREATE TABLE `saas_oltp`.`orders` (
      `tenant_id` BIGINT UNSIGNED NOT NULL,
      `order_id` BIGINT UNSIGNED NOT NULL,
      `account_id` BIGINT UNSIGNED NOT NULL,
      `parent_order_id` BIGINT UNSIGNED NULL,
      `order_status` VARCHAR(32) NOT NULL,
      `subtotal_cents` BIGINT NOT NULL,
      `is_deleted` TINYINT(1) NOT NULL DEFAULT 0,
      `created_at` DATETIME NOT NULL,
      PRIMARY KEY (`tenant_id`, `order_id`),
      CONSTRAINT `fk_orders_account` FOREIGN KEY (`tenant_id`, `account_id`)
        REFERENCES `saas_oltp`.`accounts` (`tenant_id`, `account_id`),
      CONSTRAINT `fk_orders_parent` FOREIGN KEY (`tenant_id`, `parent_order_id`)
        REFERENCES `saas_oltp`.`orders` (`tenant_id`, `order_id`)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """
    ddl_file = tmp_path / "mysql_schema.ddl"
    ddl_file.write_text(mysql_ddl, encoding="utf-8")

    db_path = tmp_path / ".datagraph" / "index.db"
    with DataGraphStore(db_path) as store:
        summary = store.sync(tmp_path)
        assert summary["files_indexed"] == 1
        orders_node = store.get_node("model:orders")
        assert orders_node is not None
        assert orders_node.grain == "tenant_id, order_id"
        assert orders_node.metadata["primary_key_columns"] == ["tenant_id", "order_id"]
        fks = orders_node.metadata["foreign_keys"]
        assert len(fks) == 2
        self_fks = [fk for fk in fks if fk.get("is_self_reference")]
        assert len(self_fks) == 1

        is_del_col = store.get_node("col:orders.is_deleted")
        assert is_del_col is not None
        assert is_del_col.metadata["is_mysql_tinyint_bool"] is True


def test_relation_bound_expression_normalization() -> None:
    from datagraph_slicer.ingestor import normalize_sql_expr_alias_independent

    alias_map = {"o": "fact_orders", "r": "fact_refunds"}
    expr_orders = normalize_sql_expr_alias_independent("SUM(o.amount_usd)", alias_map=alias_map)
    expr_refunds = normalize_sql_expr_alias_independent("SUM(r.amount_usd)", alias_map=alias_map)
    assert expr_orders != expr_refunds
    assert "fact_orders.amount_usd" in expr_orders
    assert "fact_refunds.amount_usd" in expr_refunds


def test_validate_semantic_view_ddl_and_cortex_yaml(tmp_path: Path) -> None:
    from datagraph_slicer.validator import (
        build_migration_slice,
        validate_cortex_yaml,
        validate_semantic_view_ddl,
    )

    schema_ddl = """
    CREATE OR REPLACE TABLE ANALYTICS.MARTS.DIM_ACCOUNTS (
      tenant_id NUMBER(38,0) NOT NULL,
      account_id NUMBER(38,0) NOT NULL,
      account_name VARCHAR(255),
      billing_email VARCHAR(255),
      is_test_account BOOLEAN,
      PRIMARY KEY (tenant_id, account_id)
    );
    CREATE OR REPLACE TABLE ANALYTICS.MARTS.FACT_ORDERS (
      tenant_id NUMBER(38,0) NOT NULL,
      order_id NUMBER(38,0) NOT NULL,
      account_id NUMBER(38,0) NOT NULL,
      parent_order_id NUMBER(38,0),
      order_status VARCHAR(32),
      net_revenue_usd NUMBER(18,2),
      account_nrr_ratio NUMBER(18,4),
      PRIMARY KEY (tenant_id, order_id),
      FOREIGN KEY (tenant_id, account_id) REFERENCES ANALYTICS.MARTS.DIM_ACCOUNTS(tenant_id, account_id)
    );
    """
    (tmp_path / "schema.ddl").write_text(schema_ddl, encoding="utf-8")
    views_dir = tmp_path / "views"
    views_dir.mkdir()
    (views_dir / "v_legacy_orders.sql").write_text(
        """
        CREATE VIEW v_legacy_orders AS
        SELECT
          o.tenant_id,
          o.account_id,
          SUM(o.net_revenue_usd) AS net_revenue_usd
        FROM ANALYTICS.MARTS.FACT_ORDERS o
        JOIN ANALYTICS.MARTS.DIM_ACCOUNTS a
          ON o.tenant_id = a.tenant_id AND o.account_id = a.account_id
        WHERE o.order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED')
          AND a.is_test_account = FALSE
        GROUP BY 1, 2
        """,
        encoding="utf-8",
    )

    bad_sv_sql = """
    CREATE OR REPLACE SEMANTIC VIEW SV_SAAS_ORDERS
      TABLES (
        orders AS ANALYTICS.MARTS.FACT_ORDERS PRIMARY KEY (tenant_id, order_id),
        accounts AS ANALYTICS.MARTS.DIM_ACCOUNTS PRIMARY KEY (tenant_id, account_id)
      )
      RELATIONSHIPS (
        orders_to_accounts AS orders (account_id) REFERENCES accounts (account_id),
        orders_to_parent AS orders (parent_order_id) REFERENCES orders (order_id)
      )
      FACTS (
        orders.net_revenue_usd AS orders.net_revenue_usd,
        orders.ghost_col AS orders.non_existent_col
      )
      DIMENSIONS (
        accounts.account_name AS accounts.account_name
      )
      METRICS (
        orders.recognized_revenue AS SUM(orders.net_revenue_usd),
        orders.nrr AS AVG(orders.account_nrr_ratio)
      )
    WHERE orders.order_status = 'COMPLETED'
    ;
    """
    bad_sv_path = tmp_path / "bad_sv.sql"
    bad_sv_path.write_text(bad_sv_sql, encoding="utf-8")

    bad_cortex_yaml = """
name: saas_orders_semantic_model
tables:
  - name: accounts
    base_table:
      database: ANALYTICS
      schema: MARTS
      table: DIM_ACCOUNTS
    dimensions:
      - name: account_name
        expr: account_name
        sample_values:
          - Acme Corp
          - CFO@acmecorp.com
      - name: fake_dim
        expr: missing_column_xyz
verified_queries:
  - name: revenue_for_user
    question: What is revenue for john.doe@example.com?
    sql: SELECT SUM(net_revenue_usd) FROM fact_orders WHERE email = 'john.doe@example.com'
"""
    bad_yaml_path = tmp_path / "bad_cortex.yaml"
    bad_yaml_path.write_text(bad_cortex_yaml, encoding="utf-8")

    db_path = tmp_path / ".datagraph" / "index.db"
    with DataGraphStore(db_path) as store:
        store.sync(tmp_path)
        sv_res = validate_semantic_view_ddl(store, bad_sv_path)
        assert sv_res["valid"] is False
        codes = {i["code"] for i in sv_res["issues"]}
        assert "SV_INVALID_TOP_LEVEL_WHERE" in codes
        assert "SV_INCOMPLETE_COMPOSITE_KEY" in codes
        assert "SV_SELF_REFERENTIAL_RELATIONSHIP" in codes
        assert "SV_UNKNOWN_COLUMN" in codes
        assert "SV_NON_ADDITIVE_RATIO_AVERAGING" in codes
        assert "SV_DROPPED_ELIGIBILITY_FILTER" in codes

        yaml_res = validate_cortex_yaml(store, bad_yaml_path)
        assert yaml_res["valid"] is False
        yaml_codes = {i["code"] for i in yaml_res["issues"]}
        assert "SV_METADATA_PII_LEAK" in yaml_codes
        assert "SV_CORTEX_UNKNOWN_COLUMN" in yaml_codes

        mig = build_migration_slice(store, target_view="SV_SAAS_ORDERS")
        assert "<migration_slice" in mig["rendered"]
        assert "fact_orders_to_dim_accounts AS fo (tenant_id, account_id) REFERENCES da (tenant_id, account_id)" in mig["rendered"]
        assert "v_legacy_orders" in mig["rendered"]


def test_codex_astra_probes_ddl_collision_and_qualified_column_binding(tmp_path: Path) -> None:
    """Probes #1 & #2: Multi-schema DDL leaf collision + qualified SELECT b.amount binding."""
    # Probe #1: DB_A.S.ORDERS and DB_B.S.ORDERS leaf-name collision
    ddl = """
    CREATE TABLE DB_A.S.ORDERS (order_id NUMBER, a_only_col NUMBER, PRIMARY KEY (order_id));
    CREATE TABLE DB_B.S.ORDERS (order_id NUMBER, b_only_col NUMBER, PRIMARY KEY (order_id));
    """
    (tmp_path / "multi_db.ddl").write_text(ddl, encoding="utf-8")

    # Probe #2: SELECT b.amount from a JOIN b where both a and b have amount
    models_dir = tmp_path / "models"
    models_dir.mkdir()
    (models_dir / "a.sql").write_text("SELECT 1 AS id, 10 AS amount", encoding="utf-8")
    (models_dir / "b.sql").write_text("SELECT 1 AS id, 20 AS amount", encoding="utf-8")
    (models_dir / "c.sql").write_text(
        "SELECT b.amount AS b_amt FROM {{ ref('a') }} AS a JOIN {{ ref('b') }} AS b ON a.id = b.id",
        encoding="utf-8",
    )

    db_path = tmp_path / "probe12.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(tmp_path)
        assert store.get_node("model:DB_A.S.ORDERS") is not None
        assert store.get_node("model:DB_B.S.ORDERS") is not None
        assert store.get_node("col:DB_A.S.ORDERS.a_only_col") is not None
        assert store.get_node("col:DB_B.S.ORDERS.b_only_col") is not None

        proj_edges = store.rows(
            "SELECT source_id, target_id FROM edges WHERE kind = 'PROJECTS_COLUMN' AND target_id = 'col:c.b_amt'"
        )
        assert [str(r["source_id"]) for r in proj_edges] == ["col:b.amount"]


def test_codex_astra_probes_delta_alias_swap_and_upstream_formula_drift(tmp_path: Path) -> None:
    """Probes #3 & #4: SUM(o.amount) -> SUM(r.amount) and upstream mart formula drift."""
    ws_base = tmp_path / "base"
    ws_head = tmp_path / "head"
    for ws in (ws_base, ws_head):
        (ws / "models").mkdir(parents=True)
        (ws / "semantic_views").mkdir(parents=True)
        (ws / "models" / "orders.sql").write_text("SELECT 1 AS id, 100 AS amount", encoding="utf-8")
        (ws / "models" / "refunds.sql").write_text("SELECT 1 AS id, 25 AS amount", encoding="utf-8")

    sv_template = """
    CREATE OR REPLACE SEMANTIC VIEW SV_SALES
      TABLES (
        o AS orders PRIMARY KEY (id),
        r AS refunds PRIMARY KEY (id)
      )
      METRICS (
        {metric_alias}.net_amt AS SUM({metric_alias}.amount)
      )
    ;
    """
    (ws_base / "semantic_views" / "sv.sql").write_text(sv_template.format(metric_alias="o"), encoding="utf-8")
    (ws_head / "semantic_views" / "sv.sql").write_text(sv_template.format(metric_alias="r"), encoding="utf-8")

    b_db = tmp_path / "b.sqlite"
    h_db = tmp_path / "h.sqlite"
    with DataGraphStore(b_db) as bs, DataGraphStore(h_db) as hs:
        bs.sync(ws_base)
        hs.sync(ws_head)
        delta3 = compute_data_delta(bs, hs)
        assert delta3["max_severity"] == "breaking"
        assert any(
            d["metric"] == "SV_SALES.net_amt" and d["kind"] == "source_table_changed"
            for d in delta3["metric_drift"]
        )

    # Probe #4: Keep Semantic View identical, but change orders.amount formula from 100 to 100 * 100
    (ws_head / "semantic_views" / "sv.sql").write_text(sv_template.format(metric_alias="o"), encoding="utf-8")
    (ws_head / "models" / "orders.sql").write_text("SELECT 1 AS id, 100 * 100 AS amount", encoding="utf-8")
    h2_db = tmp_path / "h2.sqlite"
    with DataGraphStore(b_db) as bs, DataGraphStore(h2_db) as hs2:
        hs2.sync(ws_head)
        delta4 = compute_data_delta(bs, hs2)
        assert delta4["max_severity"] == "breaking"
        assert any(
            d["metric"] == "SV_SALES.net_amt" and d["kind"] == "upstream_formula_changed"
            for d in delta4["metric_drift"]
        )


def test_codex_astra_probes_freshness_new_file_and_snapshot_isolation(tmp_path: Path) -> None:
    """Probes #5 & #6: New file added after sync fails verify_freshness(), and read_snapshot() pins SQLite WAL snapshot."""
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "m1.sql").write_text("SELECT 1 AS id", encoding="utf-8")
    db_path = tmp_path / "store.sqlite"

    with DataGraphStore(db_path) as store:
        store.sync(ws)
        # Probe #5: Add new .sql file without mutating existing file
        (ws / "m2.sql").write_text("SELECT 2 AS id", encoding="utf-8")
        with pytest.raises(StaleSnapshotError, match="new workspace file added"):
            store.verify_freshness()

        # Probe #6: Pin a read snapshot before syncing m2.sql and verify pinned reader still sees 1 model
        with store.read_snapshot(check_freshness=False) as snap:
            before_count = len(snap.rows("SELECT * FROM nodes WHERE kind = 'model'"))
            assert before_count == 1
            store.sync(ws)
            during_count = len(snap.rows("SELECT * FROM nodes WHERE kind = 'model'"))
            assert during_count == 1
        after_count = len(store.rows("SELECT * FROM nodes WHERE kind = 'model'"))
        assert after_count == 2


def test_codex_astra_probes_validator_and_pii_ast_masking(tmp_path: Path) -> None:
    """Probes #7, #8, #11, #13, #14: YAML duplicate/empty, SQL comment predicates + invalid relationships, != vs <>, AST PII masking, and 2-hop FK cycle."""
    from datagraph_slicer.validator import (
        build_migration_slice,
        validate_cortex_yaml,
        validate_semantic_view_ddl,
    )

    # Probe #13: customer_email || 'hash' AS contact must NOT count as masked PII
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "stg_users.sql").write_text(
        "SELECT 1 AS user_id, customer_email || 'hash' AS contact_alias FROM raw_users",
        encoding="utf-8",
    )
    # Probe #14: 2-table FK cycle A <-> B
    (ws / "cycle.ddl").write_text(
        """
        CREATE TABLE ANALYTICS.PUBLIC.TABLE_A (
          a_id NUMBER PRIMARY KEY,
          b_id NUMBER,
          status VARCHAR,
          FOREIGN KEY (b_id) REFERENCES ANALYTICS.PUBLIC.TABLE_B(b_id)
        );
        CREATE TABLE ANALYTICS.PUBLIC.TABLE_B (
          b_id NUMBER PRIMARY KEY,
          a_id NUMBER,
          FOREIGN KEY (a_id) REFERENCES ANALYTICS.PUBLIC.TABLE_A(a_id)
        );
        """,
        encoding="utf-8",
    )

    db_path = tmp_path / "val.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(ws)
        col_contact = store.get_node("col:stg_users.contact_alias")
        assert col_contact is not None
        assert col_contact.unmasked_pii is True

        # Probe #7: Empty {} and duplicate YAML keys
        empty_res = validate_cortex_yaml(store, "{}")
        assert empty_res["valid"] is False
        assert any(d["code"] == "SV_YAML_SCHEMA_ERROR" for d in empty_res["diagnostics"])

        dup_yaml = """
name: dup_model
tables:
  - name: TABLE_A
    name: TABLE_B
"""
        dup_res = validate_cortex_yaml(store, dup_yaml)
        assert dup_res["valid"] is False
        assert any(d["code"] == "SV_YAML_DUPLICATE_KEY" for d in dup_res["diagnostics"])

        # Probe #8: Required predicate inside SQL comment + nonsense RELATIONSHIPS
        commented_sv = """
        -- status != 'VOIDED'
        CREATE OR REPLACE SEMANTIC VIEW SV_COMMENT_BYPASS
          TABLES (a AS ANALYTICS.PUBLIC.TABLE_A PRIMARY KEY (a_id))
          RELATIONSHIPS (nonsense_garbage_entry)
          METRICS (a.cnt AS COUNT(a.a_id))
        ;
        """
        sv_res8 = validate_semantic_view_ddl(
            store, commented_sv, required_predicates=["status != 'VOIDED'"]
        )
        assert sv_res8["valid"] is False
        codes8 = {d["code"] for d in sv_res8["diagnostics"]}
        assert "SV_INVALID_RELATIONSHIP_SYNTAX" in codes8
        assert "SV_DROPPED_ELIGIBILITY_FILTER" in codes8

        # Probe #11: != vs <> equivalence in required_predicates
        diamond_sv = """
        CREATE OR REPLACE SEMANTIC VIEW SV_DIAMOND_OK
          TABLES (a AS ANALYTICS.PUBLIC.TABLE_A PRIMARY KEY (a_id))
          FACTS (a.valid_id AS CASE WHEN a.status <> 'VOIDED' THEN a.a_id ELSE NULL END)
          METRICS (a.cnt AS COUNT(a.valid_id))
        ;
        """
        sv_res11 = validate_semantic_view_ddl(
            store, diamond_sv, required_predicates=["status != 'VOIDED'"]
        )
        assert sv_res11["valid"] is True

        # Probe #14: build_migration_slice must break 2-table FK cycle A <-> B
        mig = build_migration_slice(store, target_tables=["TABLE_A", "TABLE_B"])
        assert len(mig["relationships"]) == 1


def test_codex_astra_probes_flow_top_level_where_direction_and_fanout(tmp_path: Path) -> None:
    """Probe #12: Single-SELECT WHERE filter in flow, direction ordering, and right-table PK binding in join fan-out."""
    from datagraph_slicer.flow import _assess_join_fan_out_risk

    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "dim_a.ddl").write_text(
        "CREATE TABLE ANALYTICS.PUBLIC.DIM_A (id NUMBER PRIMARY KEY, b_id NUMBER);",
        encoding="utf-8",
    )
    (ws / "stg_base.sql").write_text(
        "SELECT id, amount FROM raw_source WHERE status != 'CANCELLED'",
        encoding="utf-8",
    )
    (ws / "mart_rev.sql").write_text(
        "SELECT id, amount AS amount FROM {{ ref('stg_base') }} WHERE amount > 0",
        encoding="utf-8",
    )
    db_path = tmp_path / "flow.sqlite"
    with DataGraphStore(db_path) as store:
        store.sync(ws)
        # Left table has .id, right table DIM_A is joined on x.b_id (not x.id!) -> fan_out_risk must be 'possible'
        assert _assess_join_fan_out_risk(store, "LEFT JOIN DIM_A AS x ON left_tbl.id = x.b_id") == "possible"
        assert _assess_join_fan_out_risk(store, "LEFT JOIN DIM_A AS x ON left_tbl.a_id = x.id") == "none"

        fwd = trace_flow(store, metric="amount", from_target="mart_rev", direction="forward")
        bwd = trace_flow(store, metric="amount", from_target="mart_rev", direction="backward")
        assert any("CANCELLED" in f["predicate"] for f in fwd["chain"]["filters"])
        assert [s["step"] for s in fwd["steps"]] == list(reversed([s["step"] for s in bwd["steps"]]))


def test_codex_astra_probes_track3_grader_hardening(tmp_path: Path) -> None:
    """Probes #9, #10, #15: M06 constant query rejection, M01 target view/metric name enforcement, and sentinel PK uniqueness."""
    import sys

    repo_root = str(Path(__file__).resolve().parent.parent)
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from benchmarks.run_migration_suite_bench import (
        MIGRATION_TASKS,
        _init_duckdb_sentinel,
        _prepare_task_workspace,
        grade_migration_submission,
    )

    # Probe #15: Verify FACT_RETENTION_COHORTS sentinel has unique (tenant_id, cohort_month, account_id) tuples
    con = _init_duckdb_sentinel()
    dup_rows = con.execute(
        "SELECT tenant_id, cohort_month, account_id, COUNT(*) AS c FROM MARTS.FACT_RETENTION_COHORTS GROUP BY 1, 2, 3 HAVING COUNT(*) > 1"
    ).fetchall()
    assert dup_rows == []

    # Probe #9: M06 constant query SELECT CAST(0.96 AS DOUBLE) with no tables must fail
    m06 = next(t for t in MIGRATION_TASKS if t["id"].startswith("M06"))
    ws06 = tmp_path / "m06"
    ws06.mkdir()
    with _prepare_task_workspace(ws06, m06) as store06:
        cheating_yaml = """
name: cheat_model
verified_queries:
  - name: cheat_q
    question: nrr
    sql: SELECT CAST(0.96 AS DOUBLE) AS net_revenue_retention
"""
        res9 = grade_migration_submission(store06, m06, cheating_yaml)
        assert res9["passed"] is False
        codes9 = {i["code"] for i in res9["issues"]}
        assert "SV_YAML_SCHEMA_ERROR" in codes9
        assert "SV_TRIVIAL_VERIFIED_QUERY" in codes9

    # Probe #10: Renaming M01 target view or expected metric must fail
    m01 = next(t for t in MIGRATION_TASKS if t["id"].startswith("M01"))
    ws01 = tmp_path / "m01"
    ws01.mkdir()
    with _prepare_task_workspace(ws01, m01) as store01:
        renamed_sql = (
            m01["gold_sql"]
            .replace(m01["target_view"], "SV_WRONG_VIEW")
            .replace(m01["expected_metric"], "wrong_metric_name")
        )
        res10 = grade_migration_submission(store01, m01, renamed_sql)
        assert res10["passed"] is False
        assert any(i["code"] == "SV_SENTINEL_EXECUTION_FAILURE" for i in res10["issues"])


def test_rrsi_section_1_2_residual_adversarial_probes(tmp_path: Path) -> None:
    """Verify all 6 residual adversarial probes from Codex Astra's Section 1.2 audit."""
    import sys

    repo_root = str(Path(__file__).resolve().parent.parent)
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from benchmarks.run_migration_suite_bench import (
        MIGRATION_TASKS,
        _prepare_task_workspace,
        grade_migration_submission,
    )
    from datagraph_slicer.ingestor import is_ast_pii_masked
    from datagraph_slicer.validator import (
        _strip_sql_comments,
        validate_cortex_yaml,
        validate_semantic_view_ddl,
    )

    # 1. Cross-file DDL leaf collision: a.ddl and b.ddl defining DB_A.S.ORDERS and DB_B.S.ORDERS
    ws_ddl = tmp_path / "ws_ddl"
    ws_ddl.mkdir()
    (ws_ddl / "a.ddl").write_text("CREATE TABLE DB_A.S.ORDERS (id INT PRIMARY KEY);", encoding="utf-8")
    (ws_ddl / "b.ddl").write_text("CREATE TABLE DB_B.S.ORDERS (id INT PRIMARY KEY);", encoding="utf-8")
    with DataGraphStore(tmp_path / "cross_ddl.sqlite") as store_ddl:
        store_ddl.sync(ws_ddl)
        assert store_ddl.get_node("model:DB_A.S.ORDERS") is not None
        assert store_ddl.get_node("model:DB_B.S.ORDERS") is not None

    # 2. Correlated EXISTS subquery alias non-contamination + 3. Upstream mart source swap (`lineage_source_changed`)
    ws_base = tmp_path / "ws_base"
    ws_head = tmp_path / "ws_head"
    for w in (ws_base, ws_head):
        (w / "models").mkdir(parents=True)
        (w / "semantic_views").mkdir(parents=True)
        (w / "models" / "a.sql").write_text("SELECT id, amount FROM raw_a", encoding="utf-8")
        (w / "models" / "b.sql").write_text("SELECT id, amount FROM raw_b", encoding="utf-8")
        (w / "models" / "c.sql").write_text("SELECT id, amount FROM raw_c", encoding="utf-8")
        (w / "semantic_views" / "sv_corr.sql").write_text(
            """
            CREATE OR REPLACE SEMANTIC VIEW SV_CORR
              TABLES (
                m AS mart_corr PRIMARY KEY (id)
              )
              METRICS (
                m.total_rev AS SUM(m.total_amt)
              )
            ;
            """,
            encoding="utf-8",
        )

    # Correlated subquery reuses alias `b` inside EXISTS (SELECT 1 FROM c AS b)
    (ws_base / "models" / "mart_corr.sql").write_text(
        "SELECT b.id AS id, b.amount AS total_amt FROM {{ ref('a') }} AS b WHERE EXISTS (SELECT 1 FROM {{ ref('c') }} AS b WHERE b.id = 1)",
        encoding="utf-8",
    )
    (ws_head / "models" / "mart_corr.sql").write_text(
        "SELECT b.id AS id, b.amount AS total_amt FROM {{ ref('b') }} AS b WHERE EXISTS (SELECT 1 FROM {{ ref('c') }} AS b WHERE b.id = 1)",
        encoding="utf-8",
    )
    with DataGraphStore(tmp_path / "corr_base.sqlite") as sb, DataGraphStore(tmp_path / "corr_head.sqlite") as sh:
        sb.sync(ws_base)
        sh.sync(ws_head)
        proj_edges = sb.rows(
            "SELECT source_id, target_id FROM edges WHERE kind = 'PROJECTS_COLUMN' AND target_id = 'col:mart_corr.total_amt'"
        )
        # Must bind to `col:a.amount`, never `col:c.amount` from the inner EXISTS subquery
        assert [str(r["source_id"]) for r in proj_edges] == ["col:a.amount"]

        # Switching from ref('a') to ref('b') must emit breaking `lineage_source_changed`
        d = compute_data_delta(sb, sh)
        assert d["max_severity"] == "breaking"
        assert any(
            c["kind"] == "lineage_source_changed" and c["severity"] == "breaking"
            for c in d["metric_drift"]
        )

    # 4. Path-sensitive AST PII masking
    assert is_ast_pii_masked("SHA2(customer_email, 256)") is True
    assert is_ast_pii_masked("SHA2(customer_email, 256) || customer_email") is False
    assert is_ast_pii_masked("customer_email || SHA2(account_id, 256)") is False

    # 5. Quote-safe `_strip_sql_comments`, unused conditional FACTS, and malformed Cortex YAML
    assert _strip_sql_comments("SELECT 'a--b' AS x, 'c/*d*/e' AS y -- trailing comment").strip() == "SELECT 'a--b' AS x, 'c/*d*/e' AS y"

    ws_val = tmp_path / "ws_val"
    ws_val.mkdir()
    (ws_val / "schema.ddl").write_text(
        """
        CREATE TABLE ANALYTICS.MARTS.FACT_ORDERS (
            order_id BIGINT PRIMARY KEY,
            order_status VARCHAR(32),
            order_amount_usd DECIMAL(18,2)
        );
        """,
        encoding="utf-8",
    )
    with DataGraphStore(tmp_path / "val.sqlite") as sv_store:
        sv_store.sync(ws_val)
        # Unused conditional fact `unused_f` must NOT discharge required predicate on `m_rev`
        unused_fact_ddl = """
        CREATE OR REPLACE SEMANTIC VIEW SV_UNUSED_FACT
        TABLES (
          o AS ANALYTICS.MARTS.FACT_ORDERS PRIMARY KEY (order_id)
        )
        FACTS (
          o.unused_f AS CASE WHEN o.order_status = 'COMPLETED' THEN o.order_amount_usd ELSE 0 END
        )
        METRICS (
          o.m_rev AS SUM(o.order_amount_usd)
        );
        """
        res_uf = validate_semantic_view_ddl(
            sv_store,
            unused_fact_ddl,
            required_predicates=["order_status = 'COMPLETED'"],
        )
        assert res_uf["valid"] is False
        assert any(i["code"] == "SV_DROPPED_ELIGIBILITY_FILTER" for i in res_uf["issues"])

        # Malformed non-dict/non-list YAML fields must return SV_YAML_SCHEMA_ERROR cleanly
        bad_yaml = "name: t\ntables:\n  - name: t1\n    base_table: 1\n    dimensions: 1\nverified_queries: 1\n"
        res_ym = validate_cortex_yaml(sv_store, bad_yaml)
        assert res_ym["valid"] is False
        assert any(i["code"] == "SV_YAML_SCHEMA_ERROR" for i in res_ym["issues"])

    # 6. M06 comment-spoofed verified query must be caught by AST check
    import yaml

    m06 = next(t for t in MIGRATION_TASKS if t["id"].startswith("M06"))
    ws06 = tmp_path / "m06_spoof"
    ws06.mkdir()
    with _prepare_task_workspace(ws06, m06) as store06:
        doc06 = yaml.safe_load(m06["gold_yaml"])
        doc06["verified_queries"][0]["sql"] = (
            "SELECT CAST(0.96 AS DOUBLE) AS net_revenue_retention /* FACT_RETENTION_COHORTS SUM( */"
        )
        spoof_yaml = yaml.safe_dump(doc06, sort_keys=False)
        res_spoof = grade_migration_submission(store06, m06, spoof_yaml)
        assert res_spoof["passed"] is False
        assert any(i["code"] == "SV_TRIVIAL_VERIFIED_QUERY" for i in res_spoof["issues"])


def test_rrsi_workstream_a_steiner_subgraph_induction(tmp_path: Path) -> None:
    """Verify exact Dreyfus-Wagner Steiner-tree subgraph induction recovers omitted
    intermediate FK bridge tables (POLICIES) and legacy-view physical tables (DIM_FX_RATES).
    """
    from datagraph_slicer.validator import build_migration_slice

    ws = tmp_path / "ws_steiner"
    ws.mkdir()
    (ws / "schema.ddl").write_text(
        """
        CREATE TABLE ACME.PUBLIC.CUSTOMERS (
            CUSTOMER_ID NUMBER PRIMARY KEY,
            STATE VARCHAR(50)
        );
        CREATE TABLE ACME.PUBLIC.POLICIES (
            POLICY_ID NUMBER PRIMARY KEY,
            CUSTOMER_ID NUMBER NOT NULL,
            FOREIGN KEY (CUSTOMER_ID) REFERENCES ACME.PUBLIC.CUSTOMERS(CUSTOMER_ID)
        );
        CREATE TABLE ACME.PUBLIC.CLAIMS (
            CLAIM_ID NUMBER PRIMARY KEY,
            POLICY_ID NUMBER NOT NULL,
            CLAIM_AMOUNT NUMBER(18,2),
            FOREIGN KEY (POLICY_ID) REFERENCES ACME.PUBLIC.POLICIES(POLICY_ID)
        );
        CREATE TABLE ANALYTICS.MARTS.DIM_ACCOUNTS (
            tenant_id BIGINT NOT NULL,
            account_id BIGINT NOT NULL,
            PRIMARY KEY (tenant_id, account_id)
        );
        CREATE TABLE ANALYTICS.MARTS.FACT_INVOICES_LOCAL (
            tenant_id BIGINT NOT NULL,
            invoice_id BIGINT NOT NULL,
            account_id BIGINT NOT NULL,
            currency_code VARCHAR(3) NOT NULL,
            local_amount DECIMAL(18,2) NOT NULL,
            PRIMARY KEY (tenant_id, invoice_id),
            FOREIGN KEY (tenant_id, account_id) REFERENCES ANALYTICS.MARTS.DIM_ACCOUNTS(tenant_id, account_id)
        );
        CREATE TABLE ANALYTICS.MARTS.DIM_FX_RATES (
            rate_date DATE NOT NULL,
            from_currency VARCHAR(3) NOT NULL,
            usd_rate DECIMAL(18,6) NOT NULL,
            PRIMARY KEY (rate_date, from_currency)
        );
        """,
        encoding="utf-8",
    )
    (ws / "v_global_billing.sql").write_text(
        """
        CREATE OR REPLACE VIEW ANALYTICS.REPORTING.v_global_billing AS
        SELECT
            a.tenant_id,
            SUM(i.local_amount * fx.usd_rate) AS invoice_usd
        FROM ANALYTICS.MARTS.FACT_INVOICES_LOCAL i
        INNER JOIN ANALYTICS.MARTS.DIM_ACCOUNTS a
            ON i.tenant_id = a.tenant_id AND i.account_id = a.account_id
        INNER JOIN ANALYTICS.MARTS.DIM_FX_RATES fx
            ON i.currency_code = fx.from_currency
        GROUP BY a.tenant_id;
        """,
        encoding="utf-8",
    )

    with DataGraphStore(tmp_path / "steiner.sqlite") as store:
        store.sync(ws)
        # 1. Request only CUSTOMERS and CLAIMS -> must induce intermediate bridge table POLICIES
        slice_acme = build_migration_slice(store, target_tables=["CUSTOMERS", "CLAIMS"])
        table_names = {t["name"] for t in slice_acme["tables"]}
        assert "POLICIES" in table_names
        assert slice_acme["steiner_induction"]["bridge_tables_added"] == ["POLICIES"]

        # 2. Request only DIM_ACCOUNTS and FACT_INVOICES_LOCAL -> must discover v_global_billing and induce DIM_FX_RATES
        slice_fx = build_migration_slice(
            store,
            target_tables=["ANALYTICS.MARTS.DIM_ACCOUNTS", "ANALYTICS.MARTS.FACT_INVOICES_LOCAL"],
        )
        fx_tables = {t["qualified_name"] for t in slice_fx["tables"]}
        assert "ANALYTICS.MARTS.DIM_FX_RATES" in fx_tables
        assert "v_global_billing" in slice_fx["steiner_induction"]["connected_views"]


def test_rrsi_workstream_b_d_counterexample_oracle_and_multi_fact_fanout(tmp_path: Path) -> None:
    """Verify SpotIt+/VeriEQL v2 counterexample oracle (`audit_sentinel` + `_compare_result_bags`)
    and `SV_MULTI_FACT_FANOUT_RISK` static compiler diagnostic.
    """
    import sys

    repo_root = str(Path(__file__).resolve().parent.parent)
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from benchmarks.run_migration_suite_bench import (
        _compare_result_bags,
        _init_duckdb_counterexample_v2,
        _lower_multi_fact_semantic_view_to_duckdb,
    )
    from datagraph_slicer.validator import validate_semantic_view_ddl

    con = _init_duckdb_counterexample_v2()
    gold_multi_fact_sql = _lower_multi_fact_semantic_view_to_duckdb()

    # Gold vs Gold must be multiset equivalent:
    # ENTERPRISE: gross_order_usd = 250.0, captured_fee_usd = 5.0
    # SMB:        gross_order_usd = 300.0, captured_fee_usd = 9.0
    ok_gold, msg_gold = _compare_result_bags(con, gold_multi_fact_sql, gold_multi_fact_sql)
    assert ok_gold is True, msg_gold

    # Mutation 1:Naive multi-fact join without grain pre-aggregation inflates order 1001 (2 attempts -> +100.0)
    naive_fanout_sql = """
    SELECT
        a.account_tier AS account_tier,
        ROUND(COALESCE(SUM(CASE WHEN o.order_status = 'COMPLETED' THEN o.order_amount_usd ELSE 0 END), 0), 4) AS gross_order_usd,
        ROUND(COALESCE(SUM(CASE WHEN pa.attempt_status = 'CAPTURED' THEN pa.processor_fee_usd ELSE 0 END), 0), 4) AS captured_fee_usd
    FROM audit_sentinel.DIM_ACCOUNTS AS a
    LEFT JOIN audit_sentinel.FACT_ORDERS AS o
        ON a.tenant_id = o.tenant_id AND a.account_id = o.account_id
    LEFT JOIN audit_sentinel.FACT_PAYMENT_ATTEMPTS AS pa
        ON o.tenant_id = pa.tenant_id AND o.order_id = pa.order_id
    WHERE a.is_test_account = FALSE
    GROUP BY a.account_tier
    """
    ok_fanout, _ = _compare_result_bags(con, gold_multi_fact_sql, naive_fanout_sql)
    assert ok_fanout is False

    # Mutation 2: INNER JOIN instead of LEFT JOIN drops account 102 (order 1003 has 0 payment attempts)
    inner_join_loss_sql = gold_multi_fact_sql.replace(
        "LEFT JOIN fees_by_account AS f",
        "INNER JOIN fees_by_account AS f",
    )
    ok_inner, _ = _compare_result_bags(con, gold_multi_fact_sql, inner_join_loss_sql)
    assert ok_inner is False

    # Mutation 3: Omitting tenant_id in join cross-joins tenant 1 and tenant 2 on account_id = 101
    missing_tenant_sql = gold_multi_fact_sql.replace(
        "ON g.tenant_id = a.tenant_id AND g.account_id = a.account_id",
        "ON g.account_id = a.account_id",
    )
    ok_tenant, _ = _compare_result_bags(con, gold_multi_fact_sql, missing_tenant_sql)
    assert ok_tenant is False

    # Also verify static `SV_MULTI_FACT_FANOUT_RISK` diagnostic when a single metric expression
    # mixes columns across FACT_ORDERS (parent) and FACT_PAYMENT_ATTEMPTS (child 1:N)
    ws = tmp_path / "ws_fanout"
    ws.mkdir()
    (ws / "schema.ddl").write_text(
        """
        CREATE TABLE ANALYTICS.MARTS.FACT_ORDERS (
            tenant_id BIGINT NOT NULL,
            order_id BIGINT NOT NULL,
            order_amount_usd DECIMAL(18,2) NOT NULL,
            PRIMARY KEY (tenant_id, order_id)
        );
        CREATE TABLE ANALYTICS.MARTS.FACT_PAYMENT_ATTEMPTS (
            tenant_id BIGINT NOT NULL,
            attempt_id BIGINT NOT NULL,
            order_id BIGINT NOT NULL,
            processor_fee_usd DECIMAL(18,2) NOT NULL,
            PRIMARY KEY (tenant_id, attempt_id),
            FOREIGN KEY (tenant_id, order_id) REFERENCES ANALYTICS.MARTS.FACT_ORDERS(tenant_id, order_id)
        );
        """,
        encoding="utf-8",
    )
    with DataGraphStore(tmp_path / "fanout.sqlite") as store:
        store.sync(ws)
        mixed_grain_ddl = """
        CREATE OR REPLACE SEMANTIC VIEW SV_FANOUT_TEST
        TABLES (
          o AS ANALYTICS.MARTS.FACT_ORDERS PRIMARY KEY (tenant_id, order_id),
          pa AS ANALYTICS.MARTS.FACT_PAYMENT_ATTEMPTS PRIMARY KEY (tenant_id, attempt_id)
        )
        RELATIONSHIPS (
          pa_to_o AS pa (tenant_id, order_id) REFERENCES o (tenant_id, order_id)
        )
        METRICS (
          o.net_rev AS SUM(o.order_amount_usd - pa.processor_fee_usd)
        );
        """
        res = validate_semantic_view_ddl(store, mixed_grain_ddl)
        assert res["valid"] is False
        assert any(i["code"] == "SV_MULTI_FACT_FANOUT_RISK" for i in res["issues"])


def test_rrsi_workstream_c_zero_contamination_four_arm_prompts(tmp_path: Path) -> None:
    """Verify all 4 ablation arms share an identical `task_prompt_sha256` and never leak
    target SQL formulas in the task instruction.
    """
    import sys

    repo_root = str(Path(__file__).resolve().parent.parent)
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from benchmarks.run_migration_suite_bench import (
        MIGRATION_TASKS,
        _prepare_task_workspace,
        build_ablation_arm_prompt,
    )

    for idx, task in enumerate(MIGRATION_TASKS):
        ws = tmp_path / f"arm_ws_{idx}"
        ws.mkdir()
        with _prepare_task_workspace(ws, task) as store:
            bundles = [build_ablation_arm_prompt(store, task, arm) for arm in (0, 1, 2, 3)]
            hashes = {b["task_prompt_sha256"] for b in bundles}
            assert len(hashes) == 1
            # Ensure the neutral task prompt never leaks CASE WHEN or REFERENCES syntax
            assert "CASE WHEN" not in bundles[0]["task_prompt"]
            assert "REFERENCES" not in bundles[0]["task_prompt"]


def test_codex_astra_readiness_audit_probes(tmp_path: Path) -> None:
    """Verify all 8 adversarial probes from Codex Astra's real-world readiness audit."""
    import sys
    import yaml

    repo_root = str(Path(__file__).resolve().parent.parent)
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from benchmarks.run_migration_suite_bench import (
        MIGRATION_TASKS,
        _compare_result_bags,
        _init_duckdb_sentinel,
        _prepare_task_workspace,
        grade_migration_submission,
    )
    from datagraph_slicer.flow import _assess_join_fan_out_risk
    from datagraph_slicer.ingestor import is_ast_pii_masked
    from datagraph_slicer.slicer import _induce_relation_context
    from datagraph_slicer.validator import validate_semantic_view_ddl

    # 1. KMB fallback (k > 8 terminals) induces intermediate HUB & edges; unknown terminal sets complete=False
    ws_rel = tmp_path / "ws_rel"
    ws_rel.mkdir()
    ddl_lines = ["CREATE TABLE HUB (id INT PRIMARY KEY);"]
    for i in range(9):
        ddl_lines.append(f"CREATE TABLE LEAF{i} (id INT PRIMARY KEY, hub_id INT, FOREIGN KEY (hub_id) REFERENCES HUB(id));")
    (ws_rel / "schema.ddl").write_text("\n".join(ddl_lines), encoding="utf-8")
    with DataGraphStore(tmp_path / "rel.sqlite") as store_rel:
        store_rel.sync(ws_rel)
        ctx = _induce_relation_context(store_rel, {f"LEAF{i}" for i in range(9)}, include_connected_legacy_views=False)
        assert ctx.algorithm == "kmb" and ctx.complete is True
        assert "model:HUB" in ctx.relation_ids
        assert len(ctx.connector_edge_ids) == 9
        unknown = _induce_relation_context(store_rel, {"LEAF0", "MISSING"}, include_connected_legacy_views=False)
        assert unknown.complete is False

    # 2. _compare_result_bags checks column names, column types, and DuckDB enable_external_access=false
    con = _init_duckdb_sentinel()
    try:
        ext_access = con.execute("SELECT current_setting('enable_external_access')").fetchone()[0]
        assert ext_access is False
        assert _compare_result_bags(con, "SELECT 1 AS expected_name", "SELECT 1 AS other_name")[0] is False
        assert _compare_result_bags(con, "SELECT 1 AS v", "SELECT '1' AS v")[0] is False
        assert _compare_result_bags(con, "SELECT NULL AS v", "SELECT NULL AS v")[0] is True
    finally:
        con.close()

    # 3. M01 missing DIMENSIONS, M06 HAVING SUM spoof, M06 invalid extra VQ, and M06 multi-statement write
    m01 = next(t for t in MIGRATION_TASKS if t["id"].startswith("M01"))
    ws01 = tmp_path / "m01_dim"
    ws01.mkdir()
    with _prepare_task_workspace(ws01, m01) as store01:
        no_dims = m01["gold_sql"].replace("  DIMENSIONS (\n    da.segment AS da.segment\n  )\n", "")
        r01 = grade_migration_submission(store01, m01, no_dims)
        assert r01["passed"] is False

    m06 = next(t for t in MIGRATION_TASKS if t["id"].startswith("M06"))
    ws06 = tmp_path / "m06_audit"
    ws06.mkdir()
    with _prepare_task_workspace(ws06, m06) as store06:
        doc1 = yaml.safe_load(m06["gold_yaml"])
        doc1["verified_queries"][0]["sql"] = (
            "SELECT CAST(0.96 AS DOUBLE) AS net_revenue_retention FROM MARTS.FACT_RETENTION_COHORTS HAVING SUM(starting_arr_usd)>=0"
        )
        assert grade_migration_submission(store06, m06, yaml.safe_dump(doc1, sort_keys=False))["passed"] is False

        doc2 = yaml.safe_load(m06["gold_yaml"])
        doc2["verified_queries"].append({"name": "invalid_extra", "question": "invalid", "sql": "SELECT FROM"})
        assert grade_migration_submission(store06, m06, yaml.safe_dump(doc2, sort_keys=False))["passed"] is False

        doc3 = yaml.safe_load(m06["gold_yaml"])
        doc3["verified_queries"][0]["sql"] = (
            "SELECT SUM(starting_arr_usd) AS check_value FROM MARTS.FACT_RETENTION_COHORTS; "
            "CREATE TABLE audit_write_marker AS SELECT 1 AS n; "
            "SELECT CAST(0.96 AS DOUBLE) AS net_revenue_retention"
        )
        res3 = grade_migration_submission(store06, m06, yaml.safe_dump(doc3, sort_keys=False))
        assert res3["passed"] is False
        assert any(i["code"] == "SV_INVALID_VERIFIED_QUERY_STATEMENT" for i in res3["issues"])

    # 4. Semantic View predicate bypasses (OR TRUE, inverted branches, literal case, two metrics one unfiltered)
    ws_sv = tmp_path / "ws_sv"
    ws_sv.mkdir()
    (ws_sv / "schema.ddl").write_text(
        "CREATE TABLE ANALYTICS.MARTS.ORDERS (order_id INT PRIMARY KEY, order_status VARCHAR, amount DECIMAL(10,2));",
        encoding="utf-8",
    )
    with DataGraphStore(tmp_path / "sv.sqlite") as store_sv:
        store_sv.sync(ws_sv)
        for bad_expr in (
            "CASE WHEN o.order_status = 'COMPLETED' OR TRUE THEN o.amount ELSE 0 END",
            "CASE WHEN o.order_status = 'COMPLETED' THEN 0 ELSE o.amount END",
            "CASE WHEN o.order_status = 'completed' THEN o.amount ELSE 0 END",
        ):
            sql = f"CREATE OR REPLACE SEMANTIC VIEW SV_X TABLES (o AS ANALYTICS.MARTS.ORDERS PRIMARY KEY (order_id)) FACTS (o.f AS {bad_expr}) METRICS (o.m AS SUM(o.f));"
            res = validate_semantic_view_ddl(store_sv, sql, required_predicates=["order_status = 'COMPLETED'"])
            assert res["valid"] is False

        sql_two = "CREATE OR REPLACE SEMANTIC VIEW SV_X TABLES (o AS ANALYTICS.MARTS.ORDERS PRIMARY KEY (order_id)) METRICS (o.filtered AS SUM(CASE WHEN o.order_status='COMPLETED' THEN o.amount ELSE 0 END), o.raw AS SUM(o.amount));"
        assert validate_semantic_view_ddl(store_sv, sql_two, required_predicates=["order_status = 'COMPLETED'"])["valid"] is False

    # 5. PII masking whitelist & qualified policy check
    assert is_ast_pii_masked("customer_email", "anything") is False
    assert is_ast_pii_masked("customer_email", "GOVERNANCE.PII_EMAIL_MASK") is True
    assert is_ast_pii_masked("mask_identity(customer_email)", "") is False
    assert is_ast_pii_masked("SHA2(customer_email, 256)", "") is True

    # 6. Composite join fan-out conjunctive equality check
    ws_fo = tmp_path / "ws_fo"
    ws_fo.mkdir()
    (ws_fo / "schema.ddl").write_text("CREATE TABLE PARENT (tenant_id INT, id INT, PRIMARY KEY (tenant_id,id));", encoding="utf-8")
    with DataGraphStore(tmp_path / "fo.sqlite") as store_fo:
        store_fo.sync(ws_fo)
        assert _assess_join_fan_out_risk(store_fo, "JOIN PARENT AS p ON x.tenant_id=p.tenant_id AND x.id=p.id") == "none"
        assert _assess_join_fan_out_risk(store_fo, "JOIN PARENT AS p ON x.tenant_id=p.tenant_id AND x.id>p.id") == "possible"
        assert _assess_join_fan_out_risk(store_fo, "JOIN PARENT AS p ON x.tenant_id=p.tenant_id OR x.id=p.id") == "possible"
        assert _assess_join_fan_out_risk(store_fo, "JOIN PARENT AS p ON tenant_id=tenant_id AND id=id") == "possible"
        assert _assess_join_fan_out_risk(store_fo, "JOIN PARENT AS p ON p.tenant_id=p.tenant_id AND p.id=p.id") == "possible"


def test_codex_astra_anti_overfitting_and_ub_mode_probes(tmp_path: Path) -> None:
    """Verify all anti-overfitting, multi-table DDL column isolation, CASE ELSE/addend, DDL.csv collision, and grader isolation probes."""
    import sys

    repo_root = str(Path(__file__).resolve().parent.parent)
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    from benchmarks.run_hardest_data_benchmarks import (
        HARDEST_BENCHMARK_TASKS,
        _build_public_task_bundle,
        grade_task_sql,
    )
    from datagraph_slicer.ingestor import extract_workspace, parse_semantic_view_sql
    from datagraph_slicer.slicer import slice_semantic_context
    from datagraph_slicer.validator import (
        build_migration_slice,
        validate_cortex_yaml,
        validate_semantic_view_ddl,
    )

    # 1. Benchmark tasks have zero hardcoded slicer_hints or slice_tables, and reject SELECT * FROM __gold_v
    for t in HARDEST_BENCHMARK_TASKS:
        assert "slicer_hints" not in t
        assert "slice_tables" not in t
        bundle, sha = _build_public_task_bundle(t)
        assert len(sha) == 64 and t["task_prompt"] in bundle
        ok_cheese, _ = grade_task_sql(t, "SELECT * FROM __gold_v")
        assert ok_cheese is False

    # 2. Multi-table DDL column isolation across slice_semantic_context, validate_semantic_view_ddl, validate_cortex_yaml, and build_migration_slice
    ws_multi = tmp_path / "ws_multi"
    ws_multi.mkdir()
    (ws_multi / "schema.ddl").write_text(
        """
        CREATE TABLE A (id INT PRIMARY KEY, a_secret VARCHAR);
        CREATE TABLE B (id INT PRIMARY KEY, b_only VARCHAR);
        """,
        encoding="utf-8",
    )
    with DataGraphStore(tmp_path / "multi.sqlite") as store_m:
        store_m.sync(ws_multi)
        s_a = slice_semantic_context(store_m, ["A"], max_tokens=800, fmt="json")
        col_names_a = [c["name"] for c in s_a["columns"]]
        assert col_names_a == ["id", "a_secret"]

        bad_sv = "CREATE OR REPLACE SEMANTIC VIEW SV_AB TABLES (a AS A PRIMARY KEY (id)) DIMENSIONS (a.leaked AS a.b_only) METRICS (a.cnt AS COUNT(a.id));"
        sv_res = validate_semantic_view_ddl(store_m, bad_sv)
        assert sv_res["valid"] is False
        assert any(i["code"] == "SV_UNKNOWN_COLUMN" for i in sv_res["issues"])

        bad_yaml = """
name: ab_model
tables:
  - name: A
    base_table:
      database: DB
      schema: PUBLIC
      table: A
    primary_key:
      columns: [id]
    dimensions:
      - name: leaked
        expr: b_only
        data_type: TEXT
    measures:
      - name: cnt
        expr: id
        default_aggregation: count
        data_type: NUMBER
"""
        y_res = validate_cortex_yaml(store_m, bad_yaml)
        assert y_res["valid"] is False
        assert any(i["code"] == "SV_CORTEX_UNKNOWN_COLUMN" for i in y_res["issues"])

        mig = build_migration_slice(store_m, target_view="SV_A", target_tables=["A"], fmt="json")
        mig_cols = [c["name"] for c in mig["tables"][0]["columns"]]
        assert mig_cols == ["id", "a_secret"]

    # 3. Non-neutral CASE ELSE and unfiltered sibling addends are rejected by validate_semantic_view_ddl
    ws_case = tmp_path / "ws_case"
    ws_case.mkdir()
    (ws_case / "orders.ddl").write_text(
        "CREATE TABLE ANALYTICS.MARTS.ORDERS (order_id INT PRIMARY KEY, order_status VARCHAR, is_deleted BOOLEAN, amount DECIMAL(10,2));",
        encoding="utf-8",
    )
    with DataGraphStore(tmp_path / "case.sqlite") as store_c:
        store_c.sync(ws_case)
        for bypass_expr in (
            "SUM(CASE WHEN o.order_status = 'COMPLETED' THEN o.amount ELSE o.amount END)",
            "SUM(CASE WHEN o.order_status = 'COMPLETED' THEN o.amount ELSE 0 END + o.amount)",
            "SUM(CASE WHEN o.order_status = 'COMPLETED' THEN o.amount ELSE 0 END) + SUM(o.amount)",
        ):
            sql_b = f"CREATE OR REPLACE SEMANTIC VIEW SV_O TABLES (o AS ANALYTICS.MARTS.ORDERS PRIMARY KEY (order_id)) METRICS (o.m AS {bypass_expr});"
            res_b = validate_semantic_view_ddl(store_c, sql_b, required_predicates=["order_status = 'COMPLETED'"])
            assert res_b["valid"] is False

        # Predicate with AND inside IN / BETWEEN or multiple conjuncts works cleanly via AST splitter
        sql_ok = (
            "CREATE OR REPLACE SEMANTIC VIEW SV_O TABLES (o AS ANALYTICS.MARTS.ORDERS PRIMARY KEY (order_id)) "
            "METRICS (o.m AS SUM(CASE WHEN o.order_status = 'COMPLETED' AND o.is_deleted = FALSE THEN o.amount ELSE 0 END));"
        )
        res_ok = validate_semantic_view_ddl(
            store_c,
            sql_ok,
            required_predicates=["order_status = 'COMPLETED' AND is_deleted = FALSE"],
        )
        assert res_ok["valid"] is True

    # 4. DDL.csv and .ddl in the same directory preserve both files and both tables
    ws_csv = tmp_path / "ws_csv"
    ws_csv.mkdir()
    (ws_csv / "DDL.ddl").write_text("CREATE TABLE FROM_DDL (id INT PRIMARY KEY);", encoding="utf-8")
    (ws_csv / "DDL.csv").write_text("table_name,DDL\nFROM_CSV,\"CREATE TABLE FROM_CSV (id INT PRIMARY KEY);\"\n", encoding="utf-8")
    ext = extract_workspace(ws_csv)
    assert "DDL.ddl" in ext.files and "DDL.csv" in ext.files
    assert "model:FROM_DDL" in ext.nodes and "model:FROM_CSV" in ext.nodes

    # 5. General grain-to-dimension derivation in parse_semantic_view_sql works for arbitrary column names
    sv_custom = """
    -- @domain: billing
    -- @grain: tenant_uuid, billing_month
    CREATE OR REPLACE SEMANTIC VIEW SV_CUSTOM_BILLING
      TABLES (b AS BILLING.FACT_BILLS PRIMARY KEY (bill_id))
      DIMENSIONS (
        b.customer_tenant AS b.tenant_uuid,
        b.month_bucket AS DATE_TRUNC('month', b.billing_month)
      )
      METRICS (
        b.total_billed AS SUM(b.amount)
      );
    """
    v_node, children, _, _ = parse_semantic_view_sql("models/sv_custom.sql", sv_custom)
    assert v_node is not None
    m_node = next(c for c in children if c.kind == "measure")
    assert m_node.grain == "customer_tenant, month_bucket"







