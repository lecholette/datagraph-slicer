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

    # Rename table alias o -> ord in fact_order_fulfillment_revenue.sql without changing semantics
    booking_path = ws_head / "models" / "marts" / "fact_order_fulfillment_revenue.sql"
    booking_sql = """
WITH orders AS (
    SELECT
        ord.order_id,
        ord.charge_id,
        ord.dim_customer_id,
        ord.booking_status,
        ord.order_date,
        ord.gross_booking_amount
    FROM {{ ref('stg_orders') }} AS ord
    WHERE ord.booking_status != 'VOIDED'
),
recognized_orders AS (
    SELECT
        o.order_id,
        o.charge_id,
        o.dim_customer_id,
        o.booking_status,
        o.order_date,
        l.recognition_date,
        o.gross_booking_amount * fx.fx_rate_to_usd AS gross_booking_revenue_usd,
        l.revenue_usd AS revenue_usd
    FROM orders o
    INNER JOIN {{ ref('fact_subscription_ledger_revenue') }} l
        ON o.charge_id = l.charge_id
    LEFT JOIN {{ ref('stg_fx_rates') }} fx
        ON o.order_date = fx.rate_date
    WHERE o.booking_status != 'VOIDED'
      AND l.recognition_date IS NOT NULL
)
SELECT
    order_id,
    charge_id,
    dim_customer_id,
    booking_status,
    order_date,
    recognition_date,
    gross_booking_revenue_usd,
    revenue_usd
FROM recognized_orders
"""
    booking_path.write_text(booking_sql.strip() + "\n", encoding="utf-8")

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


