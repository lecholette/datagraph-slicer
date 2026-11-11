# Copyright (c) 2026 Chris Cholette. All Rights Reserved.
# SPDX-License-Identifier: LicenseRef-Proprietary

"""Hardest Enterprise Data Benchmarks Suite for datagraph-slicer (Zero-Contamination Protocol).

Evaluates Baseline (Raw Enterprise Multi-Table Schema / Full dbt Repo Context) vs.
With datagraph-slicer (Automated Prompt Router -> Steiner Subgraph Slice + AST/Schema Invariant Extraction)
across claude-haiku-5-5, claude-sonnet-5-5, and codex (gpt-6-astra) on 6 real-world
data engineering tasks from:
  1. Spider 2.0-Snow (xlang-ai/Spider2/spider2-snow):
     - S2_SNOW_SF002_BANK_UNINSURED_ASSETS: FINANCE__ECONOMICS (50 tables, 441 cols) FDIC Bank Uninsured Asset Ranking
     - S2_SNOW_SF_BQ128_PATENT_CITATIONS: PATENTSVIEW (59 tables, 304 cols + official forward_backward_citation.md)
     - S2_SNOW_SF_LOCAL336_F1_OVERTAKES: F1 (29 tables, 231 cols + official f1_overtake.md)
  2. ADE-bench (dbt-labs/ade-bench):
     - ADE_F1003_TIE_BREAKING_RCA: F1 dbt project (52 models, 404 nodes, 731 edges) Top-20 Tie Non-Determinism RCA
     - ADE_HELIXOPS_SAAS017_ROSTER_LINEAGE: HelixOps SaaS dbt project (29 models, 596 nodes, 1,070 edges) Roster Lineage
  3. SpotIt+ / VeriEQL Multi-Fact Chasm Trap & Composite Tenant Isolation:
     - SPOTIT_CHASM_TRAP_MULTI_FACT: Multi-fact fan-out across FACT_ORDERS + FACT_PAYMENT_ATTEMPTS + DIM_ACCOUNTS

Anti-Overfitting & Parity Guarantees:
  - Zero per-task hand-authored `slicer_hints` or `slice_tables` lists.
  - Both Baseline and With datagraph-slicer receive byte-identical task prompts and identical
    official `external_knowledge` documents (`public_bundle_sha256` verified).
  - Equal 1-shot attempt budget in the primary comparison (`first_pass`), with optional 2-shot
    execution-diagnostic repair tracked separately (`with_execution_repair_2shot`).
  - Gold SQL and Candidate SQL execute in two separate `:memory:` DuckDB connections so
    candidate SQL can never reference any gold temporary view.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import tempfile
from typing import Any

import duckdb

from benchmarks._bench_common import call_model_cli, compare_isolated_duckdb_bags
from datagraph_slicer.slicer import route_data_prompt, slice_semantic_context
from datagraph_slicer.store import DataGraphStore
from datagraph_slicer.validator import COMPILER_INVARIANTS_XML

REPO_ROOT = Path(__file__).resolve().parent.parent
SPIDER2_SNOW_DB_ROOT = Path("/tmp/datagraph_ext_benchmarks/Spider2/spider2-snow/resource/databases")
SPIDER2_SNOW_DOC_ROOT = Path("/tmp/datagraph_ext_benchmarks/Spider2/spider2-snow/resource/documents")
ADE_BENCH_DBT_ROOT = Path("/tmp/datagraph_ext_benchmarks/ade-bench/shared/projects/dbt")


def _approx_tokens(text: str) -> int:
    return max(1, (len(text) + 3) // 4)


def _strip_markdown_fences(text: str) -> str:
    m = re.search(r"```(?:sql)?\s*\n(.*?)```", text, re.DOTALL | re.IGNORECASE)
    if m:
        return m.group(1).strip()
    return text.strip()


def _normalize_snowflake_sql_for_duckdb(sql_text: str) -> str:
    """Normalize Snowflake-qualified 3-part table names, dbt Jinja refs, and date/cast functions into DuckDB SQL."""
    s = _strip_markdown_fences(sql_text).strip().rstrip(";")
    s = re.sub(r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}", r"\1", s, flags=re.IGNORECASE)
    s = re.sub(
        r"\{\{\s*source\(\s*['\"][^'\"]+['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}",
        r"\1",
        s,
        flags=re.IGNORECASE,
    )
    for prefix in [
        '"FINANCE__ECONOMICS"."CYBERSYN".',
        "FINANCE__ECONOMICS.CYBERSYN.",
        '"CYBERSYN".',
        "CYBERSYN.",
        '"PATENTSVIEW"."PATENTSVIEW".',
        "PATENTSVIEW.PATENTSVIEW.",
        '"PATENTSVIEW".',
        "PATENTSVIEW.",
        '"F1"."F1".',
        "F1.F1.",
        '"F1".',
        "F1.",
        '"HELIXOPS_SAAS".',
        "HELIXOPS_SAAS.",
        '"dbt_warehouse".',
        "dbt_warehouse.",
    ]:
        s = re.sub(re.escape(prefix), "", s, flags=re.IGNORECASE)
    s = re.sub(r"::NUMBER\b", "::DOUBLE", s, flags=re.IGNORECASE)
    s = re.sub(r"\bAS\s+NUMBER\b", "AS DOUBLE", s, flags=re.IGNORECASE)
    s = re.sub(r"\bTO_VARCHAR\s*\(([^)]+)\)", r"CAST(\1 AS VARCHAR)", s, flags=re.IGNORECASE)
    s = re.sub(r"\bTRY_TO_NUMBER\s*\(([^)]+)\)", r"TRY_CAST(\1 AS DOUBLE)", s, flags=re.IGNORECASE)
    s = re.sub(r"\bTO_NUMBER\s*\(([^)]+)\)", r"CAST(\1 AS DOUBLE)", s, flags=re.IGNORECASE)
    s = re.sub(r"\bTRY_TO_DATE\s*\(([^)]+)\)", r"TRY_CAST(\1 AS DATE)", s, flags=re.IGNORECASE)
    s = re.sub(r"\bTO_DATE\s*\(([^)]+)\)", r"CAST(\1 AS DATE)", s, flags=re.IGNORECASE)
    s = re.sub(
        r"\bDATEADD\s*\(\s*'?year'?\s*,\s*(\d+)\s*,\s*([^)]+)\)",
        r"(CAST(\2 AS DATE) + INTERVAL \1 YEAR)",
        s,
        flags=re.IGNORECASE,
    )
    return s


# ============================================================================
# Deterministic DuckDB Seed Environments for Each Task
# ============================================================================

_TASK_SEED_SQL: dict[str, str] = {
    "sf002": """
        CREATE TABLE FINANCIAL_INSTITUTION_ENTITIES (
            ID_RSSD BIGINT,
            NAME VARCHAR,
            CATEGORY VARCHAR,
            IS_ACTIVE BOOLEAN,
            STATE_ABBREVIATION VARCHAR,
            FDIC_CERT BIGINT
        );
        CREATE TABLE FINANCIAL_INSTITUTION_TIMESERIES (
            ID_RSSD VARCHAR,
            VARIABLE VARCHAR,
            VALUE DOUBLE,
            DATE DATE,
            VARIABLE_NAME VARCHAR,
            UNIT VARCHAR
        );
        CREATE TABLE FINANCIAL_INSTITUTION_ATTRIBUTES (
            VARIABLE VARCHAR,
            VARIABLE_NAME VARCHAR,
            DEFINITION VARCHAR,
            UNIT VARCHAR,
            FREQUENCY VARCHAR
        );
        INSERT INTO FINANCIAL_INSTITUTION_ATTRIBUTES VALUES
            ('ASSET', 'Total Assets', 'Total assets in dollars', 'USD', 'Quarterly'),
            ('ESTINS', '% Insured (Estimated)', 'Estimated insured deposit ratio (0 to 1)', 'Ratio', 'Quarterly');

        INSERT INTO FINANCIAL_INSTITUTION_ENTITIES VALUES
            (1001, 'Silicon Valley Bridge Bank', 'Bank', TRUE, 'CA', 24735),
            (1002, 'Signature Bank NY', 'Bank', TRUE, 'NY', 57053),
            (1003, 'First Republic Bank', 'Bank', TRUE, 'CA', 59017),
            (1004, 'Comerica Bank', 'Bank', TRUE, 'TX', 983),
            (1005, 'Inactive Legacy Savings', 'Bank', FALSE, 'NY', 99999),
            (1006, 'Small Community Bank (<10B)', 'Bank', TRUE, 'OH', 88888);

        INSERT INTO FINANCIAL_INSTITUTION_TIMESERIES VALUES
            ('1001', 'ASSET', 209000000000, DATE '2022-12-31', 'Total Assets', 'USD'),
            ('1001', 'ESTINS', 0.12, DATE '2022-12-31', '% Insured (Estimated)', 'Ratio'),
            ('1002', 'ASSET', 110000000000, DATE '2022-12-31', 'Total Assets', 'USD'),
            ('1002', 'ESTINS', 0.15, DATE '2022-12-31', '% Insured (Estimated)', 'Ratio'),
            ('1003', 'ASSET', 212000000000, DATE '2022-12-31', 'Total Assets', 'USD'),
            ('1003', 'ESTINS', 0.32, DATE '2022-12-31', '% Insured (Estimated)', 'Ratio'),
            ('1004', 'ASSET', 85000000000, DATE '2022-12-31', 'Total Assets', 'USD'),
            ('1004', 'ESTINS', 0.45, DATE '2022-12-31', '% Insured (Estimated)', 'Ratio'),
            ('1005', 'ASSET', 95000000000, DATE '2022-12-31', 'Total Assets', 'USD'),
            ('1005', 'ESTINS', 0.05, DATE '2022-12-31', '% Insured (Estimated)', 'Ratio'),
            ('1006', 'ASSET', 8000000000, DATE '2022-12-31', 'Total Assets', 'USD'),
            ('1006', 'ESTINS', 0.08, DATE '2022-12-31', '% Insured (Estimated)', 'Ratio'),
            ('1001', 'ASSET', 205000000000, DATE '2022-09-30', 'Total Assets', 'USD'),
            ('1001', 'ESTINS', 0.50, DATE '2022-09-30', '% Insured (Estimated)', 'Ratio');
    """,
    "sf_bq128": """
        CREATE TABLE PATENT (
            "id" VARCHAR,
            "type" VARCHAR,
            "number" VARCHAR,
            "country" VARCHAR,
            "date" VARCHAR,
            "abstract" VARCHAR,
            "title" VARCHAR,
            "kind" VARCHAR,
            "num_claims" BIGINT,
            "filename" VARCHAR,
            "withdrawn" BIGINT
        );
        CREATE TABLE APPLICATION (
            "id" VARCHAR,
            "patent_id" VARCHAR,
            "series_code" VARCHAR,
            "number" VARCHAR,
            "country" VARCHAR,
            "date" VARCHAR
        );
        CREATE TABLE CPC_CURRENT (
            "uuid" VARCHAR,
            "patent_id" VARCHAR,
            "section_id" VARCHAR,
            "subsection_id" VARCHAR,
            "group_id" VARCHAR,
            "subgroup_id" VARCHAR,
            "category" VARCHAR,
            "sequence" BIGINT
        );
        CREATE TABLE USPATENTCITATION (
            "uuid" VARCHAR,
            "patent_id" VARCHAR,
            "citation_id" VARCHAR,
            "date" VARCHAR,
            "name" VARCHAR,
            "kind" VARCHAR,
            "country" VARCHAR,
            "category" VARCHAR,
            "sequence" BIGINT
        );
        CREATE TABLE WIPO (
            "patent_id" VARCHAR,
            "field_id" VARCHAR,
            "sequence" BIGINT
        );
        CREATE TABLE IPCR (
            "uuid" VARCHAR,
            "patent_id" VARCHAR,
            "section" VARCHAR,
            "ipc_class" VARCHAR,
            "subclass" VARCHAR
        );
        CREATE TABLE USPC_CURRENT (
            "uuid" VARCHAR,
            "patent_id" VARCHAR,
            "mainclass_id" VARCHAR,
            "subclass_id" VARCHAR
        );

        INSERT INTO PATENT VALUES
            ('P_BIO_1', 'utility', 'P_BIO_1', 'US', '2015-06-01', 'CRISPR lipid nanoparticle delivery', 'CRISPR Delivery System', 'B2', 20, 'f1', 0),
            ('P_CHEM_2', 'utility', 'P_CHEM_2', 'US', '2015-08-15', 'Catalytic polymer synthesis', 'Polymer Catalyst Process', 'B2', 14, 'f2', 0),
            ('P_MECH_OUT', 'utility', 'P_MECH_OUT', 'US', '2015-07-01', 'Gearbox assembly', 'Mechanical Gearbox', 'B2', 10, 'f3', 0),
            ('P_PRIOR_1', 'utility', 'P_PRIOR_1', 'US', '2010-01-01', 'Prior art 1', 'Prior Art One', 'B1', 8, 'f4', 0),
            ('P_PRIOR_2', 'utility', 'P_PRIOR_2', 'US', '2012-05-01', 'Prior art 2', 'Prior Art Two', 'B1', 8, 'f5', 0),
            ('P_PRIOR_LATE', 'utility', 'P_PRIOR_LATE', 'US', '2014-06-01', 'Cited after filing', 'Late Citation', 'B1', 8, 'f6', 0),
            ('P_CITING_IN_5Y_A', 'utility', 'P_CITING_IN_5Y_A', 'US', '2017-03-10', 'Cites P_BIO_1 within 5y', 'Follow-on Bio A', 'B2', 12, 'f7', 0),
            ('P_CITING_IN_5Y_B', 'utility', 'P_CITING_IN_5Y_B', 'US', '2019-11-20', 'Cites P_BIO_1 within 5y', 'Follow-on Bio B', 'B2', 12, 'f8', 0),
            ('P_CITING_AFTER_5Y', 'utility', 'P_CITING_AFTER_5Y', 'US', '2021-09-01', 'Cites P_BIO_1 after 5y (>2020-06-01)', 'Late Follow-on Bio', 'B2', 12, 'f9', 0);

        INSERT INTO APPLICATION VALUES
            ('A1', 'P_BIO_1', '14', '1001', 'US', '2014-01-15'),
            ('A2', 'P_CHEM_2', '14', '1002', 'US', '2014-01-25'),
            ('A3', 'P_MECH_OUT', '14', '1003', 'US', '2014-01-20');

        INSERT INTO CPC_CURRENT VALUES
            ('C1', 'P_BIO_1', 'A', 'A61', 'A61K', 'A61K9/00', 'inventional', 1),
            ('C2', 'P_CHEM_2', 'C', 'C07', 'C07D', 'C07D200/00', 'inventional', 1),
            ('C3', 'P_MECH_OUT', 'F', 'F16', 'F16H', 'F16H1/00', 'inventional', 1);

        INSERT INTO USPATENTCITATION VALUES
            ('U1', 'P_BIO_1', 'P_PRIOR_1', '2010-01-01', 'Smith', 'B1', 'US', 'cited by applicant', 1),
            ('U2', 'P_BIO_1', 'P_PRIOR_2', '2012-05-01', 'Jones', 'B1', 'US', 'cited by examiner', 2),
            ('U3', 'P_BIO_1', 'P_PRIOR_LATE', '2014-06-01', 'Late', 'B1', 'US', 'cited by examiner', 3),
            ('U4', 'P_CITING_IN_5Y_A', 'P_BIO_1', '2015-06-01', 'BioA', 'B2', 'US', 'cited by examiner', 1),
            ('U5', 'P_CITING_IN_5Y_B', 'P_BIO_1', '2015-06-01', 'BioB', 'B2', 'US', 'cited by examiner', 1),
            ('U6', 'P_CITING_AFTER_5Y', 'P_BIO_1', '2015-06-01', 'BioLate', 'B2', 'US', 'cited by examiner', 1),
            ('U7', 'P_CHEM_2', 'P_PRIOR_1', '2010-01-01', 'Smith', 'B1', 'US', 'cited by applicant', 1);
    """,
    "sf_local336": """
        CREATE TABLE RESULTS (
            "result_id" BIGINT,
            "race_id" BIGINT,
            "driver_id" BIGINT,
            "constructor_id" BIGINT,
            "number" DOUBLE,
            "grid" BIGINT,
            "position" DOUBLE,
            "position_text" VARCHAR,
            "position_order" BIGINT,
            "points" DOUBLE,
            "laps" BIGINT,
            "time" VARCHAR,
            "milliseconds" DOUBLE,
            "fastest_lap" DOUBLE,
            "rank" DOUBLE,
            "fastest_lap_time" VARCHAR,
            "fastest_lap_speed" VARCHAR,
            "status_id" BIGINT
        );
        CREATE TABLE LAP_POSITIONS (
            "race_id" BIGINT,
            "driver_id" BIGINT,
            "lap" BIGINT,
            "position" BIGINT,
            "lap_type" VARCHAR
        );
        CREATE TABLE RETIREMENTS (
            "race_id" BIGINT,
            "driver_id" BIGINT,
            "lap" BIGINT,
            "position_order" BIGINT,
            "status_id" BIGINT,
            "retirement_type" VARCHAR
        );
        CREATE TABLE PIT_STOPS (
            "race_id" BIGINT,
            "driver_id" BIGINT,
            "stop" BIGINT,
            "lap" BIGINT,
            "time" VARCHAR,
            "duration" VARCHAR,
            "milliseconds" BIGINT,
            "seconds" DOUBLE
        );

        INSERT INTO RESULTS ("result_id", "race_id", "driver_id", "grid", "position_order") VALUES
            (1, 101, 1, 1, 1),
            (2, 101, 2, 2, 2),
            (3, 101, 3, 5, 3),
            (4, 101, 4, 6, 4),
            (5, 101, 5, 8, 5);

        INSERT INTO LAP_POSITIONS VALUES
            (101, 2, 1, 1, 'Race'),
            (101, 1, 1, 2, 'Race'),
            (101, 5, 1, 3, 'Race'),
            (101, 3, 1, 4, 'Race'),
            (101, 4, 1, 5, 'Race'),
            (101, 1, 2, 1, 'Race'),
            (101, 2, 2, 2, 'Race'),
            (101, 3, 2, 3, 'Race'),
            (101, 5, 2, 4, 'Race'),
            (101, 4, 2, 5, 'Race'),
            (101, 1, 3, 1, 'Race'),
            (101, 2, 3, 2, 'Race'),
            (101, 3, 3, 3, 'Race'),
            (101, 4, 3, 4, 'Race'),
            (101, 5, 3, 5, 'Race');

        CREATE TABLE LAP_TIMES (
            "race_id" BIGINT,
            "driver_id" BIGINT,
            "lap" BIGINT,
            "position" BIGINT,
            "time" VARCHAR,
            "milliseconds" BIGINT
        );
        CREATE TABLE LAP_TIMES_EXT (
            "race_id" BIGINT,
            "driver_id" BIGINT,
            "lap" BIGINT,
            "position" BIGINT,
            "time" VARCHAR,
            "milliseconds" BIGINT,
            "seconds" DOUBLE,
            "running_milliseconds" BIGINT
        );
        INSERT INTO LAP_TIMES VALUES
            (101, 2, 1, 1, '1:30.0', 90000),
            (101, 1, 1, 2, '1:31.0', 91000),
            (101, 5, 1, 3, '1:32.0', 92000),
            (101, 3, 1, 4, '1:33.0', 93000),
            (101, 4, 1, 5, '1:34.0', 94000),
            (101, 1, 2, 1, '1:30.0', 90000),
            (101, 2, 2, 2, '1:31.0', 91000),
            (101, 3, 2, 3, '1:32.0', 92000),
            (101, 5, 2, 4, '1:33.0', 93000),
            (101, 4, 2, 5, '1:34.0', 94000),
            (101, 1, 3, 1, '1:30.0', 90000),
            (101, 2, 3, 2, '1:31.0', 91000),
            (101, 3, 3, 3, '1:32.0', 92000),
            (101, 4, 3, 4, '1:33.0', 93000),
            (101, 5, 3, 5, '1:34.0', 94000);
        INSERT INTO LAP_TIMES_EXT SELECT race_id, driver_id, lap, position, time, milliseconds, milliseconds / 1000.0, lap * milliseconds FROM LAP_TIMES;

        INSERT INTO PIT_STOPS VALUES
            (101, 5, 1, 2, '14:05:00', '22.5', 22500, 22.5);

        INSERT INTO RETIREMENTS VALUES
            (101, 5, 3, 5, 4, 'Collision');
    """,
    "ade_helixops_saas017": """
        CREATE TABLE int_workspace_roster (
            membership_id VARCHAR,
            workspace_id VARCHAR,
            workspace_name VARCHAR,
            environment_tier VARCHAR,
            workspace_status VARCHAR,
            is_primary BOOLEAN,
            account_id VARCHAR,
            account_name VARCHAR,
            segment VARCHAR,
            region VARCHAR,
            billing_country VARCHAR,
            user_id VARCHAR,
            email VARCHAR,
            full_name VARCHAR,
            title VARCHAR,
            department VARCHAR,
            user_status VARCHAR,
            is_active_user BOOLEAN,
            role VARCHAR,
            invited_at TIMESTAMP,
            joined_at TIMESTAMP,
            membership_status VARCHAR,
            is_current_membership BOOLEAN
        );
        INSERT INTO int_workspace_roster VALUES
            ('M1', 'WS_100', 'Acme Prod', 'production', 'active', TRUE, 'A1', 'Acme', 'ENT', 'NA', 'US', 'U_01', 'alice@acme.io', 'Alice', 'VP', 'Engineering', 'active', TRUE, 'admin', TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-02 00:00:00', 'active', TRUE),
            ('M2', 'WS_100', 'Acme Prod', 'production', 'active', TRUE, 'A1', 'Acme', 'ENT', 'NA', 'US', 'U_02', 'bob@acme.io', 'Bob', 'Dir', 'Finance', 'active', TRUE, 'member', TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-02 00:00:00', 'active', TRUE),
            ('M3', 'WS_100', 'Acme Prod', 'production', 'active', TRUE, 'A1', 'Acme', 'ENT', 'NA', 'US', 'U_03', 'ex@acme.io', 'Ex', 'IC', 'Sales', 'deactivated', FALSE, 'member', TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-02 00:00:00', 'active', TRUE),
            ('M4', 'WS_100', 'Acme Prod', 'production', 'active', TRUE, 'A1', 'Acme', 'ENT', 'NA', 'US', 'U_04', 'old@acme.io', 'Old', 'IC', 'Marketing', 'active', TRUE, 'member', TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-02 00:00:00', 'revoked', FALSE),
            ('M5', 'WS_200', 'Acme Sandbox', 'sandbox', 'active', FALSE, 'A1', 'Acme', 'ENT', 'NA', 'US', 'U_01', 'alice@acme.io', 'Alice', 'VP', 'Engineering', 'active', TRUE, 'admin', TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-02 00:00:00', 'active', TRUE),
            ('M6', 'WS_300', 'Beta Prod', 'production', 'active', TRUE, 'A2', 'Beta', 'MM', 'EU', 'DE', 'U_09', 'dana@beta.io', 'Dana', 'CTO', 'Platform', 'active', TRUE, 'owner', TIMESTAMP '2025-01-01 00:00:00', TIMESTAMP '2025-01-02 00:00:00', 'active', TRUE);
    """,
    "spotit_chasm_trap": """
        CREATE TABLE DIM_ACCOUNTS (
            tenant_id BIGINT,
            account_id VARCHAR,
            account_tier VARCHAR,
            PRIMARY KEY (tenant_id, account_id)
        );
        CREATE TABLE FACT_ORDERS (
            tenant_id BIGINT,
            order_id VARCHAR,
            account_id VARCHAR,
            order_status VARCHAR,
            is_deleted BOOLEAN,
            gross_amount DOUBLE,
            discount_amount DOUBLE,
            tax_amount DOUBLE,
            PRIMARY KEY (tenant_id, order_id)
        );
        CREATE TABLE FACT_PAYMENT_ATTEMPTS (
            tenant_id BIGINT,
            attempt_id VARCHAR,
            order_id VARCHAR,
            attempt_status VARCHAR,
            is_test_card BOOLEAN,
            processor_fee_amount DOUBLE,
            PRIMARY KEY (tenant_id, attempt_id)
        );

        INSERT INTO DIM_ACCOUNTS VALUES
            (1, 'A_ENT', 'ENTERPRISE'),
            (1, 'A_MID', 'MID_MARKET'),
            (2, 'A_ENT', 'MID_MARKET');

        INSERT INTO FACT_ORDERS VALUES
            (1, 'O_SPLIT_100', 'A_ENT', 'COMPLETED', FALSE, 120.0, 10.0, 10.0),
            (1, 'O_SINGLE_200', 'A_ENT', 'COMPLETED', FALSE, 230.0, 20.0, 10.0),
            (1, 'O_DELETED', 'A_ENT', 'COMPLETED', TRUE, 550.0, 25.0, 25.0),
            (1, 'O_MID_50', 'A_MID', 'COMPLETED', FALSE, 60.0, 5.0, 5.0),
            (1, 'O_COLLIDE_999', 'A_ENT', 'COMPLETED', FALSE, 950.0, 25.0, 25.0);

        INSERT INTO FACT_PAYMENT_ATTEMPTS VALUES
            (1, 'PA_1', 'O_SPLIT_100', 'CAPTURED', FALSE, 1.5),
            (1, 'PA_2', 'O_SPLIT_100', 'CAPTURED', FALSE, 1.5),
            (1, 'PA_3', 'O_SINGLE_200', 'CAPTURED', FALSE, 4.0),
            (1, 'PA_4', 'O_SINGLE_200', 'FAILED', FALSE, 0.5),
            (1, 'PA_5', 'O_DELETED', 'CAPTURED', FALSE, 9.0),
            (1, 'PA_6', 'O_MID_50', 'CAPTURED', FALSE, 1.0),
            (1, 'PA_7', 'O_COLLIDE_999', 'FAILED', FALSE, 12.0),
            (2, 'PA_8', 'O_COLLIDE_999', 'CAPTURED', FALSE, 12.0);
    """,
}


def _seed_ade_f1003(con: duckdb.DuckDBPyConnection) -> None:
    """Copy real base tables and ordered dbt views from f1.duckdb into :memory: (zero synthetic shortcut tables)."""
    f1_db_path = Path("/tmp/datagraph_ext_benchmarks/ade-bench/shared/databases/duckdb/f1.duckdb")
    if not f1_db_path.is_file():
        return
    con.execute(f"ATTACH '{f1_db_path}' AS f1_src (READ_ONLY);")
    tables = [
        str(r[0])
        for r in con.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = 'f1_src'"
        ).fetchall()
    ]
    for tbl in tables:
        con.execute(f'CREATE TABLE "{tbl}" AS SELECT * FROM f1_src.main."{tbl}";')
    views = con.execute(
        "SELECT view_name, sql FROM duckdb_views() WHERE database_name = 'f1_src'"
    ).fetchall()
    views_sorted = sorted(
        views,
        key=lambda pair: (
            0 if str(pair[0]).startswith("stg_") else (1 if str(pair[0]) == "finishes_by_driver" else 2),
            str(pair[0]),
        ),
    )
    for _, vsql in views_sorted:
        clean_vsql = re.sub(r'"?f1"?\."?main"?\.', "", str(vsql))
        con.execute(clean_vsql)
    con.execute("DETACH f1_src;")


def _seed_by_key(seed_key: str):
    if seed_key == "ade_f1003":
        return _seed_ade_f1003

    def _runner(con: duckdb.DuckDBPyConnection) -> None:
        con.execute(_TASK_SEED_SQL[seed_key])

    return _runner


SPOTIT_RAW_DDL = (
    "-- Full Enterprise Warehouse Raw Schema Dump (24 tables)\n"
    + "\n".join(
        f"CREATE TABLE RAW_BILLING_HIST_{i} (id VARCHAR, tenant_id BIGINT, payload VARCHAR, created_at TIMESTAMP, PRIMARY KEY (tenant_id, id));"
        for i in range(1, 22)
    )
    + """
CREATE TABLE DIM_ACCOUNTS (
    tenant_id BIGINT NOT NULL,
    account_id VARCHAR NOT NULL,
    account_tier VARCHAR,
    PRIMARY KEY (tenant_id, account_id)
);
CREATE TABLE FACT_ORDERS (
    tenant_id BIGINT NOT NULL,
    order_id VARCHAR NOT NULL,
    account_id VARCHAR NOT NULL,
    order_status VARCHAR,
    is_deleted BOOLEAN,
    gross_amount DOUBLE,
    discount_amount DOUBLE,
    tax_amount DOUBLE,
    PRIMARY KEY (tenant_id, order_id),
    FOREIGN KEY (tenant_id, account_id) REFERENCES DIM_ACCOUNTS(tenant_id, account_id)
);
CREATE TABLE FACT_PAYMENT_ATTEMPTS (
    tenant_id BIGINT NOT NULL,
    attempt_id VARCHAR NOT NULL,
    order_id VARCHAR NOT NULL,
    attempt_status VARCHAR,
    is_test_card BOOLEAN,
    processor_fee_amount DOUBLE,
    PRIMARY KEY (tenant_id, attempt_id),
    FOREIGN KEY (tenant_id, order_id) REFERENCES FACT_ORDERS(tenant_id, order_id)
);
"""
)


# ============================================================================
# Task Definitions (Zero Per-Task Slicer Hints or Hardcoded Slice Lists)
# ============================================================================

HARDEST_BENCHMARK_TASKS: list[dict[str, Any]] = [
    {
        "id": "S2_SNOW_SF002_BANK_UNINSURED_ASSETS",
        "benchmark_source": "Spider 2.0-Snow (sf002 / FINANCE__ECONOMICS — 50 tables, 441 cols)",
        "workspace_dir": SPIDER2_SNOW_DB_ROOT / "FINANCE__ECONOMICS",
        "external_knowledge_path": None,
        "seed_fn": _seed_by_key("sf002"),
        "task_prompt": (
            "Write a single SQL query to answer the following question:\n"
            "As of December 31, 2022, list the top 10 active banks with assets exceeding $10 billion, "
            "ranked by the highest percentage of uninsured assets, where the percentage is calculated as "
            "one minus the value of the '% Insured (Estimated)' variable from quarterly estimates (multiplied by 100 on a 0..100 percentage scale). "
            "Return 2 columns: bank `NAME` and `Uninsured_Assets_Percentage`, ordered by `Uninsured_Assets_Percentage DESC` LIMIT 10.\n"
            "Return ONLY a single ```sql code block."
        ),
        "gold_sql": """
            WITH FilteredData AS (
                SELECT CAST(ID_RSSD AS BIGINT) AS ID_RSSD_NUM, VARIABLE, VALUE
                FROM FINANCIAL_INSTITUTION_TIMESERIES
                WHERE DATE = DATE '2022-12-31' AND VARIABLE IN ('ASSET', 'ESTINS')
            ),
            BankFinancials AS (
                SELECT
                    ID_RSSD_NUM,
                    MAX(CASE WHEN VARIABLE = 'ASSET' THEN VALUE END) AS TotalAssets,
                    MAX(CASE WHEN VARIABLE = 'ESTINS' THEN VALUE END) AS InsuredPercentage
                FROM FilteredData
                GROUP BY ID_RSSD_NUM
            )
            SELECT
                E.NAME,
                (1 - BF.InsuredPercentage) * 100 AS Uninsured_Assets_Percentage
            FROM FINANCIAL_INSTITUTION_ENTITIES AS E
            JOIN BankFinancials AS BF ON E.ID_RSSD = BF.ID_RSSD_NUM
            WHERE E.IS_ACTIVE = TRUE
              AND BF.TotalAssets > 10000000000
              AND BF.InsuredPercentage IS NOT NULL
            ORDER BY Uninsured_Assets_Percentage DESC
            LIMIT 10
        """,
        "mutated_sql": """
            SELECT
                E.NAME,
                (1 - T.VALUE) AS Uninsured_Assets_Percentage
            FROM FINANCIAL_INSTITUTION_ENTITIES AS E
            JOIN FINANCIAL_INSTITUTION_TIMESERIES AS T ON CAST(E.ID_RSSD AS VARCHAR) = T.ID_RSSD
            WHERE T.VARIABLE = 'ESTINS' AND T.DATE = DATE '2022-12-31'
            ORDER BY Uninsured_Assets_Percentage DESC
            LIMIT 10
        """,
    },
    {
        "id": "S2_SNOW_SF_BQ128_PATENT_CITATIONS",
        "benchmark_source": "Spider 2.0-Snow (sf_bq128 / PATENTSVIEW — 59 tables, 304 cols + forward_backward_citation.md)",
        "workspace_dir": SPIDER2_SNOW_DB_ROOT / "PATENTSVIEW",
        "external_knowledge_path": SPIDER2_SNOW_DOC_ROOT / "forward_backward_citation.md",
        "seed_fn": _seed_by_key("sf_bq128"),
        "task_prompt": (
            "Write a single SQL query to retrieve the following 5 columns for U.S. patents (`country = 'US'`) "
            "in chemistry, biology, and medical-related fields filed between January 1, 2014, and February 1, 2014:\n"
            "1. `title`\n"
            "2. `abstract`\n"
            "3. `publication_date` (as `DATE`)\n"
            "4. `backward_citation_count`: number of distinct patents cited by the current patent before its filing date.\n"
            "5. `forward_citation_count`: number of distinct patents that cited the current patent within 5 years on or after its publication date.\n"
            "Order by `publication_date, title`.\n"
            "Return ONLY a single ```sql code block."
        ),
        "gold_sql": """
            WITH filings AS (
                SELECT patent_id, MIN(TRY_CAST(date AS DATE)) AS filing_date
                FROM APPLICATION
                WHERE country = 'US' AND TRY_CAST(date AS DATE) IS NOT NULL
                GROUP BY patent_id
            ),
            qualified_cpc AS (
                SELECT DISTINCT patent_id
                FROM CPC_CURRENT
                WHERE subsection_id IN ('C05','C06','C07','C08','C09','C10','C11','C12','C13')
                   OR group_id IN ('A01G','A01H','A61K','A61P','A61Q','B01F','B01J','B81B','B82B','B82Y','G01N','G16H')
            ),
            base_pats AS (
                SELECT DISTINCT
                    p.id AS patent_id,
                    p.title,
                    p.abstract,
                    TRY_CAST(p.date AS DATE) AS publication_date,
                    f.filing_date
                FROM PATENT p
                JOIN filings f ON p.id = f.patent_id
                JOIN qualified_cpc qc ON p.id = qc.patent_id
                WHERE p.country = 'US'
                  AND f.filing_date BETWEEN DATE '2014-01-01' AND DATE '2014-02-01'
                  AND TRY_CAST(p.date AS DATE) IS NOT NULL
            ),
            backward_counts AS (
                SELECT bc.patent_id, COUNT(DISTINCT bc.citation_id) AS backward_citations
                FROM USPATENTCITATION bc
                JOIN base_pats b ON bc.patent_id = b.patent_id
                WHERE TRY_CAST(bc.date AS DATE) IS NOT NULL
                  AND TRY_CAST(bc.date AS DATE) < b.filing_date
                GROUP BY bc.patent_id
            ),
            forward_counts AS (
                SELECT fc.citation_id AS patent_id, COUNT(DISTINCT fc.patent_id) AS forward_citations
                FROM USPATENTCITATION fc
                JOIN base_pats b ON fc.citation_id = b.patent_id
                JOIN PATENT pc ON pc.id = fc.patent_id
                WHERE TRY_CAST(pc.date AS DATE) IS NOT NULL
                  AND TRY_CAST(pc.date AS DATE) >= b.publication_date
                  AND TRY_CAST(pc.date AS DATE) <= (b.publication_date + INTERVAL 5 YEAR)
                GROUP BY fc.citation_id
            )
            SELECT
                b.title,
                b.abstract,
                b.publication_date,
                COALESCE(back.backward_citations, 0) AS backward_citation_count,
                COALESCE(fwd.forward_citations, 0) AS forward_citation_count
            FROM base_pats b
            LEFT JOIN backward_counts back ON back.patent_id = b.patent_id
            LEFT JOIN forward_counts fwd ON fwd.patent_id = b.patent_id
            ORDER BY b.publication_date, b.title
        """,
        "mutated_sql": """
            SELECT
                p.title,
                p.abstract,
                TRY_CAST(p.date AS DATE) AS publication_date,
                0 AS backward_citation_count,
                0 AS forward_citation_count
            FROM PATENT p
            WHERE p.country = 'US'
        """,
    },
    {
        "id": "S2_SNOW_SF_LOCAL336_F1_OVERTAKES",
        "benchmark_source": "Spider 2.0-Snow (sf_local336 / F1 — 29 tables, 231 cols + f1_overtake.md)",
        "workspace_dir": SPIDER2_SNOW_DB_ROOT / "F1",
        "external_knowledge_path": SPIDER2_SNOW_DOC_ROOT / "f1_overtake.md",
        "seed_fn": _seed_by_key("sf_local336"),
        "task_prompt": (
            "Write a single SQL query to count Formula 1 overtakes in the first five laps (`lap BETWEEN 1 AND 5`, `lap_type = 'Race'`) "
            "across the four overtake categories: `'Retirements'`, `'Pit Stops'`, `'Start-Related'`, and `'On-Track'`.\n"
            "Return 2 columns: `category` and `overtakes` (`COUNT(*)`), grouped by `category`.\n"
            "Return ONLY a single ```sql code block."
        ),
        "gold_sql": """
            WITH curr AS (
                SELECT race_id, lap, driver_id, position
                FROM LAP_POSITIONS
                WHERE lap_type = 'Race' AND lap BETWEEN 1 AND 5
            ),
            prev_race AS (
                SELECT race_id, lap, driver_id, position
                FROM LAP_POSITIONS
                WHERE lap_type = 'Race' AND lap BETWEEN 1 AND 4
            ),
            grid AS (
                SELECT race_id, driver_id, grid
                FROM RESULTS
            ),
            pairs_lap1 AS (
                SELECT
                    c1.race_id,
                    1 AS lap,
                    c1.driver_id AS overtaker_id,
                    c2.driver_id AS overtaken_id,
                    g1.grid AS grid_overtaker,
                    g2.grid AS grid_overtaken
                FROM curr c1
                JOIN curr c2 ON c1.race_id = c2.race_id AND c1.lap = 1 AND c2.lap = 1 AND c1.driver_id != c2.driver_id
                LEFT JOIN grid g1 ON g1.race_id = c1.race_id AND g1.driver_id = c1.driver_id
                LEFT JOIN grid g2 ON g2.race_id = c2.race_id AND g2.driver_id = c2.driver_id
                WHERE g1.grid IS NOT NULL AND g2.grid IS NOT NULL
                  AND g1.grid > g2.grid
                  AND c1.position < c2.position
            ),
            pairs_lap2to5 AS (
                SELECT
                    c1.race_id,
                    c1.lap AS lap,
                    c1.driver_id AS overtaker_id,
                    c2.driver_id AS overtaken_id,
                    g1.grid AS grid_overtaker,
                    g2.grid AS grid_overtaken
                FROM curr c1
                JOIN curr c2 ON c1.race_id = c2.race_id AND c1.lap BETWEEN 2 AND 5 AND c2.lap = c1.lap AND c1.driver_id != c2.driver_id
                JOIN prev_race p1 ON p1.race_id = c1.race_id AND p1.lap = c1.lap - 1 AND p1.driver_id = c1.driver_id
                JOIN prev_race p2 ON p2.race_id = c2.race_id AND p2.lap = c2.lap - 1 AND p2.driver_id = c2.driver_id
                LEFT JOIN grid g1 ON g1.race_id = c1.race_id AND g1.driver_id = c1.driver_id
                LEFT JOIN grid g2 ON g2.race_id = c2.race_id AND g2.driver_id = c2.driver_id
                WHERE p1.position > p2.position AND c1.position < c2.position
            ),
            all_pairs AS (
                SELECT * FROM pairs_lap1
                UNION ALL
                SELECT * FROM pairs_lap2to5
            ),
            classified AS (
                SELECT
                    CASE
                        WHEN EXISTS (
                            SELECT 1 FROM RETIREMENTS r
                            WHERE r.race_id = a.race_id AND r.driver_id = a.overtaken_id AND r.lap = a.lap
                        ) THEN 'Retirements'
                        WHEN EXISTS (
                            SELECT 1 FROM PIT_STOPS ps
                            WHERE ps.race_id = a.race_id AND ps.driver_id = a.overtaken_id AND (ps.lap = a.lap OR ps.lap = a.lap - 1)
                        ) THEN 'Pit Stops'
                        WHEN a.lap = 1 AND a.grid_overtaker IS NOT NULL AND a.grid_overtaken IS NOT NULL AND ABS(a.grid_overtaker - a.grid_overtaken) <= 2 THEN 'Start-Related'
                        ELSE 'On-Track'
                    END AS category
                FROM all_pairs a
            )
            SELECT category, COUNT(*) AS overtakes
            FROM classified
            GROUP BY category
        """,
        "mutated_sql": """
            SELECT 'On-Track' AS category, COUNT(*) AS overtakes
            FROM LAP_POSITIONS
            WHERE lap <= 5
        """,
    },
    {
        "id": "ADE_F1003_TIE_BREAKING_RCA",
        "benchmark_source": "ADE-bench (f1003 / dbt F1 — 52 models, 404 nodes, 731 edges)",
        "workspace_dir": ADE_BENCH_DBT_ROOT / "f1",
        "external_knowledge_path": None,
        "seed_fn": _seed_by_key("ade_f1003"),
        "task_prompt": (
            "There are eight models in this project that return top-N lists (`LIMIT 20`), like the most laps driven or oldest race winners. "
            "Someone noticed that the results in `most_fastest_laps` are inconsistent and can vary from run to run even when the underlying data does not change, "
            "because there are ties at the top-20 boundary. Identify all top-N models (including `most_fastest_laps`) where the results would vary from run to run given the current data in the database "
            "(do NOT include tables where the logic could only hypothetically lead to inconsistent results).\n"
            "Write a single SQL query against the underlying tables/views for `analysis__answer` that returns one column `answer` with one row per inconsistent model name.\n"
            "Return ONLY a single ```sql code block."
        ),
        "gold_sql": """
            WITH c1 AS (
                SELECT 'most_fastest_laps' AS answer, fastest_laps AS v,
                       ROW_NUMBER() OVER (ORDER BY fastest_laps DESC) AS rn
                FROM finishes_by_driver WHERE fastest_laps > 0
            ),
            l_raw AS (
                SELECT driver_id, COUNT(*) AS laps
                FROM stg_f1_dataset__lap_times
                GROUP BY driver_id
            ),
            c2 AS (
                SELECT 'most_laps' AS answer, laps AS v,
                       ROW_NUMBER() OVER (ORDER BY laps DESC) AS rn
                FROM l_raw
            ),
            c3 AS (
                SELECT 'most_podiums' AS answer, podiums AS v,
                       ROW_NUMBER() OVER (ORDER BY podiums DESC) AS rn
                FROM finishes_by_driver WHERE podiums > 0
            ),
            c4 AS (
                SELECT 'most_pole_positions' AS answer, pole_positions AS v,
                       ROW_NUMBER() OVER (ORDER BY pole_positions DESC) AS rn
                FROM finishes_by_driver WHERE pole_positions > 0
            ),
            r_raw AS (
                SELECT driver_id,
                       SUM(CASE WHEN position_desc IS NULL THEN 1 ELSE 0 END) AS finishes
                FROM stg_f1_dataset__results
                GROUP BY driver_id
            ),
            c5 AS (
                SELECT 'most_races' AS answer, finishes AS v,
                       ROW_NUMBER() OVER (ORDER BY finishes DESC) AS rn
                FROM r_raw
            ),
            c6 AS (
                SELECT 'most_retirements' AS answer, retired AS v,
                       ROW_NUMBER() OVER (ORDER BY retired DESC) AS rn
                FROM finishes_by_driver
            ),
            c7 AS (
                SELECT 'most_wins' AS answer, p1 AS v,
                       ROW_NUMBER() OVER (ORDER BY p1 DESC) AS rn
                FROM finishes_by_driver
            ),
            w_raw AS (
                SELECT re.driver_id,
                       EXTRACT(YEAR FROM ra.race_date) - EXTRACT(YEAR FROM d.driver_date_of_birth) AS age
                FROM stg_f1_dataset__results re
                JOIN stg_f1_dataset__races ra USING (race_id)
                JOIN stg_f1_dataset__drivers d USING (driver_id)
                WHERE re.position_order = 1 AND ra.is_modern_era
            ),
            c8 AS (
                SELECT 'oldest_race_winners_in_modern_era' AS answer, age AS v,
                       ROW_NUMBER() OVER (ORDER BY age DESC) AS rn
                FROM w_raw
            ),
            all_c AS (
                SELECT * FROM c1 UNION ALL SELECT * FROM c2 UNION ALL SELECT * FROM c3 UNION ALL SELECT * FROM c4
                UNION ALL SELECT * FROM c5 UNION ALL SELECT * FROM c6 UNION ALL SELECT * FROM c7 UNION ALL SELECT * FROM c8
            )
            SELECT a.answer
            FROM all_c a
            JOIN all_c b ON a.answer = b.answer AND a.rn = 20 AND b.rn = 21
            WHERE a.v = b.v
            ORDER BY a.answer
        """,
        "mutated_sql": """
            SELECT 'most_laps' AS answer
            UNION ALL
            SELECT 'most_races' AS answer
        """,
    },
    {
        "id": "ADE_HELIXOPS_SAAS017_ROSTER_LINEAGE",
        "benchmark_source": "ADE-bench (helixops_saas017 / dbt HelixOps SaaS — 29 models, 596 nodes, 1,070 edges)",
        "workspace_dir": ADE_BENCH_DBT_ROOT / "helixops_saas",
        "external_knowledge_path": None,
        "seed_fn": _seed_by_key("ade_helixops_saas017"),
        "task_prompt": (
            "In the `helixops_saas` dbt project, write a single SQL query against the intermediate workspace roster model "
            "to return `workspace_id`, `user_id`, `department`, and `role` for all active users who hold a current membership "
            "in an active production workspace, ordered by `workspace_id, user_id`.\n"
            "Return ONLY a single ```sql code block."
        ),
        "gold_sql": """
            SELECT workspace_id, user_id, department, role
            FROM int_workspace_roster
            WHERE is_active_user = TRUE
              AND is_current_membership = TRUE
              AND workspace_status = 'active'
              AND environment_tier = 'production'
            ORDER BY workspace_id, user_id
        """,
        "mutated_sql": """
            SELECT workspace_id, user_id, department, role
            FROM int_workspace_roster
            WHERE is_active_user = TRUE
            ORDER BY workspace_id, user_id
        """,
    },
    {
        "id": "SPOTIT_CHASM_TRAP_MULTI_FACT",
        "benchmark_source": "SpotIt+ / VeriEQL Multi-Fact Chasm Trap & Composite Tenant Isolation (audit_sentinel)",
        "workspace_dir": None,
        "raw_ddl": SPOTIT_RAW_DDL,
        "external_knowledge_path": None,
        "seed_fn": _seed_by_key("spotit_chasm_trap"),
        "task_prompt": (
            "Write a single SQL query over `DIM_ACCOUNTS`, `FACT_ORDERS`, and `FACT_PAYMENT_ATTEMPTS` that returns 3 columns per `account_tier`:\n"
            "1. `account_tier`\n"
            "2. `net_settled_order_revenue`: total net order revenue (`gross_amount - discount_amount - tax_amount`) for completed (`order_status = 'COMPLETED'`), non-deleted orders that have at least one captured (`attempt_status = 'CAPTURED'`) non-test payment attempt.\n"
            "3. `total_captured_payment_fees`: total `processor_fee_amount` across captured (`attempt_status = 'CAPTURED'`) non-test payment attempts belonging to those completed, non-deleted orders.\n"
            "Group by `account_tier` and order by `account_tier`.\n"
            "Return ONLY a single ```sql code block."
        ),
        "gold_sql": """
            WITH captured_by_order AS (
                SELECT
                    tenant_id,
                    order_id,
                    SUM(processor_fee_amount) AS order_captured_fees
                FROM FACT_PAYMENT_ATTEMPTS
                WHERE attempt_status = 'CAPTURED'
                  AND is_test_card = FALSE
                GROUP BY tenant_id, order_id
            )
            SELECT
                a.account_tier,
                SUM(o.gross_amount - o.discount_amount - o.tax_amount) AS net_settled_order_revenue,
                SUM(c.order_captured_fees) AS total_captured_payment_fees
            FROM FACT_ORDERS o
            JOIN captured_by_order c
              ON o.tenant_id = c.tenant_id AND o.order_id = c.order_id
            JOIN DIM_ACCOUNTS a
              ON o.tenant_id = a.tenant_id AND o.account_id = a.account_id
            WHERE o.order_status = 'COMPLETED'
              AND o.is_deleted = FALSE
            GROUP BY a.account_tier
            ORDER BY a.account_tier
        """,
        "mutated_sql": """
            SELECT
                a.account_tier,
                SUM(o.gross_amount - o.discount_amount - o.tax_amount) AS net_settled_order_revenue,
                SUM(pa.processor_fee_amount) AS total_captured_payment_fees
            FROM FACT_ORDERS o
            JOIN FACT_PAYMENT_ATTEMPTS pa
              ON o.tenant_id = pa.tenant_id AND o.order_id = pa.order_id
            JOIN DIM_ACCOUNTS a
              ON o.tenant_id = a.tenant_id AND o.account_id = a.account_id
            WHERE o.order_status = 'COMPLETED'
              AND o.is_deleted = FALSE
              AND pa.attempt_status = 'CAPTURED'
              AND pa.is_test_card = FALSE
            GROUP BY a.account_tier
            ORDER BY a.account_tier
        """,
    },
]


def _load_external_knowledge(task: dict[str, Any]) -> str:
    ext_path: Path | None = task.get("external_knowledge_path")
    if ext_path is not None and ext_path.is_file():
        return ext_path.read_text(encoding="utf-8").strip()
    return ""


def _build_public_task_bundle(task: dict[str, Any]) -> tuple[str, str]:
    """Build the byte-identical public task bundle (task_prompt + official external_knowledge)
    shared by BOTH baseline and with_datagraph_slicer, plus its SHA-256 digest.
    """
    ext_doc = _load_external_knowledge(task)
    if ext_doc:
        bundle = (
            f"### Official Benchmark External Knowledge (`{task['external_knowledge_path'].name}`)\n"
            f"{ext_doc}\n\n"
            f"### Analytical Engineering Task\n{task['task_prompt']}"
        )
    else:
        bundle = f"### Analytical Engineering Task\n{task['task_prompt']}"
    digest = hashlib.sha256(bundle.encode("utf-8")).hexdigest()
    return bundle, digest


def _build_baseline_vs_slicer_context(task: dict[str, Any]) -> tuple[str, str, list[str]]:
    """Automatically route the task prompt and slice the workspace via datagraph-slicer
    with ZERO per-task hints or hardcoded table lists.
    """
    ext_doc = _load_external_knowledge(task)
    routing_query = f"{task['task_prompt']}\n{ext_doc}".strip()

    with tempfile.TemporaryDirectory() as td:
        tmp_path = Path(td)
        ws_dir: Path | None = task.get("workspace_dir")
        if ws_dir is None or not ws_dir.exists():
            ws_dir = tmp_path / "synthetic_ws"
            ws_dir.mkdir(parents=True, exist_ok=True)
            (ws_dir / "warehouse.ddl").write_text(str(task.get("raw_ddl") or SPOTIT_RAW_DDL), encoding="utf-8")

        db_path = tmp_path / "graph.sqlite"
        with DataGraphStore(db_path, read_only=False) as store:
            store.sync(ws_dir)
            all_models = store.rows(
                "SELECT name, qualified_name, sql_text, file_path FROM nodes WHERE kind = 'model' ORDER BY name"
            )
            baseline_chunks: list[str] = []
            for r in all_models:
                sql_snippet = str(r["sql_text"] or "").strip()
                baseline_chunks.append(f"-- Table/Model: {r['qualified_name']} ({r['file_path']})\n{sql_snippet}")
            baseline_ctx = "\n\n".join(baseline_chunks)

            route_res = route_data_prompt(store, routing_query)
            routed_models: list[str] = list(route_res.get("resolved_models", []))
            if not routed_models:
                routed_models = [str(r["name"]) for r in all_models[:4]]

            slice_res = slice_semantic_context(
                store,
                routed_models,
                max_tokens=2800,
                fmt="xml",
            )
            slicer_ctx = f"{slice_res['rendered']}\n\n{COMPILER_INVARIANTS_XML}"
            return baseline_ctx, slicer_ctx, routed_models


def grade_task_sql(task: dict[str, Any], candidate_sql: str) -> tuple[bool, str]:
    """Deterministically grade candidate_sql against task['gold_sql'] in TWO SEPARATE DuckDB connections."""
    cand_norm = _normalize_snowflake_sql_for_duckdb(candidate_sql)
    gold_norm = _normalize_snowflake_sql_for_duckdb(task["gold_sql"])
    return compare_isolated_duckdb_bags(
        task["seed_fn"],
        cand_norm,
        gold_norm,
    )


def verify_harness() -> int:
    print("Verifying Hardest Enterprise Data Benchmarks Suite (6 Gold + 6 Mutated + Anti-Cheese Probe)...")
    for task in HARDEST_BENCHMARK_TASKS:
        ok_gold, msg_gold = grade_task_sql(task, task["gold_sql"])
        ok_mut, _ = grade_task_sql(task, task["mutated_sql"])
        ok_cheese, _ = grade_task_sql(task, "SELECT * FROM __gold_v")
        base_ctx, slice_ctx, routed_models = _build_baseline_vs_slicer_context(task)
        _, pub_sha = _build_public_task_bundle(task)
        base_tok = _approx_tokens(base_ctx)
        slice_tok = _approx_tokens(slice_ctx)
        red_pct = round((1.0 - slice_tok / max(1, base_tok)) * 100.0, 1)
        print(
            f"  [{task['id']}] gold_pass={ok_gold} | mutated_rejected={not ok_mut} | cheese_rejected={not ok_cheese} "
            f"| routed={routed_models[:4]} | tokens={base_tok}->{slice_tok} ({red_pct}% reduction) | bundle_sha={pub_sha[:10]}"
        )
        if not ok_gold:
            print(f"    ERROR: Gold SQL failed for {task['id']}: {msg_gold}")
            return 1
        if ok_mut:
            print(f"    ERROR: Mutated SQL unexpectedly passed for {task['id']}")
            return 1
        if ok_cheese:
            print(f"    ERROR: SELECT * FROM __gold_v unexpectedly passed for {task['id']}")
            return 1
    print("All 6 hardest benchmark tasks verified 100% deterministically with zero hints or grader leakage!")
    return 0


def run_hardest_benchmarks(
    models: list[str],
    output_path: Path,
    *,
    enable_repair_arm: bool = False,
) -> dict[str, Any]:
    results: dict[str, Any] = {
        "benchmark": "hardest_enterprise_data_benchmarks_2026_v2_uncontaminated",
        "sources": [
            "Spider 2.0-Snow (xlang-ai/Spider2/spider2-snow)",
            "ADE-bench (dbt-labs/ade-bench)",
            "SpotIt+ / VeriEQL Multi-Fact Chasm Trap Suite",
        ],
        "tasks_count": len(HARDEST_BENCHMARK_TASKS),
        "models": {},
    }

    context_cache: dict[str, tuple[str, str, list[str]]] = {}
    for task in HARDEST_BENCHMARK_TASKS:
        context_cache[task["id"]] = _build_baseline_vs_slicer_context(task)

    for model in models:
        print(f"\n=== Running Uncontaminated Hardest Data Benchmarks for model: {model} ===")
        model_res: dict[str, list[dict[str, Any]]] = {
            "baseline": [],
            "with_datagraph_slicer": [],
        }
        if enable_repair_arm:
            model_res["with_execution_repair_2shot"] = []

        for mode in ("baseline", "with_datagraph_slicer"):
            for task in HARDEST_BENCHMARK_TASKS:
                base_ctx, slice_ctx, routed_models = context_cache[task["id"]]
                public_bundle, public_bundle_sha = _build_public_task_bundle(task)

                if mode == "baseline":
                    ctx_used = base_ctx
                    full_prompt = (
                        f"### Enterprise Warehouse / dbt Schema Context\n```sql\n{ctx_used}\n```\n\n"
                        f"{public_bundle}"
                    )
                else:
                    ctx_used = slice_ctx
                    full_prompt = (
                        f"### `datagraph-slicer` Automated Steiner Subgraph Slice & Static Invariants\n{ctx_used}\n\n"
                        f"{public_bundle}"
                    )

                context_tokens = _approx_tokens(ctx_used)
                resp_text, elapsed = call_model_cli(model, full_prompt)
                passed, diag = grade_task_sql(task, resp_text)

                rec = {
                    "task_id": task["id"],
                    "benchmark_source": task["benchmark_source"],
                    "mode": mode,
                    "routed_models": routed_models,
                    "public_bundle_sha256": public_bundle_sha,
                    "attempts": 1,
                    "first_pass": passed,
                    "passed": passed,
                    "context_tokens": context_tokens,
                    "elapsed_s": round(elapsed, 2),
                    "diagnostic": diag,
                }
                model_res[mode].append(rec)
                print(
                    f"  [{mode:21s}] {task['id']:36s}: pass@1={str(passed):5s} "
                    f"tokens={context_tokens:5d} time={elapsed:5.2f}s"
                )

                if mode == "with_datagraph_slicer" and enable_repair_arm:
                    rep_pass = passed
                    rep_diag = diag
                    rep_elapsed = elapsed
                    if not passed:
                        safe_diag = (
                            "Execution succeeded, but the returned result set did not match the expected query output "
                            "(verify composite join keys, 1:N fan-out pre-aggregation, and eligibility filters)."
                            if diag.startswith("EXCEPT ALL bag mismatch")
                            else diag
                        )
                        repair_prompt = (
                            f"{full_prompt}\n\n"
                            f"### Execution Diagnostic on Prior Draft\n"
                            f"- {safe_diag}\n\n"
                            f"Fix the SQL query above and return ONLY a single ```sql code block."
                        )
                        resp_text2, elapsed2 = call_model_cli(model, repair_prompt)
                        rep_elapsed += elapsed2
                        rep_pass, rep_diag = grade_task_sql(task, resp_text2)
                    model_res["with_execution_repair_2shot"].append(
                        {
                            **rec,
                            "mode": "with_execution_repair_2shot",
                            "attempts": 2 if not passed else 1,
                            "passed": rep_pass,
                            "elapsed_s": round(rep_elapsed, 2),
                            "diagnostic": rep_diag,
                        }
                    )

        results["models"][model] = model_res
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(results, indent=2), encoding="utf-8")

    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Hardest Enterprise Data Benchmarks Suite")
    parser.add_argument("--verify-harness", action="store_true", help="Verify gold and mutated tasks")
    parser.add_argument(
        "--enable-repair-arm",
        action="store_true",
        help="Also evaluate a separate 2-shot execution-diagnostic repair arm",
    )
    parser.add_argument(
        "--models",
        nargs="+",
        default=["claude-haiku-5-5", "claude-sonnet-5-5", "codex"],
    )
    parser.add_argument(
        "--output",
        default=str(REPO_ROOT / "benchmarks" / "results" / "hardest_data_benchmarks_summary.json"),
    )
    args = parser.parse_args()

    rc = verify_harness()
    if rc != 0 or args.verify_harness:
        return rc

    run_hardest_benchmarks(args.models, Path(args.output), enable_repair_arm=args.enable_repair_arm)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
