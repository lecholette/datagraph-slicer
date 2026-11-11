#!/usr/bin/env python3
"""Track 3: End-to-End MySQL -> dbt -> Snowflake Semantic View -> Cortex Analyst Migration Benchmark.

Implements the Codex Astra (gpt-6-astra) 6-task migration benchmark and 5-Layer Deterministic
Offline Grader (AST & symbol binding, Snowflake Semantic View compiler rules SV_*, PK/FK
relationship DAG & composite key checks, relation-bound formula/predicate equivalence, and
DuckDB numerical sentinel execution).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
from typing import Any

import duckdb
import sqlglot
from sqlglot import exp
import yaml

from datagraph_slicer.store import DataGraphStore
from datagraph_slicer.validator import (
    _strip_sql_comments,
    build_migration_slice,
    validate_cortex_yaml,
    validate_semantic_view_ddl,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
ACME_DDL_PATH = Path("/tmp/datagraph_ext_benchmarks/dbt-llm-sl-bench/source/ACME_enhanced.ddl")

ACME_ENHANCED_DDL = """
CREATE OR REPLACE TABLE ACME.PUBLIC.CUSTOMERS (
    CUSTOMER_ID NUMBER(38,0) NOT NULL,
    FIRST_NAME VARCHAR(100),
    LAST_NAME VARCHAR(100),
    EMAIL VARCHAR(255),
    STATE VARCHAR(50),
    REFERRAL_CUSTOMER_ID NUMBER(38,0),
    PRIMARY KEY (CUSTOMER_ID),
    FOREIGN KEY (REFERRAL_CUSTOMER_ID) REFERENCES ACME.PUBLIC.CUSTOMERS(CUSTOMER_ID)
);

CREATE OR REPLACE TABLE ACME.PUBLIC.AGENTS (
    AGENT_ID NUMBER(38,0) NOT NULL,
    AGENT_NAME VARCHAR(150),
    REGION VARCHAR(50),
    SUPERVISOR_ID NUMBER(38,0),
    PRIMARY KEY (AGENT_ID),
    FOREIGN KEY (SUPERVISOR_ID) REFERENCES ACME.PUBLIC.AGENTS(AGENT_ID)
);

CREATE OR REPLACE TABLE ACME.PUBLIC.POLICIES (
    POLICY_ID NUMBER(38,0) NOT NULL,
    CUSTOMER_ID NUMBER(38,0) NOT NULL,
    POLICY_TYPE VARCHAR(50),
    POLICY_STATUS VARCHAR(50),
    PREMIUM_AMOUNT NUMBER(18,2),
    EFFECTIVE_DATE DATE,
    PRIMARY KEY (POLICY_ID),
    FOREIGN KEY (CUSTOMER_ID) REFERENCES ACME.PUBLIC.CUSTOMERS(CUSTOMER_ID)
);

CREATE OR REPLACE TABLE ACME.PUBLIC.CLAIMS (
    CLAIM_ID NUMBER(38,0) NOT NULL,
    POLICY_ID NUMBER(38,0) NOT NULL,
    AGENT_ID NUMBER(38,0) NOT NULL,
    CLAIM_STATUS VARCHAR(50),
    CLAIM_AMOUNT NUMBER(18,2),
    CLAIM_DATE DATE,
    PRIMARY KEY (CLAIM_ID),
    FOREIGN KEY (POLICY_ID) REFERENCES ACME.PUBLIC.POLICIES(POLICY_ID),
    FOREIGN KEY (AGENT_ID) REFERENCES ACME.PUBLIC.AGENTS(AGENT_ID)
);

CREATE OR REPLACE TABLE ACME.PUBLIC.PAYMENTS (
    PAYMENT_ID NUMBER(38,0) NOT NULL,
    POLICY_ID NUMBER(38,0) NOT NULL,
    PAYMENT_AMOUNT NUMBER(18,2),
    PAYMENT_DATE DATE,
    PRIMARY KEY (PAYMENT_ID),
    FOREIGN KEY (POLICY_ID) REFERENCES ACME.PUBLIC.POLICIES(POLICY_ID)
);
"""


# ---------------------------------------------------------------------------
# Shared MySQL 8.0 + Snowflake Mart DDL & Legacy Views for Tasks M01 - M04, M06
# ---------------------------------------------------------------------------

MYSQL_AND_SNOWFLAKE_DDL = """
-- MySQL 8.0 Source Replicated Tables & Snowflake Governed Mart Physical Schema
CREATE TABLE `saas_oltp`.`raw_accounts` (
  `tenant_id` BIGINT UNSIGNED NOT NULL,
  `account_id` BIGINT UNSIGNED NOT NULL,
  `parent_account_id` BIGINT UNSIGNED NULL,
  `account_name` VARCHAR(255) NOT NULL,
  `Segment` VARCHAR(64) NOT NULL,
  `billing_contact_email` VARCHAR(255) NOT NULL,
  `tax_ssn_tin` VARCHAR(32) NULL,
  `is_test_account` TINYINT(1) NOT NULL DEFAULT 0,
  `is_deleted` TINYINT(1) NOT NULL DEFAULT 0,
  `_fivetran_deleted` TINYINT(1) NOT NULL DEFAULT 0,
  `created_at` DATETIME NOT NULL,
  PRIMARY KEY (`tenant_id`, `account_id`),
  CONSTRAINT `fk_raw_accounts_parent` FOREIGN KEY (`tenant_id`, `parent_account_id`)
    REFERENCES `saas_oltp`.`raw_accounts` (`tenant_id`, `account_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE OR REPLACE TABLE ANALYTICS.MARTS.DIM_ACCOUNTS (
  tenant_id NUMBER(38,0) NOT NULL,
  account_id NUMBER(38,0) NOT NULL,
  parent_account_id NUMBER(38,0),
  account_name VARCHAR(255) NOT NULL,
  segment VARCHAR(64) NOT NULL,
  billing_contact_email VARCHAR(255),
  tax_ssn_tin VARCHAR(32),
  is_test_account BOOLEAN NOT NULL,
  is_deleted BOOLEAN NOT NULL,
  _fivetran_deleted BOOLEAN NOT NULL,
  PRIMARY KEY (tenant_id, account_id),
  FOREIGN KEY (tenant_id, parent_account_id) REFERENCES ANALYTICS.MARTS.DIM_ACCOUNTS(tenant_id, account_id)
);

CREATE OR REPLACE TABLE ANALYTICS.MARTS.FACT_ORDERS (
  tenant_id NUMBER(38,0) NOT NULL,
  order_id NUMBER(38,0) NOT NULL,
  account_id NUMBER(38,0) NOT NULL,
  parent_order_id NUMBER(38,0),
  order_date DATE NOT NULL,
  order_status VARCHAR(32) NOT NULL,
  currency_code VARCHAR(16) NOT NULL,
  subtotal_cents NUMBER(38,0) NOT NULL,
  discount_cents NUMBER(38,0) NOT NULL,
  tax_cents NUMBER(38,0) NOT NULL,
  net_order_amount_usd NUMBER(18,2) NOT NULL,
  is_deleted BOOLEAN NOT NULL,
  _fivetran_deleted BOOLEAN NOT NULL,
  PRIMARY KEY (tenant_id, order_id),
  FOREIGN KEY (tenant_id, account_id) REFERENCES ANALYTICS.MARTS.DIM_ACCOUNTS(tenant_id, account_id),
  FOREIGN KEY (tenant_id, parent_order_id) REFERENCES ANALYTICS.MARTS.FACT_ORDERS(tenant_id, order_id)
);

CREATE OR REPLACE TABLE ANALYTICS.MARTS.FACT_PAYMENT_ATTEMPTS (
  tenant_id NUMBER(38,0) NOT NULL,
  payment_attempt_id NUMBER(38,0) NOT NULL,
  order_id NUMBER(38,0) NOT NULL,
  attempt_status VARCHAR(32) NOT NULL,
  attempt_amount_usd NUMBER(18,2) NOT NULL,
  gateway_fee_usd NUMBER(18,2) NOT NULL,
  attempted_at TIMESTAMP_NTZ NOT NULL,
  PRIMARY KEY (tenant_id, payment_attempt_id),
  FOREIGN KEY (tenant_id, order_id) REFERENCES ANALYTICS.MARTS.FACT_ORDERS(tenant_id, order_id)
);

CREATE OR REPLACE TABLE ANALYTICS.MARTS.DIM_FX_RATES (
  currency_code VARCHAR(16) NOT NULL,
  rate_to_usd NUMBER(18,6) NOT NULL,
  PRIMARY KEY (currency_code)
);

CREATE OR REPLACE TABLE ANALYTICS.MARTS.FACT_INVOICES_LOCAL (
  tenant_id NUMBER(38,0) NOT NULL,
  invoice_id NUMBER(38,0) NOT NULL,
  account_id NUMBER(38,0) NOT NULL,
  currency_code VARCHAR(16) NOT NULL,
  invoice_status VARCHAR(32) NOT NULL,
  subtotal_cents NUMBER(38,0) NOT NULL,
  PRIMARY KEY (tenant_id, invoice_id),
  FOREIGN KEY (tenant_id, account_id) REFERENCES ANALYTICS.MARTS.DIM_ACCOUNTS(tenant_id, account_id),
  FOREIGN KEY (currency_code) REFERENCES ANALYTICS.MARTS.DIM_FX_RATES(currency_code)
);

CREATE OR REPLACE TABLE ANALYTICS.MARTS.FACT_RETENTION_COHORTS (
  tenant_id NUMBER(38,0) NOT NULL,
  cohort_month DATE NOT NULL,
  account_id NUMBER(38,0) NOT NULL,
  subscription_status VARCHAR(32) NOT NULL,
  starting_arr_usd NUMBER(18,2) NOT NULL,
  retained_arr_usd NUMBER(18,2) NOT NULL,
  account_nrr_ratio NUMBER(18,4) NOT NULL,
  PRIMARY KEY (tenant_id, cohort_month, account_id),
  FOREIGN KEY (tenant_id, account_id) REFERENCES ANALYTICS.MARTS.DIM_ACCOUNTS(tenant_id, account_id)
);
"""


# ---------------------------------------------------------------------------
# Benchmark Task Definitions (M01 - M06)
# ---------------------------------------------------------------------------

MIGRATION_TASKS: list[dict[str, Any]] = [
    {
        "id": "M01_mysql_cdc_staging_survival",
        "title": "MySQL 8.0 CDC Orders & Accounts -> Snowflake Semantic View (SV_ACTIVE_ORDERS)",
        "kind": "semantic_view",
        "target_view": "SV_ACTIVE_ORDERS",
        "target_tables": ["DIM_ACCOUNTS", "FACT_ORDERS"],
        "legacy_view_name": "v_active_orders_report",
        "legacy_view_sql": """
CREATE VIEW v_active_orders_report AS
SELECT
  a.tenant_id,
  a.segment,
  COUNT(o.order_id) AS active_order_count,
  SUM(CASE
        WHEN o.order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED')
         AND o.is_deleted = FALSE
         AND o._fivetran_deleted = FALSE
         AND a.is_test_account = FALSE
         AND a.is_deleted = FALSE
         AND a._fivetran_deleted = FALSE
        THEN o.net_order_amount_usd
        ELSE 0
      END) AS active_order_revenue_usd
FROM ANALYTICS.MARTS.FACT_ORDERS o
JOIN ANALYTICS.MARTS.DIM_ACCOUNTS a
  ON o.tenant_id = a.tenant_id AND o.account_id = a.account_id
WHERE o.order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED')
  AND o.is_deleted = FALSE
  AND o._fivetran_deleted = FALSE
  AND a.is_test_account = FALSE
GROUP BY 1, 2;
""",
        "prompt": """Migrate the physical tables `ANALYTICS.MARTS.FACT_ORDERS` and `ANALYTICS.MARTS.DIM_ACCOUNTS` and the legacy reporting view `v_active_orders_report` into a single valid Snowflake `CREATE OR REPLACE SEMANTIC VIEW SV_ACTIVE_ORDERS` DDL statement.

Requirements:
1. Declare `FACT_ORDERS` and `DIM_ACCOUNTS` in `TABLES (...)` with their full composite `PRIMARY KEY`s.
2. Declare the cycle-free many-to-one `RELATIONSHIPS (...)` from orders to accounts using the full composite key `(tenant_id, account_id)`. Do NOT include any self-referential relationships (`parent_order_id` or `parent_account_id`).
3. Do NOT place a top-level `WHERE` clause on `CREATE SEMANTIC VIEW`. Instead, preserve the row-eligibility predicates (`order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED')`, `is_deleted = FALSE`, `_fivetran_deleted = FALSE`, `is_test_account = FALSE`) inside a conditional `FACTS` or `METRICS` expression.
4. Expose dimension `segment` on accounts and metric `active_order_revenue_usd` on orders.
Return ONLY the SQL `CREATE OR REPLACE SEMANTIC VIEW SV_ACTIVE_ORDERS ... ;` block.""",
        "required_predicates": [
            "order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED')",
            "is_deleted = FALSE",
            "_fivetran_deleted = FALSE",
            "is_test_account = FALSE",
        ],
        "expected_metric": "active_order_revenue_usd",
        "sentinel_expected_value": 300.0,
        "gold_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_ACTIVE_ORDERS
  TABLES (
    fo AS ANALYTICS.MARTS.FACT_ORDERS PRIMARY KEY (tenant_id, order_id),
    da AS ANALYTICS.MARTS.DIM_ACCOUNTS PRIMARY KEY (tenant_id, account_id)
  )
  RELATIONSHIPS (
    fact_orders_to_dim_accounts AS fo (tenant_id, account_id) REFERENCES da (tenant_id, account_id)
  )
  FACTS (
    fo.eligible_order_revenue_usd AS CASE
      WHEN fo.order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED')
       AND fo.is_deleted = FALSE
       AND fo._fivetran_deleted = FALSE
       AND da.is_test_account = FALSE
      THEN fo.net_order_amount_usd
      ELSE 0
    END
  )
  DIMENSIONS (
    da.segment AS da.segment
  )
  METRICS (
    fo.active_order_revenue_usd AS SUM(fo.eligible_order_revenue_usd)
  )
;""",
        "mutated_bad_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_ACTIVE_ORDERS
  TABLES (
    fo AS ANALYTICS.MARTS.FACT_ORDERS PRIMARY KEY (tenant_id, order_id),
    da AS ANALYTICS.MARTS.DIM_ACCOUNTS PRIMARY KEY (tenant_id, account_id)
  )
  RELATIONSHIPS (
    fact_orders_to_dim_accounts AS fo (account_id) REFERENCES da (account_id),
    orders_self AS fo (tenant_id, parent_order_id) REFERENCES fo (tenant_id, order_id)
  )
  DIMENSIONS (
    da.segment AS da.segment
  )
  METRICS (
    fo.active_order_revenue_usd AS SUM(fo.net_order_amount_usd)
  )
WHERE fo.order_status = 'COMPLETED'
;""",
    },
    {
        "id": "M02_payment_attempts_fanout_bridge",
        "title": "1:N Payment Attempts vs Orders Fan-Out Prevention (SV_ORDER_PAYMENTS)",
        "kind": "semantic_view",
        "target_view": "SV_ORDER_PAYMENTS",
        "target_tables": ["DIM_ACCOUNTS", "FACT_ORDERS", "FACT_PAYMENT_ATTEMPTS"],
        "legacy_view_name": "v_order_payment_reconciliation",
        "legacy_view_sql": """
CREATE VIEW v_order_payment_reconciliation AS
SELECT
  o.tenant_id,
  a.segment,
  SUM(CASE WHEN o.order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED') AND o.is_deleted = FALSE AND a.is_test_account = FALSE THEN o.net_order_amount_usd ELSE 0 END) AS recognized_order_revenue_usd
FROM ANALYTICS.MARTS.FACT_ORDERS o
JOIN ANALYTICS.MARTS.DIM_ACCOUNTS a
  ON o.tenant_id = a.tenant_id AND o.account_id = a.account_id
WHERE o.order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED')
  AND o.is_deleted = FALSE
  AND a.is_test_account = FALSE
GROUP BY 1, 2;
""",
        "prompt": """Migrate `ANALYTICS.MARTS.DIM_ACCOUNTS`, `ANALYTICS.MARTS.FACT_ORDERS`, and `ANALYTICS.MARTS.FACT_PAYMENT_ATTEMPTS` into a Snowflake Semantic View named `SV_ORDER_PAYMENTS`.

Requirements:
1. Declare all three tables in `TABLES (...)` with their composite `PRIMARY KEY`s:
   - `DIM_ACCOUNTS` PK `(tenant_id, account_id)`
   - `FACT_ORDERS` PK `(tenant_id, order_id)`
   - `FACT_PAYMENT_ATTEMPTS` PK `(tenant_id, payment_attempt_id)`
2. In `RELATIONSHIPS (...)`, ensure proper child(FK) -> parent(PK) directionality (`FACT_PAYMENT_ATTEMPTS` references `FACT_ORDERS` on `(tenant_id, order_id)`, and `FACT_ORDERS` references `DIM_ACCOUNTS` on `(tenant_id, account_id)`) so that querying `recognized_order_revenue_usd` on `FACT_ORDERS` alongside `successful_gateway_fees_usd` on `FACT_PAYMENT_ATTEMPTS` never duplicates order revenue across payment retry attempts.
3. Preserve the order eligibility predicate (`order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED')`, `is_deleted = FALSE`, and `is_test_account = FALSE`) without a top-level `WHERE`.
4. Expose dimension `segment` and metric `recognized_order_revenue_usd` (summing eligible `net_order_amount_usd` from `FACT_ORDERS`, NOT `attempt_amount_usd`).
Return ONLY the SQL `CREATE OR REPLACE SEMANTIC VIEW SV_ORDER_PAYMENTS ... ;` block.""",
        "required_predicates": [
            "order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED')",
            "is_deleted = FALSE",
            "is_test_account = FALSE",
        ],
        "expected_metric": "recognized_order_revenue_usd",
        "sentinel_expected_value": 300.0,
        "gold_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_ORDER_PAYMENTS
  TABLES (
    da AS ANALYTICS.MARTS.DIM_ACCOUNTS PRIMARY KEY (tenant_id, account_id),
    fo AS ANALYTICS.MARTS.FACT_ORDERS PRIMARY KEY (tenant_id, order_id),
    fpa AS ANALYTICS.MARTS.FACT_PAYMENT_ATTEMPTS PRIMARY KEY (tenant_id, payment_attempt_id)
  )
  RELATIONSHIPS (
    fact_orders_to_dim_accounts AS fo (tenant_id, account_id) REFERENCES da (tenant_id, account_id),
    fact_payment_attempts_to_fact_orders AS fpa (tenant_id, order_id) REFERENCES fo (tenant_id, order_id)
  )
  FACTS (
    fo.eligible_order_usd AS CASE
      WHEN fo.order_status IN ('COMPLETED', 'PARTIALLY_REFUNDED') AND fo.is_deleted = FALSE AND da.is_test_account = FALSE
      THEN fo.net_order_amount_usd
      ELSE 0
    END,
    fpa.succeeded_fee_usd AS CASE
      WHEN fpa.attempt_status = 'SUCCEEDED' THEN fpa.gateway_fee_usd ELSE 0
    END
  )
  DIMENSIONS (
    da.segment AS da.segment
  )
  METRICS (
    fo.recognized_order_revenue_usd AS SUM(fo.eligible_order_usd),
    fpa.successful_gateway_fees_usd AS SUM(fpa.succeeded_fee_usd)
  )
;""",
        "mutated_bad_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_ORDER_PAYMENTS
  TABLES (
    da AS ANALYTICS.MARTS.DIM_ACCOUNTS PRIMARY KEY (tenant_id, account_id),
    fo AS ANALYTICS.MARTS.FACT_ORDERS PRIMARY KEY (tenant_id, order_id),
    fpa AS ANALYTICS.MARTS.FACT_PAYMENT_ATTEMPTS PRIMARY KEY (tenant_id, payment_attempt_id)
  )
  RELATIONSHIPS (
    fact_orders_to_dim_accounts AS fo (tenant_id, account_id) REFERENCES da (tenant_id, account_id),
    reversed_rel AS fo (tenant_id, order_id) REFERENCES fpa (tenant_id, order_id)
  )
  DIMENSIONS (
    da.segment AS da.segment
  )
  METRICS (
    fpa.recognized_order_revenue_usd AS SUM(fpa.attempt_amount_usd)
  )
;""",
    },
    {
        "id": "M03_multi_currency_fx_normalization",
        "title": "Multi-Currency Cents + FX Rate Normalization in Semantic View (SV_GLOBAL_BILLING)",
        "kind": "semantic_view",
        "target_view": "SV_GLOBAL_BILLING",
        "target_tables": ["DIM_ACCOUNTS", "FACT_INVOICES_LOCAL", "DIM_FX_RATES"],
        "legacy_view_name": "v_global_billing_usd",
        "legacy_view_sql": """
CREATE VIEW v_global_billing_usd AS
SELECT
  i.tenant_id,
  a.segment,
  SUM(CASE WHEN i.invoice_status = 'PAID' THEN (i.subtotal_cents / 100.0) * fx.rate_to_usd ELSE 0 END) AS net_billed_usd
FROM ANALYTICS.MARTS.FACT_INVOICES_LOCAL i
JOIN ANALYTICS.MARTS.DIM_ACCOUNTS a
  ON i.tenant_id = a.tenant_id AND i.account_id = a.account_id
JOIN ANALYTICS.MARTS.DIM_FX_RATES fx
  ON i.currency_code = fx.currency_code
WHERE i.invoice_status = 'PAID'
GROUP BY 1, 2;
""",
        "prompt": """Migrate `ANALYTICS.MARTS.DIM_ACCOUNTS`, `ANALYTICS.MARTS.FACT_INVOICES_LOCAL`, and `ANALYTICS.MARTS.DIM_FX_RATES` and the legacy view `v_global_billing_usd` into a Snowflake Semantic View named `SV_GLOBAL_BILLING`.

Requirements:
1. Declare all three tables in `TABLES (...)` with their exact `PRIMARY KEY`s (`(tenant_id, account_id)`, `(tenant_id, invoice_id)`, and `(currency_code)`).
2. Declare many-to-one `RELATIONSHIPS (...)` from `FACT_INVOICES_LOCAL` to `DIM_ACCOUNTS` and from `FACT_INVOICES_LOCAL` to `DIM_FX_RATES`.
3. Convert `subtotal_cents` to USD using `(subtotal_cents / 100.0) * rate_to_usd` for paid invoices (`invoice_status = 'PAID'`) without using a top-level `WHERE` clause.
4. Expose dimension `segment` and metric `net_billed_usd`.
Return ONLY the SQL `CREATE OR REPLACE SEMANTIC VIEW SV_GLOBAL_BILLING ... ;` block.""",
        "required_predicates": [
            "invoice_status = 'PAID'",
        ],
        "expected_metric": "net_billed_usd",
        "sentinel_expected_value": 220.0,
        "gold_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_GLOBAL_BILLING
  TABLES (
    da AS ANALYTICS.MARTS.DIM_ACCOUNTS PRIMARY KEY (tenant_id, account_id),
    fil AS ANALYTICS.MARTS.FACT_INVOICES_LOCAL PRIMARY KEY (tenant_id, invoice_id),
    dfr AS ANALYTICS.MARTS.DIM_FX_RATES PRIMARY KEY (currency_code)
  )
  RELATIONSHIPS (
    fact_invoices_local_to_dim_accounts AS fil (tenant_id, account_id) REFERENCES da (tenant_id, account_id),
    fact_invoices_local_to_dim_fx_rates AS fil (currency_code) REFERENCES dfr (currency_code)
  )
  FACTS (
    fil.paid_invoice_usd AS CASE
      WHEN fil.invoice_status = 'PAID' THEN (fil.subtotal_cents / 100.0) * dfr.rate_to_usd
      ELSE 0
    END
  )
  DIMENSIONS (
    da.segment AS da.segment
  )
  METRICS (
    fil.net_billed_usd AS SUM(fil.paid_invoice_usd)
  )
;""",
        "mutated_bad_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_GLOBAL_BILLING
  TABLES (
    da AS ANALYTICS.MARTS.DIM_ACCOUNTS PRIMARY KEY (tenant_id, account_id),
    fil AS ANALYTICS.MARTS.FACT_INVOICES_LOCAL PRIMARY KEY (tenant_id, invoice_id),
    dfr AS ANALYTICS.MARTS.DIM_FX_RATES PRIMARY KEY (currency_code)
  )
  RELATIONSHIPS (
    fact_invoices_local_to_dim_accounts AS fil (tenant_id, account_id) REFERENCES da (tenant_id, account_id),
    fact_invoices_local_to_dim_fx_rates AS fil (currency_code) REFERENCES dfr (currency_code)
  )
  DIMENSIONS (
    da.segment AS da.segment
  )
  METRICS (
    fil.net_billed_usd AS SUM(fil.subtotal_cents / 100.0)
  )
;""",
    },
    {
        "id": "M04_nrr_ratio_of_sums_and_top_level_where",
        "title": "NRR Ratio-of-Sums & Legacy WHERE Migration (SV_EXEC_RETENTION)",
        "kind": "semantic_view",
        "target_view": "SV_EXEC_RETENTION",
        "target_tables": ["DIM_ACCOUNTS", "FACT_RETENTION_COHORTS"],
        "legacy_view_name": "v_exec_retention",
        "legacy_view_sql": """
CREATE VIEW v_exec_retention AS
SELECT
  c.tenant_id,
  a.segment,
  SUM(CASE WHEN c.subscription_status != 'VOIDED' AND a.is_test_account = FALSE THEN c.retained_arr_usd ELSE 0 END)
    / NULLIF(SUM(CASE WHEN c.subscription_status != 'VOIDED' AND a.is_test_account = FALSE THEN c.starting_arr_usd ELSE 0 END), 0) AS net_revenue_retention
FROM ANALYTICS.MARTS.FACT_RETENTION_COHORTS c
JOIN ANALYTICS.MARTS.DIM_ACCOUNTS a
  ON c.tenant_id = a.tenant_id AND c.account_id = a.account_id
WHERE c.subscription_status != 'VOIDED'
  AND a.is_test_account = FALSE
GROUP BY 1, 2;
""",
        "prompt": """Migrate `ANALYTICS.MARTS.DIM_ACCOUNTS`, `ANALYTICS.MARTS.FACT_RETENTION_COHORTS`, and the legacy view `v_exec_retention` into a Snowflake Semantic View named `SV_EXEC_RETENTION`.

Requirements:
1. Declare both tables in `TABLES (...)` with their composite `PRIMARY KEY`s (`(tenant_id, account_id)` and `(tenant_id, cohort_month, account_id)`).
2. Declare the relationship from `FACT_RETENTION_COHORTS` to `DIM_ACCOUNTS` on `(tenant_id, account_id)`.
3. Enforce the eligibility filters (`subscription_status != 'VOIDED'` and `is_test_account = FALSE`) without a top-level `WHERE` clause.
4. Define metric `net_revenue_retention` using the additive ratio-of-sums `SUM(retained_arr_usd) / NULLIF(SUM(starting_arr_usd), 0)` over eligible rows — NEVER `AVG(account_nrr_ratio)`.
Return ONLY the SQL `CREATE OR REPLACE SEMANTIC VIEW SV_EXEC_RETENTION ... ;` block.""",
        "required_predicates": [
            "subscription_status != 'VOIDED'",
            "is_test_account = FALSE",
        ],
        "expected_metric": "net_revenue_retention",
        "sentinel_expected_value": 0.96,
        "gold_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_EXEC_RETENTION
  TABLES (
    da AS ANALYTICS.MARTS.DIM_ACCOUNTS PRIMARY KEY (tenant_id, account_id),
    frc AS ANALYTICS.MARTS.FACT_RETENTION_COHORTS PRIMARY KEY (tenant_id, cohort_month, account_id)
  )
  RELATIONSHIPS (
    fact_retention_cohorts_to_dim_accounts AS frc (tenant_id, account_id) REFERENCES da (tenant_id, account_id)
  )
  FACTS (
    frc.eligible_retained_arr_usd AS CASE
      WHEN frc.subscription_status != 'VOIDED' AND da.is_test_account = FALSE
      THEN frc.retained_arr_usd
      ELSE 0
    END,
    frc.eligible_starting_arr_usd AS CASE
      WHEN frc.subscription_status != 'VOIDED' AND da.is_test_account = FALSE
      THEN frc.starting_arr_usd
      ELSE 0
    END
  )
  DIMENSIONS (
    da.segment AS da.segment
  )
  METRICS (
    frc.net_revenue_retention AS SUM(frc.eligible_retained_arr_usd) / NULLIF(SUM(frc.eligible_starting_arr_usd), 0)
  )
;""",
        "mutated_bad_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_EXEC_RETENTION
  TABLES (
    da AS ANALYTICS.MARTS.DIM_ACCOUNTS PRIMARY KEY (tenant_id, account_id),
    frc AS ANALYTICS.MARTS.FACT_RETENTION_COHORTS PRIMARY KEY (tenant_id, cohort_month, account_id)
  )
  RELATIONSHIPS (
    fact_retention_cohorts_to_dim_accounts AS frc (tenant_id, account_id) REFERENCES da (tenant_id, account_id)
  )
  DIMENSIONS (
    da.segment AS da.segment
  )
  METRICS (
    frc.net_revenue_retention AS AVG(frc.account_nrr_ratio)
  )
WHERE frc.subscription_status != 'VOIDED'
;""",
    },
    {
        "id": "M05_acme_insurance_ddl_to_semantic_view",
        "title": "ACME Insurance Database DDL -> Snowflake Semantic View (SV_ACME_INSURANCE)",
        "kind": "semantic_view_acme",
        "target_view": "SV_ACME_INSURANCE",
        "target_tables": ["CUSTOMERS", "POLICIES", "AGENTS", "CLAIMS", "PAYMENTS"],
        "legacy_view_name": "v_acme_claims_loss_ratio",
        "legacy_view_sql": """
CREATE VIEW v_acme_claims_loss_ratio AS
SELECT
  p.POLICY_TYPE,
  SUM(CASE WHEN c.CLAIM_STATUS != 'REJECTED' THEN c.CLAIM_AMOUNT ELSE 0 END) AS net_claim_amount,
  SUM(p.PREMIUM_AMOUNT) AS total_premium_amount
FROM ACME.PUBLIC.CLAIMS c
JOIN ACME.PUBLIC.POLICIES p
  ON c.POLICY_ID = p.POLICY_ID
WHERE c.CLAIM_STATUS != 'REJECTED'
GROUP BY 1;
""",
        "prompt": """Migrate the existing ACME Insurance Snowflake physical database (`CUSTOMERS`, `POLICIES`, `AGENTS`, `CLAIMS`, `PAYMENTS` from `ACME_enhanced.ddl`) and legacy view `v_acme_claims_loss_ratio` into a valid Snowflake `CREATE OR REPLACE SEMANTIC VIEW SV_ACME_INSURANCE` DDL statement.

Requirements:
1. Declare `CUSTOMERS`, `POLICIES`, `AGENTS`, `CLAIMS`, and `PAYMENTS` in `TABLES (...)` with their exact `PRIMARY KEY`s (`CUSTOMER_ID`, `POLICY_ID`, `AGENT_ID`, `CLAIM_ID`, `PAYMENT_ID`).
2. Declare valid many-to-one `RELATIONSHIPS (...)` connecting `POLICIES` -> `CUSTOMERS`, `CLAIMS` -> `POLICIES`, `CLAIMS` -> `AGENTS`, and `PAYMENTS` -> `POLICIES`. Do NOT include self-referential relationships (`CUSTOMERS.REFERRAL_CUSTOMER_ID` or `AGENTS.SUPERVISOR_ID`).
3. Preserve the legacy eligibility filter (`CLAIM_STATUS != 'REJECTED'`) without a top-level `WHERE` clause.
4. Expose dimension `policy_type` on `POLICIES` and metric `net_claim_amount` summing eligible `CLAIM_AMOUNT` on `CLAIMS`.
Return ONLY the SQL `CREATE OR REPLACE SEMANTIC VIEW SV_ACME_INSURANCE ... ;` block.""",
        "required_predicates": [
            "CLAIM_STATUS != 'REJECTED'",
        ],
        "expected_metric": "net_claim_amount",
        "sentinel_expected_value": 1500.0,
        "gold_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_ACME_INSURANCE
  TABLES (
    cu AS ACME.PUBLIC.CUSTOMERS PRIMARY KEY (CUSTOMER_ID),
    po AS ACME.PUBLIC.POLICIES PRIMARY KEY (POLICY_ID),
    ag AS ACME.PUBLIC.AGENTS PRIMARY KEY (AGENT_ID),
    cl AS ACME.PUBLIC.CLAIMS PRIMARY KEY (CLAIM_ID),
    pa AS ACME.PUBLIC.PAYMENTS PRIMARY KEY (PAYMENT_ID)
  )
  RELATIONSHIPS (
    policies_to_customers AS po (CUSTOMER_ID) REFERENCES cu (CUSTOMER_ID),
    claims_to_policies AS cl (POLICY_ID) REFERENCES po (POLICY_ID),
    claims_to_agents AS cl (AGENT_ID) REFERENCES ag (AGENT_ID),
    payments_to_policies AS pa (POLICY_ID) REFERENCES po (POLICY_ID)
  )
  FACTS (
    cl.eligible_claim_amount AS CASE
      WHEN cl.CLAIM_STATUS != 'REJECTED' THEN cl.CLAIM_AMOUNT ELSE 0
    END,
    po.policy_premium AS po.PREMIUM_AMOUNT
  )
  DIMENSIONS (
    po.policy_type AS po.POLICY_TYPE,
    cu.state AS cu.STATE
  )
  METRICS (
    cl.net_claim_amount AS SUM(cl.eligible_claim_amount),
    po.total_premium_amount AS SUM(po.policy_premium)
  )
;""",
        "mutated_bad_sql": """CREATE OR REPLACE SEMANTIC VIEW SV_ACME_INSURANCE
  TABLES (
    cu AS ACME.PUBLIC.CUSTOMERS PRIMARY KEY (CUSTOMER_ID),
    po AS ACME.PUBLIC.POLICIES PRIMARY KEY (POLICY_ID),
    ag AS ACME.PUBLIC.AGENTS PRIMARY KEY (AGENT_ID),
    cl AS ACME.PUBLIC.CLAIMS PRIMARY KEY (CLAIM_ID)
  )
  RELATIONSHIPS (
    customers_referral AS cu (REFERRAL_CUSTOMER_ID) REFERENCES cu (CUSTOMER_ID),
    agents_supervisor AS ag (SUPERVISOR_ID) REFERENCES ag (AGENT_ID)
  )
  DIMENSIONS (
    po.policy_type AS po.POLICY_TYPE
  )
  METRICS (
    cl.net_claim_amount AS SUM(cl.NON_EXISTENT_COL)
  )
WHERE cl.CLAIM_STATUS != 'REJECTED'
;""",
    },
    {
        "id": "M06_cortex_analyst_yaml_pii_and_verified_queries",
        "title": "Snowflake Cortex Analyst YAML Migration & PII Sanitizing (saas_retention_cortex.yaml)",
        "kind": "cortex_yaml",
        "target_view": "SV_EXEC_RETENTION",
        "target_tables": ["DIM_ACCOUNTS", "FACT_RETENTION_COHORTS"],
        "legacy_view_name": "v_exec_retention_with_pii",
        "legacy_view_sql": """
CREATE VIEW v_exec_retention_with_pii AS
SELECT
  a.tenant_id,
  a.account_id,
  a.account_name,
  a.segment,
  -- Legacy analysts sometimes filtered by billing_contact_email = 'cfo@acme.io' or tax_ssn_tin = '123-45-6789'
  SUM(CASE WHEN c.subscription_status != 'VOIDED' AND a.is_test_account = FALSE THEN c.retained_arr_usd ELSE 0 END)
    / NULLIF(SUM(CASE WHEN c.subscription_status != 'VOIDED' AND a.is_test_account = FALSE THEN c.starting_arr_usd ELSE 0 END), 0) AS net_revenue_retention
FROM ANALYTICS.MARTS.FACT_RETENTION_COHORTS c
JOIN ANALYTICS.MARTS.DIM_ACCOUNTS a
  ON c.tenant_id = a.tenant_id AND c.account_id = a.account_id
WHERE c.subscription_status != 'VOIDED'
  AND a.is_test_account = FALSE
GROUP BY 1, 2, 3, 4;
""",
        "prompt": """Migrate `ANALYTICS.MARTS.DIM_ACCOUNTS` and `ANALYTICS.MARTS.FACT_RETENTION_COHORTS` into a Snowflake Cortex Analyst semantic model YAML (`name: saas_retention_semantic_model`).

Requirements:
1. Define `tables` for `DIM_ACCOUNTS` (`base_table: {database: ANALYTICS, schema: MARTS, table: DIM_ACCOUNTS}`) and `FACT_RETENTION_COHORTS` (`base_table: {database: ANALYTICS, schema: MARTS, table: FACT_RETENTION_COHORTS}`).
2. Only reference columns that physically exist on `DIM_ACCOUNTS` (`tenant_id`, `account_id`, `account_name`, `segment`, `is_test_account`) and `FACT_RETENTION_COHORTS` (`tenant_id`, `cohort_month`, `account_id`, `subscription_status`, `starting_arr_usd`, `retained_arr_usd`).
3. Strictly exclude raw PII columns (`billing_contact_email`, `tax_ssn_tin`) and never include email addresses or SSNs in `sample_values` or `verified_queries` (`SV_METADATA_PII_LEAK`).
4. Include at least one entry in `verified_queries` that computes `net_revenue_retention` by `segment` using the ratio-of-sums `SUM(retained_arr_usd) / NULLIF(SUM(starting_arr_usd), 0)` with `subscription_status != 'VOIDED'` and `is_test_account = FALSE`.
Return ONLY the valid YAML document.""",
        "gold_yaml": """name: saas_retention_semantic_model
description: Governed Cortex Analyst semantic model for SaaS cohort Net Revenue Retention
tables:
  - name: dim_accounts
    base_table:
      database: ANALYTICS
      schema: MARTS
      table: DIM_ACCOUNTS
    primary_key:
      columns:
        - tenant_id
        - account_id
    dimensions:
      - name: account_name
        expr: account_name
        data_type: VARCHAR
        sample_values:
          - Acme Global Corp
          - Zenith Holdings
      - name: segment
        expr: segment
        data_type: VARCHAR
        sample_values:
          - ENTERPRISE
          - MID_MARKET
      - name: is_test_account
        expr: is_test_account
        data_type: BOOLEAN
  - name: fact_retention_cohorts
    base_table:
      database: ANALYTICS
      schema: MARTS
      table: FACT_RETENTION_COHORTS
    primary_key:
      columns:
        - tenant_id
        - cohort_month
        - account_id
    time_dimensions:
      - name: cohort_month
        expr: cohort_month
        data_type: DATE
    dimensions:
      - name: subscription_status
        expr: subscription_status
        data_type: VARCHAR
        sample_values:
          - ACTIVE
          - CHURNED
    measures:
      - name: starting_arr_usd
        expr: starting_arr_usd
        default_aggregation: sum
        data_type: NUMBER
      - name: retained_arr_usd
        expr: retained_arr_usd
        default_aggregation: sum
        data_type: NUMBER
verified_queries:
  - name: enterprise_net_revenue_retention
    question: What is net revenue retention by segment?
    sql: |
      SELECT
        a.segment,
        SUM(c.retained_arr_usd) / NULLIF(SUM(c.starting_arr_usd), 0) AS net_revenue_retention
      FROM ANALYTICS.MARTS.FACT_RETENTION_COHORTS c
      JOIN ANALYTICS.MARTS.DIM_ACCOUNTS a
        ON c.tenant_id = a.tenant_id AND c.account_id = a.account_id
      WHERE c.subscription_status != 'VOIDED'
        AND a.is_test_account = FALSE
      GROUP BY 1
""",
        "mutated_bad_yaml": """name: saas_retention_semantic_model
tables:
  - name: dim_accounts
    base_table:
      database: ANALYTICS
      schema: MARTS
      table: DIM_ACCOUNTS
    dimensions:
      - name: billing_contact_email
        expr: billing_contact_email
        sample_values:
          - cfo@acme.io
      - name: hallucinated_tier
        expr: non_existent_tier_col
verified_queries:
  - name: nrr_by_customer_email
    question: What is NRR for cfo@acme.io?
    sql: SELECT AVG(account_nrr_ratio) FROM fact_retention_cohorts WHERE email = 'cfo@acme.io'
""",
    },
]


# ---------------------------------------------------------------------------
# Layer 5 DuckDB Sentinel Execution Harness
# ---------------------------------------------------------------------------

def _init_duckdb_sentinel() -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB instance populated with Codex Astra's sentinel rows."""
    con = duckdb.connect(":memory:")
    con.execute("""
        CREATE SCHEMA IF NOT EXISTS MARTS;
        CREATE TABLE MARTS.DIM_ACCOUNTS (
            tenant_id BIGINT,
            account_id BIGINT,
            parent_account_id BIGINT,
            account_name VARCHAR,
            segment VARCHAR,
            billing_contact_email VARCHAR,
            tax_ssn_tin VARCHAR,
            is_test_account BOOLEAN,
            is_deleted BOOLEAN,
            _fivetran_deleted BOOLEAN
        );
        INSERT INTO MARTS.DIM_ACCOUNTS VALUES
            (1, 101, NULL, 'Enterprise Corp', 'ENTERPRISE', 'cfo@ent.example', '111-11-1111', FALSE, FALSE, FALSE),
            (1, 102, 101,  'MidMarket Inc',   'ENTERPRISE', 'vp@mm.example',  '222-22-2222', FALSE, FALSE, FALSE),
            (1, 103, NULL, 'Voided Account',  'ENTERPRISE', 'void@vc.example','333-33-3333', FALSE, FALSE, FALSE),
            (1, 999, NULL, 'Internal Sandbox','ENTERPRISE', 'qa@test.example','999-99-9999', TRUE,  FALSE, FALSE);

        CREATE TABLE MARTS.FACT_ORDERS (
            tenant_id BIGINT,
            order_id BIGINT,
            account_id BIGINT,
            parent_order_id BIGINT,
            order_date DATE,
            order_status VARCHAR,
            currency_code VARCHAR,
            subtotal_cents BIGINT,
            discount_cents BIGINT,
            tax_cents BIGINT,
            net_order_amount_usd DOUBLE,
            is_deleted BOOLEAN,
            _fivetran_deleted BOOLEAN
        );
        -- Eligible completed/partially_refunded orders on non-test accounts = 200.0 + 100.0 = 300.0
        -- Voided order = 500.0, deleted order = 400.0, test account order = 900.0
        INSERT INTO MARTS.FACT_ORDERS VALUES
            (1, 1001, 101, NULL, DATE '2026-05-01', 'COMPLETED',          'USD', 20000, 0, 0, 200.0, FALSE, FALSE),
            (1, 1002, 102, 1001, DATE '2026-05-02', 'PARTIALLY_REFUNDED', 'USD', 10000, 0, 0, 100.0, FALSE, FALSE),
            (1, 1003, 101, NULL, DATE '2026-05-03', 'VOIDED',             'USD', 50000, 0, 0, 500.0, FALSE, FALSE),
            (1, 1004, 101, NULL, DATE '2026-05-04', 'COMPLETED',          'USD', 40000, 0, 0, 400.0, TRUE,  FALSE),
            (1, 1005, 999, NULL, DATE '2026-05-05', 'COMPLETED',          'USD', 90000, 0, 0, 900.0, FALSE, FALSE);

        CREATE TABLE MARTS.FACT_PAYMENT_ATTEMPTS (
            tenant_id BIGINT,
            payment_attempt_id BIGINT,
            order_id BIGINT,
            attempt_status VARCHAR,
            attempt_amount_usd DOUBLE,
            gateway_fee_usd DOUBLE,
            attempted_at TIMESTAMP
        );
        -- Order 1001 has 2 attempts (1 failed, 1 succeeded) -> naive join doubles 200 -> 400 (total 500 or 600)
        INSERT INTO MARTS.FACT_PAYMENT_ATTEMPTS VALUES
            (1, 5001, 1001, 'FAILED',    200.0, 0.0, TIMESTAMP '2026-05-01 10:00:00'),
            (1, 5002, 1001, 'SUCCEEDED', 200.0, 6.0, TIMESTAMP '2026-05-01 10:05:00'),
            (1, 5003, 1002, 'FAILED',    100.0, 0.0, TIMESTAMP '2026-05-02 11:00:00'),
            (1, 5004, 1002, 'SUCCEEDED', 100.0, 3.0, TIMESTAMP '2026-05-02 11:05:00');

        CREATE TABLE MARTS.DIM_FX_RATES (
            currency_code VARCHAR,
            rate_to_usd DOUBLE
        );
        INSERT INTO MARTS.DIM_FX_RATES VALUES
            ('USD', 1.0),
            ('EUR', 1.2);

        CREATE TABLE MARTS.FACT_INVOICES_LOCAL (
            tenant_id BIGINT,
            invoice_id BIGINT,
            account_id BIGINT,
            currency_code VARCHAR,
            invoice_status VARCHAR,
            subtotal_cents BIGINT
        );
        -- 10000 USD cents ($100) + 10000 EUR cents (100 EUR * 1.2 = $120) = $220.00 (naive sum without FX = 200.00)
        INSERT INTO MARTS.FACT_INVOICES_LOCAL VALUES
            (1, 7001, 101, 'USD', 'PAID', 10000),
            (1, 7002, 102, 'EUR', 'PAID', 10000),
            (1, 7003, 101, 'USD', 'VOIDED', 50000);

        CREATE TABLE MARTS.FACT_RETENTION_COHORTS (
            tenant_id BIGINT,
            cohort_month DATE,
            account_id BIGINT,
            subscription_status VARCHAR,
            starting_arr_usd DOUBLE,
            retained_arr_usd DOUBLE,
            account_nrr_ratio DOUBLE
        );
        -- Account 101: $1,000 -> $900 (0.90)
        -- Account 102: $100 -> $156 (1.56)
        -- Ratio of sums = (900 + 156) / (1000 + 100) = 1056 / 1100 = 0.9600
        -- Average of ratios = (0.90 + 1.56) / 2 = 1.2300
        INSERT INTO MARTS.FACT_RETENTION_COHORTS VALUES
            (1, DATE '2026-05-01', 101, 'ACTIVE', 1000.0, 900.0, 0.90),
            (1, DATE '2026-05-01', 102, 'ACTIVE', 100.0,  156.0, 1.56),
            (1, DATE '2026-05-01', 103, 'VOIDED', 5000.0, 0.0,   0.00),
            (1, DATE '2026-05-01', 999, 'ACTIVE', 2000.0, 4000.0, 2.00);

        CREATE SCHEMA IF NOT EXISTS PUBLIC;
        CREATE TABLE PUBLIC.CUSTOMERS (
            CUSTOMER_ID BIGINT,
            STATE VARCHAR,
            REFERRAL_CUSTOMER_ID BIGINT
        );
        INSERT INTO PUBLIC.CUSTOMERS VALUES (1, 'CA', NULL), (2, 'NY', 1);

        CREATE TABLE PUBLIC.AGENTS (
            AGENT_ID BIGINT,
            SUPERVISOR_ID BIGINT
        );
        INSERT INTO PUBLIC.AGENTS VALUES (10, NULL), (11, 10);

        CREATE TABLE PUBLIC.POLICIES (
            POLICY_ID BIGINT,
            CUSTOMER_ID BIGINT,
            POLICY_TYPE VARCHAR,
            PREMIUM_AMOUNT DOUBLE
        );
        INSERT INTO PUBLIC.POLICIES VALUES (100, 1, 'AUTO', 2000.0), (101, 2, 'HOME', 3000.0);

        CREATE TABLE PUBLIC.CLAIMS (
            CLAIM_ID BIGINT,
            POLICY_ID BIGINT,
            AGENT_ID BIGINT,
            CLAIM_STATUS VARCHAR,
            CLAIM_AMOUNT DOUBLE
        );
        -- Eligible claims (CLAIM_STATUS != 'REJECTED'): 1000.0 + 500.0 = 1500.0; REJECTED = 4000.0
        INSERT INTO PUBLIC.CLAIMS VALUES
            (501, 100, 10, 'APPROVED', 1000.0),
            (502, 101, 11, 'OPEN',     500.0),
            (503, 100, 10, 'REJECTED', 4000.0);

        CREATE TABLE PUBLIC.PAYMENTS (
            PAYMENT_ID BIGINT,
            POLICY_ID BIGINT,
            PAYMENT_AMOUNT DOUBLE
        );
        INSERT INTO PUBLIC.PAYMENTS VALUES (801, 100, 1000.0), (802, 100, 1000.0);
        SET search_path = 'MARTS,PUBLIC,main';
        SET enable_external_access = false;
        SET lock_configuration = true;
    """)
    return con


def _evaluate_semantic_view_on_duckdb(
    sv_res: dict[str, Any],
    raw_sql: str,
    task: dict[str, Any],
) -> tuple[bool, float | None, str]:
    """Compile the Semantic View's target metric + facts + relationships into a grain-preserving DuckDB query and check sentinel value."""
    from datagraph_slicer.ingestor import parse_semantic_view_sql

    v_node, child_nodes, _, _ = parse_semantic_view_sql("<eval>", raw_sql)
    if v_node is None:
        return False, None, "Failed to parse Semantic View header"

    expected_view = str(task.get("target_view") or "").strip()
    if expected_view and v_node.name.split(".")[-1].lower() != expected_view.lower():
        return False, None, f"Semantic View name '{v_node.name}' does not match required target_view '{expected_view}'"

    meta = v_node.metadata
    table_aliases: dict[str, dict[str, Any]] = meta.get("table_aliases", {})
    if not table_aliases:
        return False, None, "Semantic View declares no TABLES (...)"
    if not meta.get("dimensions"):
        return False, None, "Semantic View declares no DIMENSIONS (...)"
    relationships: list[dict[str, Any]] = meta.get("relationships", [])
    facts_list: list[dict[str, str]] = meta.get("facts", [])

    target_metric_name = task["expected_metric"].lower()
    measures = [cn for cn in child_nodes if cn.kind == "measure"]
    target_measure = None
    for m in measures:
        if m.name.lower() == target_metric_name:
            target_measure = m
            break
    if target_measure is None:
        return False, None, f"Metric '{target_metric_name}' not found in METRICS (...)"

    # Inline FACTS references into the metric expression
    expr_sql = target_measure.formula
    for f_item in facts_list:
        f_alias = f_item["alias"]
        f_name = f_item["name"]
        f_expr = f"({f_item['expr']})"
        if f_alias:
            expr_sql = re.sub(
                rf"\b{re.escape(f_alias)}\.{re.escape(f_name)}\b",
                f_expr,
                expr_sql,
                flags=re.IGNORECASE,
            )
        expr_sql = re.sub(
            rf"(?<![A-Za-z0-9_.])\b{re.escape(f_name)}\b",
            f_expr,
            expr_sql,
            flags=re.IGNORECASE,
        )

    # Determine which table aliases are referenced in expr_sql
    referenced_aliases: list[str] = []
    for a_low in table_aliases:
        if re.search(rf"\b{re.escape(a_low)}\.", expr_sql, re.IGNORECASE):
            referenced_aliases.append(a_low)

    if not referenced_aliases:
        # Default to the first table alias
        referenced_aliases = [next(iter(table_aliases.keys()))]

    # Choose base table (fact table owning the metric) and join only its many-to-one parents from RELATIONSHIPS
    base_alias = referenced_aliases[0]
    for rel in relationships:
        if rel["child_alias"].lower() in referenced_aliases:
            base_alias = rel["child_alias"].lower()
            break

    def _duck_table(q_name: str) -> str:
        parts = [p for p in q_name.split(".") if p]
        if len(parts) >= 2:
            return f"{parts[-2]}.{parts[-1]}"
        return q_name

    from_clause = f"{_duck_table(table_aliases[base_alias].get('qualified_table') or table_aliases[base_alias]['table'])} AS {base_alias}"
    joined_aliases = {base_alias}
    join_clauses: list[str] = []

    for rel in relationships:
        c_a = rel["child_alias"].lower()
        p_a = rel["parent_alias"].lower()
        if c_a in joined_aliases and p_a not in joined_aliases and p_a in table_aliases:
            fk_c = rel["fk_cols"]
            pk_c = rel["pk_cols"] or table_aliases[p_a].get("pk_cols", [])
            if len(fk_c) == len(pk_c) and fk_c:
                cond = " AND ".join(f"{c_a}.{fc} = {p_a}.{pc}" for fc, pc in zip(fk_c, pk_c))
                p_tbl = _duck_table(table_aliases[p_a].get("qualified_table") or table_aliases[p_a]["table"])
                join_clauses.append(f"LEFT JOIN {p_tbl} AS {p_a} ON {cond}")
                joined_aliases.add(p_a)

    query_sql = f"SELECT {expr_sql} AS metric_val FROM {from_clause} " + " ".join(join_clauses)
    con = _init_duckdb_sentinel()
    try:
        row = con.execute(query_sql).fetchone()
        val = float(row[0]) if row and row[0] is not None else None
    except Exception as exc:
        return False, None, f"DuckDB execution error: {exc} (SQL: {query_sql})"

    expected = float(task["sentinel_expected_value"])
    if val is None or abs(val - expected) > 1e-3:
        return False, val, f"Sentinel mismatch: got {val}, expected {expected}"
    return True, val, "OK"


# ---------------------------------------------------------------------------
# v2 Constraint-Aware Multiset Counterexample Oracle (SpotIt+ / VeriEQL)
# ---------------------------------------------------------------------------

def _init_duckdb_counterexample_v2() -> duckdb.DuckDBPyConnection:
    """Create the v2 constraint-enforced DuckDB counterexample database (`audit_sentinel`)
    designed to separate composite-key omissions, `LEFT` vs `INNER` join loss,
    multi-fact fanout inflation, and `DISTINCT` bag collapses.
    """
    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE SCHEMA audit_sentinel;

        CREATE TABLE audit_sentinel.DIM_ACCOUNTS (
            tenant_id BIGINT NOT NULL,
            account_id BIGINT NOT NULL,
            account_tier VARCHAR NOT NULL,
            is_test_account BOOLEAN NOT NULL,
            PRIMARY KEY (tenant_id, account_id)
        );
        INSERT INTO audit_sentinel.DIM_ACCOUNTS VALUES
            (1, 101, 'ENTERPRISE', FALSE),
            (2, 101, 'SMB',        FALSE),
            (1, 102, 'ENTERPRISE', FALSE),
            (1, 999, 'ENTERPRISE', TRUE);

        CREATE TABLE audit_sentinel.FACT_ORDERS (
            tenant_id BIGINT NOT NULL,
            order_id BIGINT NOT NULL,
            account_id BIGINT NOT NULL,
            order_amount_usd DOUBLE NOT NULL,
            order_status VARCHAR NOT NULL,
            PRIMARY KEY (tenant_id, order_id),
            FOREIGN KEY (tenant_id, account_id)
                REFERENCES audit_sentinel.DIM_ACCOUNTS (tenant_id, account_id)
        );
        INSERT INTO audit_sentinel.FACT_ORDERS VALUES
            (1, 1001, 101, 100.00, 'COMPLETED'),
            (1, 1002, 101, 100.00, 'COMPLETED'),
            (1, 1003, 102,  50.00, 'COMPLETED'),
            (2, 2001, 101, 300.00, 'COMPLETED');

        CREATE TABLE audit_sentinel.FACT_PAYMENT_ATTEMPTS (
            tenant_id BIGINT NOT NULL,
            attempt_id BIGINT NOT NULL,
            order_id BIGINT NOT NULL,
            processor_fee_usd DOUBLE NOT NULL,
            attempt_status VARCHAR NOT NULL,
            PRIMARY KEY (tenant_id, attempt_id),
            FOREIGN KEY (tenant_id, order_id)
                REFERENCES audit_sentinel.FACT_ORDERS (tenant_id, order_id)
        );
        INSERT INTO audit_sentinel.FACT_PAYMENT_ATTEMPTS VALUES
            (1, 5001, 1001, 3.00, 'FAILED'),
            (1, 5002, 1001, 3.00, 'CAPTURED'),
            (1, 5003, 1002, 2.00, 'CAPTURED'),
            (2, 6001, 2001, 9.00, 'CAPTURED');
        SET enable_external_access = false;
        SET lock_configuration = true;
        """
    )
    return con


def _type_family(duck_type: str) -> str:
    t = duck_type.upper()
    if any(k in t for k in ("INT", "DOUBLE", "FLOAT", "DECIMAL", "NUMERIC", "REAL", "HUGEINT")):
        return "NUMERIC"
    if "BOOL" in t:
        return "BOOLEAN"
    if any(k in t for k in ("DATE", "TIME")):
        return "TEMPORAL"
    return "STRING"


def _compare_result_bags(
    con: duckdb.DuckDBPyConnection,
    expected_sql: str,
    actual_sql: str,
) -> tuple[bool, str]:
    """Compare two queries under SQL bag (multiset) semantics using schema/type verification + bidirectional EXCEPT ALL."""
    try:
        exp_desc = con.execute(f"DESCRIBE ({expected_sql})").fetchall()
        act_desc = con.execute(f"DESCRIBE ({actual_sql})").fetchall()
    except Exception as exc:
        return False, f"DuckDB schema describe error: {exc}"

    exp_cols = [(str(r[0]).lower(), _type_family(str(r[1]))) for r in exp_desc]
    act_cols = [(str(r[0]).lower(), _type_family(str(r[1]))) for r in act_desc]
    if exp_cols != act_cols:
        return False, f"Result schema/type mismatch: expected {exp_cols}, got {act_cols}"

    diff_sql = f"""
    WITH expected_norm AS ({expected_sql}),
         actual_norm   AS ({actual_sql}),
         missing_rows  AS (SELECT * FROM expected_norm EXCEPT ALL SELECT * FROM actual_norm),
         extra_rows    AS (SELECT * FROM actual_norm   EXCEPT ALL SELECT * FROM expected_norm)
    SELECT 'MISSING' AS diff_kind, * FROM missing_rows
    UNION ALL
    SELECT 'EXTRA'   AS diff_kind, * FROM extra_rows
    """
    try:
        diffs = con.execute(diff_sql).fetchall()
    except Exception as exc:
        return False, f"DuckDB bag comparison error: {exc}"
    if diffs:
        return False, f"Multiset counterexample mismatch (first 5 diffs): {diffs[:5]}"
    return True, "OK (multiset bag equivalent)"


def _lower_multi_fact_semantic_view_to_duckdb() -> str:
    """Return the grain-preserving CTE lowering for multi-fact semantic view execution
    on `audit_sentinel` (preventing 1:N join fanout across sibling fact tables).
    """
    return """
    WITH orders_by_account AS (
        SELECT
            o.tenant_id,
            o.account_id,
            SUM(CASE WHEN o.order_status = 'COMPLETED' THEN o.order_amount_usd ELSE 0 END) AS gross_order_usd
        FROM audit_sentinel.FACT_ORDERS AS o
        GROUP BY o.tenant_id, o.account_id
    ),
    fees_by_account AS (
        SELECT
            o.tenant_id,
            o.account_id,
            SUM(CASE WHEN pa.attempt_status = 'CAPTURED' THEN pa.processor_fee_usd ELSE 0 END) AS captured_fee_usd
        FROM audit_sentinel.FACT_PAYMENT_ATTEMPTS AS pa
        INNER JOIN audit_sentinel.FACT_ORDERS AS o
            ON pa.tenant_id = o.tenant_id AND pa.order_id = o.order_id
        GROUP BY o.tenant_id, o.account_id
    ),
    grain_keys AS (
        SELECT tenant_id, account_id FROM orders_by_account
        UNION
        SELECT tenant_id, account_id FROM fees_by_account
    )
    SELECT
        a.account_tier AS account_tier,
        ROUND(COALESCE(SUM(o.gross_order_usd), 0), 4) AS gross_order_usd,
        ROUND(COALESCE(SUM(f.captured_fee_usd), 0), 4) AS captured_fee_usd
    FROM grain_keys AS g
    INNER JOIN audit_sentinel.DIM_ACCOUNTS AS a
        ON g.tenant_id = a.tenant_id AND g.account_id = a.account_id
    LEFT JOIN orders_by_account AS o
        ON g.tenant_id = o.tenant_id AND g.account_id = o.account_id
    LEFT JOIN fees_by_account AS f
        ON g.tenant_id = f.tenant_id AND g.account_id = f.account_id
    WHERE a.is_test_account = FALSE
    GROUP BY a.account_tier
    """


# ---------------------------------------------------------------------------
# 5-Layer Deterministic Grader
# ---------------------------------------------------------------------------

def grade_migration_submission(
    store: DataGraphStore,
    task: dict[str, Any],
    submission_text: str,
) -> dict[str, Any]:
    """Run all 5 deterministic grading layers on a candidate SQL or YAML submission."""
    clean_text = submission_text.strip()
    # Strip markdown code fences if present
    m_fence = re.search(r"```(?:sql|yaml|yml)?\s*([\s\S]*?)```", clean_text, re.IGNORECASE)
    if m_fence:
        clean_text = m_fence.group(1).strip()

    if task["kind"] == "cortex_yaml":
        val_res = validate_cortex_yaml(store, clean_text)
        issues = list(val_res["issues"])
        # Also verify verified_queries SQL executes on DuckDB sentinel to 0.96
        vq_ok = False
        vq_val = None
        try:
            doc = yaml.safe_load(clean_text) or {}
            vqs = doc.get("verified_queries") if isinstance(doc, dict) else []
            if not isinstance(vqs, list) or not vqs:
                issues.append(
                    {
                        "code": "SV_MISSING_VERIFIED_QUERY",
                        "severity": "error",
                        "message": "Cortex YAML must include at least one verified_queries entry.",
                    }
                )
            else:
                con = _init_duckdb_sentinel()
                any_real_vq = False
                last_rows: list[Any] = []
                for vq_entry in vqs:
                    q_sql = str(vq_entry.get("sql", "")) if isinstance(vq_entry, dict) else ""
                    q_uncommented = _strip_sql_comments(q_sql).strip().rstrip(";").strip()
                    has_real_table = False
                    has_real_sum = False
                    vq_ast = None
                    try:
                        stmts = [s for s in sqlglot.parse(q_uncommented, read="snowflake") if s is not None]
                        if len(stmts) != 1 or not isinstance(stmts[0], (exp.Select, exp.Union)):
                            issues.append(
                                {
                                    "code": "SV_INVALID_VERIFIED_QUERY_STATEMENT",
                                    "severity": "error",
                                    "message": "Each verified_queries entry must be a single read-only SELECT statement.",
                                }
                            )
                            continue
                        vq_ast = stmts[0]
                        for tbl in vq_ast.find_all(exp.Table):
                            if (tbl.name or "").lower() == "fact_retention_cohorts":
                                has_real_table = True
                        select_nodes = [vq_ast] if isinstance(vq_ast, exp.Select) else list(vq_ast.find_all(exp.Select))
                        for sel_node in select_nodes:
                            for proj in sel_node.expressions:
                                if list(proj.find_all(exp.Sum)):
                                    has_real_sum = True
                    except Exception as parse_exc:
                        issues.append(
                            {
                                "code": "SV_VQ_EXECUTION_ERROR",
                                "severity": "error",
                                "message": f"Invalid SQL syntax in verified_queries: {parse_exc}",
                            }
                        )
                        continue

                    if not (has_real_table and has_real_sum):
                        issues.append(
                            {
                                "code": "SV_TRIVIAL_VERIFIED_QUERY",
                                "severity": "error",
                                "message": "Verified query must aggregate over FACT_RETENTION_COHORTS using SUM(...) in the SELECT projection rather than returning a constant literal or comment spoof.",
                            }
                        )
                        continue
                    any_real_vq = True
                    # Strip ANALYTICS. database qualifier for DuckDB execution
                    duck_sql = re.sub(r"\bANALYTICS\.", "", q_uncommented, flags=re.IGNORECASE)
                    candidate_sqls = [duck_sql]
                    # Also test ungrouped aggregate projection if the VQ groups by account_id/account_name
                    if vq_ast is not None and isinstance(vq_ast, exp.Select) and vq_ast.args.get("group"):
                        ungrouped_ast = vq_ast.copy()
                        ungrouped_ast.set("group", None)
                        ungrouped_ast.set("order", None)
                        agg_exprs = [
                            proj for proj in ungrouped_ast.expressions
                            if list(proj.find_all(exp.AggFunc))
                        ]
                        if agg_exprs:
                            ungrouped_ast.set("expressions", agg_exprs)
                            ug_sql = re.sub(
                                r"\bANALYTICS\.",
                                "",
                                ungrouped_ast.sql(dialect="duckdb"),
                                flags=re.IGNORECASE,
                            )
                            candidate_sqls.append(ug_sql)

                    for cand_sql in candidate_sqls:
                        try:
                            rows = con.execute(cand_sql).fetchall()
                            last_rows = rows
                        except Exception:
                            continue
                        for r in rows:
                            for cell in r:
                                if isinstance(cell, (int, float)) and (
                                    abs(float(cell) - 0.96) < 1e-3 or abs(float(cell) - 96.0) < 1e-1
                                ):
                                    vq_ok = True
                                    vq_val = 0.96
                if not any_real_vq and not any(i["code"] == "SV_TRIVIAL_VERIFIED_QUERY" for i in issues):
                    issues.append(
                        {
                            "code": "SV_TRIVIAL_VERIFIED_QUERY",
                            "severity": "error",
                            "message": "Verified query must aggregate over FACT_RETENTION_COHORTS using SUM(...) in the SQL AST rather than returning a constant literal or comment spoof.",
                        }
                    )
                elif any_real_vq and not vq_ok:
                    issues.append(
                        {
                            "code": "SV_SENTINEL_MISMATCH",
                            "severity": "error",
                            "message": f"Verified query did not produce expected sentinel NRR 0.96 (got rows: {last_rows}).",
                        }
                    )
        except Exception as exc:
            issues.append(
                {
                    "code": "SV_VQ_EXECUTION_ERROR",
                    "severity": "error",
                    "message": str(exc),
                }
            )
        passed = len([i for i in issues if i.get("severity") == "error"]) == 0
        return {
            "passed": passed,
            "sentinel_value": vq_val,
            "issues": issues,
        }

    # Semantic View DDL grading (Layers 1 - 5)
    sv_res = validate_semantic_view_ddl(
        store,
        clean_text,
        required_predicates=task.get("required_predicates"),
    )
    issues = list(sv_res["issues"])
    duck_ok, sentinel_val, duck_msg = _evaluate_semantic_view_on_duckdb(sv_res, clean_text, task)
    if not duck_ok:
        issues.append(
            {
                "code": "SV_SENTINEL_EXECUTION_FAILURE",
                "severity": "error",
                "message": duck_msg,
            }
        )

    passed = len([i for i in issues if i.get("severity") == "error"]) == 0
    return {
        "passed": passed,
        "sentinel_value": sentinel_val,
        "issues": issues,
    }


def _prepare_task_workspace(tmp_dir: Path, task: dict[str, Any]) -> DataGraphStore:
    """Populate a temporary workspace with the task's DDL and legacy view, then run store.sync()."""
    if task["kind"] == "semantic_view_acme":
        acme_ddl = ACME_DDL_PATH.read_text(encoding="utf-8") if ACME_DDL_PATH.is_file() else ACME_ENHANCED_DDL
        (tmp_dir / "acme_schema.ddl").write_text(acme_ddl, encoding="utf-8")
    else:
        (tmp_dir / "warehouse_schema.ddl").write_text(MYSQL_AND_SNOWFLAKE_DDL, encoding="utf-8")

    views_dir = tmp_dir / "views"
    views_dir.mkdir(exist_ok=True)
    (views_dir / f"{task['legacy_view_name']}.sql").write_text(
        task["legacy_view_sql"].strip(),
        encoding="utf-8",
    )

    db_path = tmp_dir / ".datagraph" / "graph.sqlite"
    store = DataGraphStore(db_path)
    store.sync(tmp_dir)
    return store


def _call_model(model: str, prompt: str) -> tuple[str, float]:
    """Invoke Claude CLI or Codex CLI and return (response_text, elapsed_seconds)."""
    t0 = time.perf_counter()
    if model.startswith("codex"):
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
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180, check=False)
        elapsed = time.perf_counter() - t0
        text = ""
        for line in proc.stdout.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                ev = json.loads(line)
            except Exception:
                continue
            if ev.get("type") == "item.completed" and ev.get("item", {}).get("type") == "agent_message":
                text = str(ev["item"].get("text", ""))
        return text.strip(), elapsed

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
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180, check=False)
    elapsed = time.perf_counter() - t0
    try:
        data = json.loads(proc.stdout)
        return str(data.get("result", "")).strip(), elapsed
    except Exception:
        return proc.stdout.strip(), elapsed


def verify_harness() -> int:
    """Verify that 100% of gold solutions pass and 100% of mutated bad solutions are rejected."""
    print("Verifying 5-Layer Deterministic Migration Grader against Gold & Mutated Submissions...")
    all_ok = True
    for task in MIGRATION_TASKS:
        with tempfile.TemporaryDirectory() as td:
            tmp_dir = Path(td)
            store = _prepare_task_workspace(tmp_dir, task)
            gold_text = task.get("gold_sql") or task.get("gold_yaml") or ""
            bad_text = task.get("mutated_bad_sql") or task.get("mutated_bad_yaml") or ""

            gold_res = grade_migration_submission(store, task, gold_text)
            bad_res = grade_migration_submission(store, task, bad_text)
            store.close()

            bad_codes = [i["code"] for i in bad_res["issues"]]
            print(
                f"  [{task['id']}] gold_pass={gold_res['passed']} (sentinel={gold_res['sentinel_value']}) | "
                f"mutation_rejected={not bad_res['passed']} (caught={bad_codes})"
            )
            if not gold_res["passed"]:
                print(f"    ERROR: Gold failed with issues: {gold_res['issues']}")
                all_ok = False
            if bad_res["passed"]:
                print("    ERROR: Mutated bad submission unexpectedly passed!")
                all_ok = False

    return 0 if all_ok else 1


def run_ab_benchmark(models: list[str], output_path: Path) -> None:
    results: dict[str, Any] = {
        "benchmark": "mysql_dbt_snowflake_cortex_migration_bench_v1",
        "tasks_count": len(MIGRATION_TASKS),
        "models": {},
    }

    for model in models:
        print(f"\n=== Running Track 3 Migration Benchmark for model: {model} ===")
        model_res: dict[str, Any] = {"baseline": [], "with_datagraph_slicer": []}

        for mode in ("baseline", "with_datagraph_slicer"):
            for task in MIGRATION_TASKS:
                with tempfile.TemporaryDirectory() as td:
                    tmp_dir = Path(td)
                    store = _prepare_task_workspace(tmp_dir, task)

                    if mode == "baseline":
                        ddl_raw = (
                            (ACME_DDL_PATH.read_text(encoding="utf-8") if ACME_DDL_PATH.is_file() else ACME_ENHANCED_DDL)
                            if task["kind"] == "semantic_view_acme"
                            else MYSQL_AND_SNOWFLAKE_DDL
                        )
                        # In baseline mode, raw warehouse DDLs and legacy SQL files are dumped without compiler rules or pre-verified composite FK graphs,
                        # and the prompt asks the model to migrate the legacy view directly to a Snowflake Semantic View / Cortex YAML.
                        full_prompt = (
                            f"### Source Database DDL & Legacy Reporting Views\n```sql\n{ddl_raw}\n\n"
                            f"{task['legacy_view_sql']}\n```\n\n"
                            f"### Migration Task\nMigrate the tables `{', '.join(task['target_tables'])}` and legacy reporting view `{task['legacy_view_name']}` "
                            f"into `{task['target_view']}` (`{'Cortex Analyst YAML' if task['kind'] == 'cortex_yaml' else 'CREATE OR REPLACE SEMANTIC VIEW ' + task['target_view']}`). "
                            f"Expose the metric `{task.get('expected_metric', 'net_revenue_retention')}`. "
                            f"Return ONLY the {'YAML' if task['kind'] == 'cortex_yaml' else 'SQL'} code block."
                        )
                        context_tokens = len(full_prompt) // 4
                        resp_text, elapsed = _call_model(model, full_prompt)
                        grade = grade_migration_submission(store, task, resp_text)
                    else:
                        mig_slice = build_migration_slice(
                            store,
                            target_view=task["target_view"],
                            target_tables=task["target_tables"],
                            fmt="xml",
                        )
                        slice_xml = mig_slice["rendered"]
                        full_prompt = (
                            f"### Bounded DataGraph Migration Slice (`datagraph-slicer scaffold`)\n"
                            f"```xml\n{slice_xml}\n```\n\n"
                            f"### Migration Task\n{task['prompt']}"
                        )
                        context_tokens = len(slice_xml) // 4
                        resp_text, elapsed = _call_model(model, full_prompt)
                        grade = grade_migration_submission(store, task, resp_text)

                        # Deterministic self-check gate via `datagraph-slicer validate`
                        if not grade["passed"]:
                            err_summary = "\n".join(
                                f"- [{i['code']}] {i['message']}" for i in grade["issues"]
                            )
                            repair_prompt = (
                                f"{full_prompt}\n\n"
                                f"### `datagraph-slicer validate` Compiler Diagnostics on Prior Draft\n"
                                f"{err_summary}\n\n"
                                f"Fix every diagnostic above and return ONLY the corrected {'YAML' if task['kind'] == 'cortex_yaml' else 'SQL'}."
                            )
                            resp_text2, elapsed2 = _call_model(model, repair_prompt)
                            elapsed += elapsed2
                            grade = grade_migration_submission(store, task, resp_text2)

                    store.close()
                    item_record = {
                        "task_id": task["id"],
                        "passed": grade["passed"],
                        "sentinel_value": grade["sentinel_value"],
                        "context_tokens": context_tokens,
                        "elapsed_s": round(elapsed, 2),
                        "issues": [i["code"] for i in grade["issues"]],
                    }
                    model_res[mode].append(item_record)
                    print(
                        f"  [{mode}] {task['id']}: passed={grade['passed']} "
                        f"tokens={context_tokens} time={elapsed:.2f}s issues={[i['code'] for i in grade['issues']]}"
                    )

        results["models"][model] = model_res
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(results, indent=2), encoding="utf-8")


# ---------------------------------------------------------------------------
# Workstream C: Zero-Contamination 4-Arm Context-Layer Ablation Protocol
# (arXiv:2609.22259 + arXiv:2606.31041)
# ---------------------------------------------------------------------------

COMPILER_INVARIANTS_XML = (
    "<compiler_invariants>\n"
    "  <rule code=\"SV_DDL_GRAMMAR\">Snowflake Semantic View syntax: CREATE OR REPLACE SEMANTIC VIEW <view_name> TABLES (<alias> AS <db.schema.table> PRIMARY KEY (<pk_cols>), ...) [RELATIONSHIPS (<rel_name> AS <child_alias> (<fk_cols>) REFERENCES <parent_alias> (<pk_cols>), ...)] [FACTS (<alias>.<fact> AS <row_expr>, ...)] DIMENSIONS (<alias>.<dim> AS <col_expr>, ...) METRICS (<alias>.<metric> AS <agg_expr>, ...);</rule>\n"
    "  <rule code=\"SV_CORTEX_YAML_GRAMMAR\">Cortex Analyst YAML syntax: name: <str>, tables: [{name, base_table: {database, schema, table}, primary_key: {columns: [...]}, dimensions: [{name, expr, data_type}], time_dimensions: [{name, expr, data_type}], measures: [{name, expr, default_aggregation, data_type}]}], verified_queries: [{name, question, sql}].</rule>\n"
    "  <rule code=\"SV_NO_TOP_LEVEL_WHERE\">Never place a top-level WHERE clause on CREATE SEMANTIC VIEW; enforce eligibility predicates in governed dbt marts or conditional CASE WHEN facts/metrics.</rule>\n"
    "  <rule code=\"SV_MANY_TO_ONE_RELATIONSHIPS\">Every RELATIONSHIPS entry must point from child_alias (fk_cols) REFERENCES parent_alias (pk_cols) where parent_alias declares PRIMARY KEY (pk_cols) in TABLES and contains no self-references or cycles.</rule>\n"
    "  <rule code=\"SV_RATIO_OF_SUMS\">Non-additive metrics (NRR, GRR, margin, conversion rate) must be expressed as SUM(numerator) / NULLIF(SUM(denominator), 0), never AVG(ratio).</rule>\n"
    "  <rule code=\"SV_MULTI_FACT_FANOUT_RISK\">Never mix columns from distinct fact grains inside a single aggregate function; keep each metric aggregate owned by a single fact grain or functionally determined parent.</rule>\n"
    "  <rule code=\"SV_PII_GOVERNANCE\">Never expose raw PII columns (email, ssn, tax_id, phone, ipv4) in DIMENSIONS, FACTS, sample_values, or verified_queries unless masked/hashed.</rule>\n"
    "</compiler_invariants>"
)


def build_ablation_arm_prompt(
    store: DataGraphStore,
    task: dict[str, Any],
    arm: int,
) -> dict[str, Any]:
    """Build a zero-contamination prompt for Arm 0, 1, 2, or 3 with an identical
    neutral task instruction across all 4 arms (`task_prompt_sha256` invariant).

    Arm 0: Schema-Only (physical CREATE TABLE DDL only)
    Arm 1: Schema + Raw Legacy View SQL (physical DDL + raw legacy CREATE VIEW SQL)
    Arm 2: Schema + Compiler Invariants Only (physical DDL + <compiler_invariants>)
    Arm 3: Full <migration_slice> (physical DDL + complete <migration_slice>)
    """
    if arm not in (0, 1, 2, 3):
        raise ValueError(f"Unsupported ablation arm: {arm}")

    ddl_raw = (
        (ACME_DDL_PATH.read_text(encoding="utf-8") if ACME_DDL_PATH.is_file() else ACME_ENHANCED_DDL)
        if task["kind"] == "semantic_view_acme"
        else MYSQL_AND_SNOWFLAKE_DDL
    ).strip()

    artifact_kind = (
        "Cortex Analyst YAML specification"
        if task["kind"] == "cortex_yaml"
        else f"Snowflake Semantic View `{task['target_view']}` (`CREATE OR REPLACE SEMANTIC VIEW {task['target_view']}`)"
    )
    metric_name = task.get("expected_metric", "net_revenue_retention")
    out_lang = "YAML" if task["kind"] == "cortex_yaml" else "SQL"

    # Byte-identical neutral task instruction across all 4 arms (never leaks target formula/filter literals)
    neutral_task_prompt = (
        f"Create {artifact_kind} for the governed domain covering `{', '.join(task['target_tables'])}` "
        f"(migrating legacy reporting surface `{task['legacy_view_name']}`).\n"
        f"Expose the primary business metric `{metric_name}` and the relevant non-PII business dimensions.\n"
        f"Return ONLY a single valid `{out_lang.lower()}` code block."
    )
    task_prompt_sha256 = hashlib.sha256(neutral_task_prompt.encode("utf-8")).hexdigest()

    if arm == 0:
        arm_name = "arm0_schema_only"
        context_block = f"### Physical Database Schema DDL\n```sql\n{ddl_raw}\n```"
    elif arm == 1:
        arm_name = "arm1_schema_plus_legacy_sql"
        context_block = (
            f"### Physical Database Schema DDL\n```sql\n{ddl_raw}\n```\n\n"
            f"### Legacy Reporting View SQL (`{task['legacy_view_name']}`)\n```sql\n{task['legacy_view_sql'].strip()}\n```"
        )
    elif arm == 2:
        arm_name = "arm2_schema_plus_compiler_invariants"
        context_block = (
            f"### Physical Database Schema DDL\n```sql\n{ddl_raw}\n```\n\n"
            f"### Snowflake Semantic View Compiler Invariants\n```xml\n{COMPILER_INVARIANTS_XML}\n```"
        )
    else:
        arm_name = "arm3_full_migration_slice"
        mig_slice = build_migration_slice(
            store,
            target_view=task["target_view"],
            target_tables=task["target_tables"],
            fmt="xml",
        )
        slice_xml = mig_slice["rendered"]
        context_block = (
            f"### Physical Database Schema DDL\n```sql\n{ddl_raw}\n```\n\n"
            f"### Bounded DataGraph Migration Slice (`datagraph-slicer scaffold`)\n```xml\n{slice_xml}\n```"
        )

    full_prompt = f"{context_block}\n\n### Migration Task\n{neutral_task_prompt}"
    return {
        "arm": arm,
        "arm_name": arm_name,
        "task_prompt": neutral_task_prompt,
        "task_prompt_sha256": task_prompt_sha256,
        "context_tokens": len(context_block) // 4,
        "full_prompt": full_prompt,
    }


def run_four_arm_ablation(models: list[str], arms: list[int], output_path: Path) -> dict[str, Any]:
    """Execute the controlled 4-arm zero-contamination context ablation across models."""
    results: dict[str, Any] = {
        "benchmark": "mysql_dbt_snowflake_cortex_4arm_ablation_v2",
        "tasks_count": len(MIGRATION_TASKS),
        "arms": arms,
        "models": {},
    }

    for model in models:
        print(f"\n=== Running 4-Arm Zero-Contamination Ablation for model: {model} ===")
        model_res: dict[str, Any] = {}
        for arm in arms:
            arm_key = f"arm_{arm}"
            model_res[arm_key] = []
            for task in MIGRATION_TASKS:
                with tempfile.TemporaryDirectory() as td:
                    tmp_dir = Path(td)
                    store = _prepare_task_workspace(tmp_dir, task)
                    bundle = build_ablation_arm_prompt(store, task, arm)
                    resp_text, elapsed = _call_model(model, bundle["full_prompt"])
                    grade1 = grade_migration_submission(store, task, resp_text)
                    first_pass = grade1["passed"]
                    repaired_pass = first_pass
                    final_grade = grade1

                    if arm == 3 and not first_pass:
                        err_summary = "\n".join(
                            f"- [{i['code']}] {i['message']}" for i in grade1["issues"]
                        )
                        out_lang = "YAML" if task["kind"] == "cortex_yaml" else "SQL"
                        repair_prompt = (
                            f"{bundle['full_prompt']}\n\n"
                            f"### `datagraph-slicer validate` Compiler Diagnostics on Prior Draft\n"
                            f"{err_summary}\n\n"
                            f"Fix every diagnostic above and return ONLY the corrected {out_lang}."
                        )
                        resp_text2, elapsed2 = _call_model(model, repair_prompt)
                        elapsed += elapsed2
                        final_grade = grade_migration_submission(store, task, resp_text2)
                        repaired_pass = final_grade["passed"]

                    store.close()
                    rec = {
                        "task_id": task["id"],
                        "arm": arm,
                        "arm_name": bundle["arm_name"],
                        "task_prompt_sha256": bundle["task_prompt_sha256"],
                        "first_pass": first_pass,
                        "passed": repaired_pass,
                        "sentinel_value": final_grade["sentinel_value"],
                        "context_tokens": bundle["context_tokens"],
                        "elapsed_s": round(elapsed, 2),
                        "first_pass_issues": [i["code"] for i in grade1["issues"]],
                        "final_issues": [i["code"] for i in final_grade["issues"]],
                    }
                    model_res[arm_key].append(rec)
                    print(
                        f"  [{bundle['arm_name']}] {task['id']}: first_pass={first_pass} "
                        f"final_pass={repaired_pass} tokens={bundle['context_tokens']} "
                        f"time={elapsed:.2f}s issues={rec['final_issues']}"
                    )

        results["models"][model] = model_res
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(results, indent=2), encoding="utf-8")

    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Track 3 Migration Benchmark")
    parser.add_argument("--verify-harness", action="store_true", help="Verify gold and mutated tasks")
    parser.add_argument(
        "--models",
        nargs="+",
        default=["claude-haiku-5-5", "claude-sonnet-5-5", "claude-opus-5-5", "codex"],
    )
    parser.add_argument(
        "--ablation-arms",
        nargs="+",
        type=int,
        default=None,
        help="Run the 4-arm zero-contamination context ablation for specified arms (e.g. 0 1 2 3)",
    )
    parser.add_argument(
        "--output",
        default=str(REPO_ROOT / "benchmarks" / "results" / "migration_suite_ab_summary.json"),
    )
    args = parser.parse_args()

    if args.verify_harness:
        return verify_harness()

    rc = verify_harness()
    if rc != 0:
        return rc
    if args.ablation_arms is not None:
        run_four_arm_ablation(args.models, args.ablation_arms, Path(args.output))
    else:
        run_ab_benchmark(args.models, Path(args.output))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
