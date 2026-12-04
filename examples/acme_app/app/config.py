"""Runtime settings."""

import os

WAREHOUSE_SCHEMA = os.environ.get("ACME_WAREHOUSE_SCHEMA", "marts")
DEFAULT_CURRENCY = "USD"
PAGE_SIZE = 50
