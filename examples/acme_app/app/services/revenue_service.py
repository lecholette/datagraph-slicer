"""Revenue reporting services."""

from app.config import WAREHOUSE_SCHEMA
from app.formatting import format_usd
from app.repositories import fulfillment_repo, ledger_repo, rollup_repo


def stream_revenue_report(conn, start_date, end_date):
    rows = ledger_repo.fetch_revenue_by_stream(conn, start_date, end_date)
    return [{"stream": r["revenue_stream"], "revenue": format_usd(r["revenue_usd"])} for r in rows]


def customer_statement(conn, dim_customer_id):
    entries = ledger_repo.fetch_customer_entries(conn, dim_customer_id)
    return {"customer": dim_customer_id, "entries": entries}


def booking_revenue_trend(conn, recognition_month):
    rows = fulfillment_repo.fetch_fulfillment_by_month(conn, recognition_month)
    return sum(r["revenue_usd"] for r in rows)


ALLOWED_KINDS = {"subscription"}


def close_rollup(conn, kind, month):
    if kind not in ALLOWED_KINDS:
        raise ValueError(f"unsupported rollup kind: {kind!r}")
    table = f"fact_{kind}_ledger_revenue"
    return rollup_repo.fetch_rollup(conn, WAREHOUSE_SCHEMA, table, month)
