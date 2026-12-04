"""Queries against the commerce ledger mart."""

from app.db import run_query


def fetch_revenue_by_stream(conn, start_date, end_date):
    sql = """
        SELECT revenue_stream, SUM(revenue_usd) AS revenue_usd
        FROM marts.fact_subscription_ledger_revenue
        WHERE recognition_date BETWEEN %s AND %s
          AND booking_status != 'VOIDED'
        GROUP BY revenue_stream
        ORDER BY revenue_usd DESC
    """
    return run_query(conn, sql, (start_date, end_date))


def fetch_customer_entries(conn, dim_customer_id, limit=50):
    sql = """
        SELECT ledger_entry_id, transaction_date, booking_status,
               currency_code, gross_revenue_usd, revenue_usd
        FROM marts.fact_subscription_ledger_revenue
        WHERE dim_customer_id = %s
        ORDER BY transaction_date DESC
        LIMIT %s
    """
    return run_query(conn, sql, (dim_customer_id, limit))
